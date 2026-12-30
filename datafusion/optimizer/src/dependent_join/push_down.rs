// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Pushes a dependent join with the binding domain $D$ down its right input,
//! one operator at a time.

use std::cmp::Ordering;
use std::sync::Arc;

use arrow::datatypes::DataType;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{
    Column, DFSchema, JoinType, NullEquality, Result, TableReference, internal_err,
};
use datafusion_expr::expr::{BinaryExpr, GroupingSet, Sort as SortExpr, WindowFunction};
use datafusion_expr::logical_plan::{
    AsOfJoin, AsOfMatch, FetchType, Join, Limit, SkipType, Sort, Window,
};
use datafusion_expr::registry::FunctionRegistry;
use datafusion_expr::utils::{conjunction, powerset, split_conjunction};
use datafusion_expr::{
    Aggregate, Expr, ExprFunctionExt, Filter, LogicalPlan, LogicalPlanBuilder,
    MaterializedCte, MaterializedCteBuilder, MaterializedCtePlan, Operator, Projection,
    SubqueryAlias, Union, Unnest, WindowFunctionDefinition, binary_expr, cast, lit, when,
};

use datafusion_expr::UserDefinedLogicalNodeCore;

use crate::decorrelate::is_partitionable_equality;

use super::node::DependentJoin;
use super::to_joins::remove_dependent_join;
use super::{
    Names, Removal, collect_outer_references, filter_passes_into, free_outer_references,
    key_columns,
};

/// The binding domain $D$ of a dependent join: the distinct values of the
/// columns of the left input that the right input reads.
pub(super) struct Domain<'a> {
    /// The materialized CTE that holds $D$.
    pub(super) cte: &'a MaterializedCteBuilder,
    /// For each binding, the column of the left input and the name of its
    /// column in $D$.
    pub(super) bindings: &'a [(Column, String)],
    /// The generator of the names of the aliases the push-down adds.
    pub(super) names: &'a Names,
    /// The session's functions, in which the push-down looks up the window
    /// function `row_number`.
    pub(super) registry: Option<&'a dyn FunctionRegistry>,
    /// Columns of the plan being pushed into that equal a binding on every
    /// row that reaches the filter that made them equal, as the position of
    /// the binding in `bindings` and the column. Only operators through which
    /// that filter could be pushed down keep them for their input; see
    /// [`Self::for_inputs_of`].
    pub(super) equivalences: Vec<(usize, Column)>,
}

impl<'a> Domain<'a> {
    /// This push-down, for an input that gets `equivalences`.
    fn with_equivalences(&self, equivalences: Vec<(usize, Column)>) -> Domain<'a> {
        Domain {
            cte: self.cte,
            bindings: self.bindings,
            names: self.names,
            registry: self.registry,
            equivalences,
        }
    }

    /// Returns the plan of $D \bowtie^{dep}$ `plan`: for each row of $D$, the
    /// rows of `plan` for that binding. Its columns are those of `plan`,
    /// followed by those of $D$.
    pub(super) fn push_down(&self, plan: LogicalPlan) -> Result<Removal> {
        // A dependent join with a right input that reads no binding is a
        // cross join, unless every binding equals a column of that input.
        if !self.is_read_by(&plan)? {
            if let Some(substituted) = self.substitute(&plan)? {
                return Ok(Removal::Removed(substituted));
            }
            let plan = LogicalPlanBuilder::from(plan)
                .cross_join(self.cte.scan().into())?
                .build()?;
            return Ok(Removal::Removed(plan));
        }

        let inputs = self.for_inputs_of(&plan);
        if let Some(nested) = DependentJoin::from_plan(&plan) {
            return self.push_through_dependent_join(nested.clone(), &inputs);
        }
        match plan {
            LogicalPlan::Filter(filter) => self.push_through_filter(filter, &inputs),
            LogicalPlan::Projection(projection) => {
                self.push_through_projection(projection, &inputs)
            }
            LogicalPlan::Union(union) => self.push_through_union(union, &inputs),
            LogicalPlan::Aggregate(aggregate) => {
                self.push_through_aggregate(aggregate, &inputs)
            }
            LogicalPlan::Limit(limit) => self.push_through_limit(limit, &inputs),
            LogicalPlan::Sort(sort) => self.push_through_sort(sort, &inputs),
            LogicalPlan::Window(window) => self.push_through_window(window, &inputs),
            LogicalPlan::Join(join) => self.push_through_join(join, &inputs),
            LogicalPlan::AsOfJoin(join) => self.push_through_asof_join(join, &inputs),
            LogicalPlan::SubqueryAlias(alias) => {
                self.push_through_subquery_alias(alias, &inputs)
            }
            LogicalPlan::Unnest(unnest) => self.push_through_unnest(unnest, &inputs),
            LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(cte)) => {
                self.push_through_materialized_cte(cte, &inputs)
            }
            other => Ok(Removal::Declined(format!(
                "the dependent join can't be pushed through `{}`",
                other.display()
            ))),
        }
    }

    /// Returns this push-down for each input of `plan`, in the order of
    /// [`LogicalPlan::inputs`]. An input that a filter above `plan` can move
    /// into ([`filter_passes_into`]) keeps the equivalences of the columns
    /// that `plan` returns from it, as columns of the input. Every other input
    /// gets none.
    fn for_inputs_of(&self, plan: &LogicalPlan) -> Vec<Domain<'a>> {
        let inputs = plan.inputs();
        filter_passes_into(plan)
            .into_iter()
            .enumerate()
            .map(|(index, passes)| {
                let equivalences = self
                    .equivalences
                    .iter()
                    .filter(|_| passes)
                    .filter_map(|(binding, column)| {
                        Some((*binding, input_column(plan, &inputs, index, column)?))
                    })
                    .collect();
                self.with_equivalences(equivalences)
            })
            .collect()
    }

    /// Returns $D \bowtie^{dep}$ `plan` without reading $D$, for a `plan` that
    /// reads no binding, if each binding has an equivalence with a column of
    /// `plan` (Neumann 2025, §3.3; Neumann 2024, Lemma 4.2 and §5): `plan`
    /// with that column added under the binding's name in $D$.
    ///
    /// The filter that made the column equal to the binding is above `plan`,
    /// with only operators between them that handle each row on their own. Of
    /// the rows of $D \times$ `plan`, that filter keeps only those whose
    /// binding equals the column, so giving each row of `plan` that binding
    /// gives the filter the same rows, and the filter itself stays. Bindings
    /// that $D$ doesn't hold get rows too, which the final join drops.
    fn substitute(&self, plan: &LogicalPlan) -> Result<Option<LogicalPlan>> {
        let schema = plan.schema();
        let mut representatives = Vec::with_capacity(self.bindings.len());
        for index in 0..self.bindings.len() {
            let Some((_, column)) = self
                .equivalences
                .iter()
                .find(|(binding, column)| *binding == index && schema.has_column(column))
            else {
                return Ok(None);
            };
            representatives.push(column);
        }
        let expr = schema
            .columns()
            .into_iter()
            .map(Expr::Column)
            .chain(
                representatives
                    .into_iter()
                    .zip(self.bindings)
                    .map(|(column, (_, name))| Expr::Column(column.clone()).alias(name)),
            )
            .collect::<Vec<_>>();
        let projection = Projection::try_new(expr, Arc::new(plan.clone()))?;
        Ok(Some(LogicalPlan::Projection(projection)))
    }

    fn push_through_filter(
        &self,
        filter: Filter,
        inputs: &[Domain<'a>],
    ) -> Result<Removal> {
        let Filter {
            predicate, input, ..
        } = filter;
        // A conjunct `c = b` makes the column `c` equal to the binding `b` on
        // every row the filter keeps. It counts only if equal values of `c`
        // are the same value ([`is_partitionable_equality`]): no float column
        // (`-0.0 = 0.0`) and no lossy cast.
        let schema = Arc::clone(input.schema());
        let mut equivalences = inputs[0].equivalences.clone();
        for conjunct in split_conjunction(&predicate) {
            let Expr::BinaryExpr(BinaryExpr {
                left,
                op: Operator::Eq,
                right,
            }) = conjunct
            else {
                continue;
            };
            let ((Expr::Column(column), Expr::OuterReferenceColumn(_, outer))
            | (Expr::OuterReferenceColumn(_, outer), Expr::Column(column))) =
                (left.as_ref(), right.as_ref())
            else {
                continue;
            };
            if let Some(index) = self.position_of(outer)
                && schema.has_column(column)
                && is_partitionable_equality(conjunct, &schema)
            {
                equivalences.push((index, column.clone()));
            }
        }
        let below = inputs[0].with_equivalences(equivalences);
        let input = match below.push_down(Arc::unwrap_or_clone(input))? {
            Removal::Removed(input) => input,
            declined @ Removal::Declined(_) => return Ok(declined),
        };
        let predicate = self.replace_outer_references(predicate)?;
        let filter = Filter::try_new(predicate, Arc::new(input))?;
        Ok(Removal::Removed(LogicalPlan::Filter(filter)))
    }

    fn push_through_projection(
        &self,
        projection: Projection,
        inputs: &[Domain<'a>],
    ) -> Result<Removal> {
        let Projection {
            expr,
            input,
            schema,
            ..
        } = projection;
        let input = match inputs[0].push_down(Arc::unwrap_or_clone(input))? {
            Removal::Removed(input) => input,
            declined @ Removal::Declined(_) => return Ok(declined),
        };
        // Replacing an outer reference changes the name of an expression that
        // has no alias, and operators above read the column by that name.
        let expr = expr
            .into_iter()
            .zip(schema.iter())
            .map(|(expr, (qualifier, field))| {
                if !self.reads_binding(&expr)? {
                    return Ok(expr);
                }
                Ok(self
                    .replace_outer_references(expr)?
                    .unalias()
                    .alias_qualified(qualifier.cloned(), field.name()))
            })
            .chain(self.columns().map(Ok))
            .collect::<Result<Vec<_>>>()?;
        let projection = Projection::try_new(expr, Arc::new(input))?;
        Ok(Removal::Removed(LogicalPlan::Projection(projection)))
    }

    /// Pushes the dependent join into the left input of a nested dependent
    /// join, and removes the nested one right away, so that two binding
    /// relations are never pushed across each other (Neumann 2025, §3.2).
    ///
    /// The right input, the condition and the guard of the nested dependent
    /// join can read the bindings of this one as outer references. Its left
    /// input returns each such binding under the binding's own name, as a copy
    /// of the column of $D$. The nested dependent join binds the references of
    /// its right input to the copies, and its condition and guard read the
    /// copies as columns of its left input.
    fn push_through_dependent_join(
        &self,
        nested: DependentJoin,
        inputs: &[Domain<'a>],
    ) -> Result<Removal> {
        let original_schema = Arc::clone(UserDefinedLogicalNodeCore::schema(&nested));
        let DependentJoin {
            left,
            right,
            right_alias,
            kind,
            bindings,
            condition,
            guard,
            ..
        } = nested;
        let left_schema = Arc::clone(left.schema());
        let left_width = left_schema.fields().len();
        let pushed_left = match inputs[0].push_down(Arc::unwrap_or_clone(left))? {
            Removal::Removed(left) => left,
            declined @ Removal::Declined(_) => return Ok(declined),
        };

        // Copy each binding of this dependent join that the nested join reads
        // and that the nested left input doesn't have.
        let mut read = free_outer_references(&right)?;
        for expr in condition.iter().chain(&guard) {
            collect_outer_references(expr, &mut read)?;
        }
        let copied = self
            .bindings
            .iter()
            .filter(|(column, _)| {
                read.contains(column) && !left_schema.has_column(column)
            })
            .collect::<Vec<_>>();
        // A schema can't hold a qualified and an unqualified column with the
        // same name, so the copies can't sit next to such a column of the
        // left input or next to each other.
        let ambiguous =
            |relation: Option<&TableReference>, name: &str, column: &Column| {
                name == column.name && (relation.is_none() || column.relation.is_none())
            };
        for (index, (column, _)) in copied.iter().enumerate() {
            let clashes = left_schema
                .iter()
                .any(|(qualifier, field)| ambiguous(qualifier, field.name(), column))
                || copied[..index].iter().any(|(other, _)| {
                    ambiguous(other.relation.as_ref(), &other.name, column)
                });
            if clashes {
                return Ok(Removal::Declined(format!(
                    "the copy of the binding {} for a nested subquery would have the name of another column",
                    column.flat_name()
                )));
            }
        }
        let read_copy = |expr: Expr| {
            expr.transform_up(|expr| match expr {
                Expr::OuterReferenceColumn(_, column)
                    if copied.iter().any(|(copy, _)| *copy == column) =>
                {
                    Ok(Transformed::yes(Expr::Column(column)))
                }
                other => Ok(Transformed::no(other)),
            })
            .map(|transformed| transformed.data)
        };
        let condition = condition.map(read_copy).transpose()?;
        let guard = guard.map(read_copy).transpose()?;
        let left_expr = left_schema
            .columns()
            .into_iter()
            .map(Expr::Column)
            .chain(self.columns())
            .chain(copied.iter().map(|(column, name)| {
                Expr::Column(Column::new_unqualified(name))
                    .alias_qualified(column.relation.clone(), &column.name)
            }));
        let left = LogicalPlanBuilder::from(pushed_left)
            .project(left_expr)?
            .build()?;
        let bindings = bindings
            .into_iter()
            .chain(copied.iter().map(|(column, _)| column.clone()))
            .collect();
        let nested = DependentJoin::try_new(
            Arc::new(left),
            right,
            right_alias,
            kind,
            bindings,
            condition,
            guard,
        )?;
        let removed = match remove_dependent_join(&nested, self.names, self.registry)? {
            Removal::Removed(removed) => removed,
            declined @ Removal::Declined(_) => return Ok(declined),
        };

        // The removed join returns the columns of its left input: those of the
        // original left input, those of D and the copies, followed by the
        // columns it adds. Return the columns of the original dependent join,
        // under their original names, followed by those of D.
        let removed_schema = Arc::clone(removed.schema());
        let added_start = left_width + self.bindings.len() + copied.len();
        let column_at = |position: usize| {
            Expr::Column(Column::from(removed_schema.qualified_field(position)))
        };
        let expr = (0..left_width)
            .chain(added_start..removed_schema.fields().len())
            .zip(original_schema.iter())
            .map(|(position, (qualifier, field))| {
                column_at(position).alias_qualified(qualifier.cloned(), field.name())
            })
            .chain(self.columns())
            .collect::<Vec<_>>();
        let projection = Projection::try_new(expr, Arc::new(removed))?;
        Ok(Removal::Removed(LogicalPlan::Projection(projection)))
    }

    /// Pushes the dependent join below the alias. The alias qualifies the
    /// columns of $D$ too, so a projection returns them under their own names,
    /// as every rewrite does.
    fn push_through_subquery_alias(
        &self,
        alias: SubqueryAlias,
        inputs: &[Domain<'a>],
    ) -> Result<Removal> {
        let SubqueryAlias { input, alias, .. } = alias;
        let input = match inputs[0].push_down(Arc::unwrap_or_clone(input))? {
            Removal::Removed(input) => input,
            declined @ Removal::Declined(_) => return Ok(declined),
        };
        let aliased = SubqueryAlias::try_new(Arc::new(input), alias)?;
        let schema = Arc::clone(&aliased.schema);
        let width = schema.fields().len() - self.bindings.len();
        let column_at = |position: usize| {
            Expr::Column(Column::from(schema.qualified_field(position)))
        };
        let expr = (0..width)
            .map(column_at)
            .chain(
                self.bindings
                    .iter()
                    .enumerate()
                    .map(|(index, (_, name))| column_at(width + index).alias(name)),
            )
            .collect::<Vec<_>>();
        let projection =
            Projection::try_new(expr, Arc::new(LogicalPlan::SubqueryAlias(aliased)))?;
        Ok(Removal::Removed(LogicalPlan::Projection(projection)))
    }

    fn push_through_union(&self, union: Union, inputs: &[Domain<'a>]) -> Result<Removal> {
        let mut pushed = Vec::with_capacity(union.inputs.len());
        for (input, domain) in union.inputs.into_iter().zip(inputs) {
            match domain.push_down(Arc::unwrap_or_clone(input))? {
                Removal::Removed(input) => pushed.push(Arc::new(input)),
                declined @ Removal::Declined(_) => return Ok(declined),
            }
        }
        Ok(Removal::Removed(LogicalPlan::Union(Union::try_new(
            pushed,
        )?)))
    }

    /// Keeps the first rows for each binding rather than the first rows of all
    /// bindings together. A limit directly above a sort keeps the first rows
    /// in the sort's order.
    fn push_through_limit(&self, limit: Limit, inputs: &[Domain<'a>]) -> Result<Removal> {
        let (SkipType::Literal(skip), FetchType::Literal(fetch)) =
            (limit.get_skip_type()?, limit.get_fetch_type()?)
        else {
            return Ok(Removal::Declined(format!(
                "the dependent join can't be pushed through a limit that isn't a literal: `{}`",
                LogicalPlan::Limit(limit).display()
            )));
        };
        let (input, order_by) = match Arc::unwrap_or_clone(limit.input) {
            LogicalPlan::Sort(Sort {
                expr,
                input,
                fetch: None,
            }) => (input, expr),
            // The SQL planner puts the projection between the limit and the
            // sort, and the sort can read columns that the projection drops.
            // The projection evaluates each row on its own, so the limit can
            // go below it.
            LogicalPlan::Projection(projection) => {
                let limit = LogicalPlan::Limit(Limit {
                    input: projection.input,
                    ..limit
                });
                let projection = Projection::try_new_with_schema(
                    projection.expr,
                    Arc::new(limit),
                    projection.schema,
                )?;
                return self.push_down(LogicalPlan::Projection(projection));
            }
            input => (Arc::new(input), vec![]),
        };
        self.keep_first_rows(input, &inputs[0], order_by, skip, fetch)
    }

    /// A sort with a fetch keeps the first rows for each binding. A sort
    /// without one sorts the rows of all bindings together, as it would
    /// for one binding.
    fn push_through_sort(&self, sort: Sort, inputs: &[Domain<'a>]) -> Result<Removal> {
        let Sort { expr, input, fetch } = sort;
        if fetch.is_some() {
            return self.keep_first_rows(input, &inputs[0], expr, 0, fetch);
        }
        let input = match inputs[0].push_down(Arc::unwrap_or_clone(input))? {
            Removal::Removed(input) => input,
            declined @ Removal::Declined(_) => return Ok(declined),
        };
        let expr = self.replace_outer_references_in_sort(expr)?;
        Ok(Removal::Removed(LogicalPlan::Sort(Sort {
            expr,
            input: Arc::new(input),
            fetch: None,
        })))
    }

    /// Returns the rows of `input` after the first `skip`, and at most `fetch`
    /// of them, for each binding, in the order of `order_by`. The rows are
    /// numbered for each binding, as Neumann 2025, §4.4 describes. `below` is
    /// the push-down into `input`.
    fn keep_first_rows(
        &self,
        input: Arc<LogicalPlan>,
        below: &Domain<'a>,
        order_by: Vec<SortExpr>,
        skip: usize,
        fetch: Option<usize>,
    ) -> Result<Removal> {
        let input = match below.push_down(Arc::unwrap_or_clone(input))? {
            Removal::Removed(input) => input,
            declined @ Removal::Declined(_) => return Ok(declined),
        };
        if skip == 0 && fetch.is_none() {
            return Ok(Removal::Removed(input));
        }
        let columns = input.schema().columns().into_iter().map(Expr::Column);
        let columns = columns.collect::<Vec<_>>();

        let Some(row_number_udwf) = self
            .registry
            .and_then(|registry| registry.udwf("row_number").ok())
        else {
            return Ok(Removal::Declined(
                "the session has no window function `row_number`".to_string(),
            ));
        };
        let row_number = self.names.next("row_number");
        let window = Expr::from(WindowFunction::new(
            WindowFunctionDefinition::WindowUDF(row_number_udwf),
            vec![],
        ))
        .partition_by(self.columns().collect())
        .order_by(self.replace_outer_references_in_sort(order_by)?)
        .build()?
        .alias(&row_number);
        let row_number = Expr::Column(Column::new_unqualified(row_number));
        let mut keep = row_number.clone().gt(lit(skip as u64));
        if let Some(fetch) = fetch {
            keep = keep.and(row_number.lt_eq(lit((skip + fetch) as u64)));
        }
        let plan = LogicalPlanBuilder::from(input)
            .window(vec![window])?
            .filter(keep)?
            .project(columns)?
            .build()?;
        Ok(Removal::Removed(plan))
    }

    /// An unnest turns each input row into rows of its own, so it can run
    /// above the dependent join. It passes the columns of $D$ through,
    /// after the columns of its input.
    fn push_through_unnest(
        &self,
        unnest: Unnest,
        inputs: &[Domain<'a>],
    ) -> Result<Removal> {
        let Unnest {
            input,
            exec_columns,
            options,
            ..
        } = unnest;
        let input = match inputs[0].push_down(Arc::unwrap_or_clone(input))? {
            Removal::Removed(input) => input,
            declined @ Removal::Declined(_) => return Ok(declined),
        };
        let unnest = Unnest::try_new(Arc::new(input), exec_columns, options)?;
        Ok(Removal::Removed(LogicalPlan::Unnest(unnest)))
    }

    /// The body of a materialized CTE is computed once for all its scans, so
    /// the dependent join can only go into the continuation, and only if the
    /// body reads no binding.
    fn push_through_materialized_cte(
        &self,
        cte: MaterializedCte,
        inputs: &[Domain<'a>],
    ) -> Result<Removal> {
        if self.is_read_by(cte.body())? {
            return Ok(Removal::Declined(format!(
                "the body of the materialized CTE {} reads a binding",
                cte.name()
            )));
        }
        let continuation = LogicalPlan::clone(cte.continuation());
        let continuation = match inputs[1].push_down(continuation)? {
            Removal::Removed(continuation) => continuation,
            declined @ Removal::Declined(_) => return Ok(declined),
        };
        let cte = cte
            .map_continuation(|_| Ok(Transformed::yes(continuation)))?
            .data;
        Ok(Removal::Removed(cte.into()))
    }

    /// Partitions each window by the columns of $D$ as well, so that it
    /// computes its partitions for each binding separately.
    fn push_through_window(
        &self,
        window: Window,
        inputs: &[Domain<'a>],
    ) -> Result<Removal> {
        let Window {
            input,
            window_expr,
            schema,
        } = window;
        let input_width = input.schema().fields().len();
        let input = match inputs[0].push_down(Arc::unwrap_or_clone(input))? {
            Removal::Removed(input) => input,
            declined @ Removal::Declined(_) => return Ok(declined),
        };
        let window_expr = window_expr
            .into_iter()
            .map(|expr| {
                let expr = self.replace_outer_references(expr)?;
                expr.transform_up(|expr| match expr {
                    Expr::WindowFunction(mut function) => {
                        function.params.partition_by.extend(self.columns());
                        Ok(Transformed::yes(Expr::WindowFunction(function)))
                    }
                    other => Ok(Transformed::no(other)),
                })
                .map(|transformed| transformed.data)
            })
            .collect::<Result<Vec<_>>>()?;
        let windowed =
            LogicalPlan::Window(Window::try_new(window_expr, Arc::new(input))?);

        // The window returns the columns of its input, those of D among them,
        // then the window functions, whose names change when they read
        // bindings. Return the columns of the original window, under their
        // original names, followed by those of D.
        let windowed_schema = Arc::clone(windowed.schema());
        let original_positions = (0..input_width)
            .chain(input_width + self.bindings.len()..windowed_schema.fields().len());
        let expr = original_positions
            .zip(schema.iter())
            .map(|(position, (qualifier, field))| {
                Expr::Column(Column::from(windowed_schema.qualified_field(position)))
                    .alias_qualified(qualifier.cloned(), field.name())
            })
            .chain(self.columns())
            .collect::<Vec<_>>();
        let projection = Projection::try_new(expr, Arc::new(windowed))?;
        Ok(Removal::Removed(LogicalPlan::Projection(projection)))
    }

    /// Pushes the dependent join into the inputs of a join that need $D$
    /// (Neumann and Kemper 2015, §3.2): each input that reads a binding, and
    /// each input whose rows the join keeps without a match, so that those
    /// rows are kept for each binding. When both inputs get $D$, the join
    /// also matches their columns of $D$, with NULL equal to NULL.
    fn push_through_join(&self, join: Join, inputs: &[Domain<'a>]) -> Result<Removal> {
        let Join {
            left,
            right,
            on,
            filter,
            join_type,
            join_constraint,
            schema,
            null_equality,
            null_aware,
            ..
        } = join;
        if null_aware {
            return Ok(Removal::Declined(
                "the dependent join can't be pushed through a null-aware join"
                    .to_string(),
            ));
        }

        // Decide which inputs get D.
        let (keeps_left, keeps_right) = match join_type {
            JoinType::Inner => (false, false),
            JoinType::Left
            | JoinType::LeftSemi
            | JoinType::LeftAnti
            | JoinType::LeftMark => (true, false),
            JoinType::Right
            | JoinType::RightSemi
            | JoinType::RightAnti
            | JoinType::RightMark => (false, true),
            JoinType::Full => (true, true),
        };
        let condition_reads_binding = on
            .iter()
            .flat_map(|(left_key, right_key)| [left_key, right_key])
            .chain(filter.as_ref())
            .map(|expr| self.reads_binding(expr))
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .any(|reads| reads);
        let mut left_gets = keeps_left || self.is_read_by(&left)?;
        let right_gets = keeps_right || self.is_read_by(&right)?;
        if condition_reads_binding && !left_gets && !right_gets {
            left_gets = true;
        }

        // Push down into those inputs. When both get D, rename the columns of
        // D in the right input, so that the join's output has both.
        let left_width = left.schema().fields().len();
        let right_width = right.schema().fields().len();
        let left = if left_gets {
            match inputs[0].push_down(Arc::unwrap_or_clone(left))? {
                Removal::Removed(left) => left,
                declined @ Removal::Declined(_) => return Ok(declined),
            }
        } else {
            Arc::unwrap_or_clone(left)
        };
        let mut right_domain_names = vec![];
        let right = if right_gets {
            let right = match inputs[1].push_down(Arc::unwrap_or_clone(right))? {
                Removal::Removed(right) => right,
                declined @ Removal::Declined(_) => return Ok(declined),
            };
            if left_gets {
                let columns = right.schema().columns();
                let (own, domain) = columns.split_at(right_width);
                right_domain_names =
                    domain.iter().map(|_| self.names.next("binding")).collect();
                let expr = own.iter().cloned().map(Expr::Column).chain(
                    domain
                        .iter()
                        .zip(&right_domain_names)
                        .map(|(column, name)| Expr::Column(column.clone()).alias(name)),
                );
                LogicalPlanBuilder::from(right).project(expr)?.build()?
            } else {
                right
            }
        } else {
            Arc::unwrap_or_clone(right)
        };

        // The condition reads the columns of D of the left input, if it has
        // them, and otherwise those of the right input, which then has the
        // original names.
        let on = on
            .into_iter()
            .map(|(left_key, right_key)| {
                Ok((
                    self.replace_outer_references(left_key)?,
                    self.replace_outer_references(right_key)?,
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        let domains_match = right_domain_names.iter().zip(self.columns()).map(
            |(right_name, left_column)| {
                binary_expr(
                    left_column,
                    Operator::IsNotDistinctFrom,
                    Expr::Column(Column::new_unqualified(right_name)),
                )
            },
        );
        let filter = conjunction(
            filter
                .map(|filter| self.replace_outer_references(filter))
                .transpose()?
                .into_iter()
                .chain(domains_match),
        );
        let joined = LogicalPlan::Join(Join::try_new(
            Arc::new(left),
            Arc::new(right),
            on,
            filter,
            join_type,
            join_constraint,
            null_equality,
            false,
        )?);

        // Return the columns of the original join, under their original names,
        // followed by those of D. The join returns the columns of the left
        // input, then those of the right input, or one of them, or one of
        // them and a mark column; an input that got D returns its columns of
        // D after its own.
        let domain_width = self.bindings.len();
        let new_left_width = left_width + if left_gets { domain_width } else { 0 };
        let new_right_width = right_width + if right_gets { domain_width } else { 0 };
        let positions: Vec<usize> = match join_type {
            JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full => (0
                ..left_width)
                .chain(new_left_width..new_left_width + right_width)
                .collect(),
            JoinType::LeftSemi | JoinType::LeftAnti => (0..left_width).collect(),
            JoinType::RightSemi | JoinType::RightAnti => (0..right_width).collect(),
            JoinType::LeftMark => (0..left_width).chain([new_left_width]).collect(),
            JoinType::RightMark => (0..right_width).chain([new_right_width]).collect(),
        };
        // Semi, anti and mark joins return the columns of one input only, and
        // the columns of D come from that input.
        let (returns_left, returns_right) = match join_type {
            JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full => {
                (true, true)
            }
            JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark => (true, false),
            JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark => {
                (false, true)
            }
        };
        let right_offset = if returns_left { new_left_width } else { 0 };
        let joined_schema = Arc::clone(joined.schema());
        let column_at = |position: usize| {
            Expr::Column(Column::from(joined_schema.qualified_field(position)))
        };
        let domain = (0..domain_width).map(|index| -> Result<Expr> {
            let name = &self.bindings[index].1;
            let from_left =
                (left_gets && returns_left).then(|| column_at(left_width + index));
            let from_right = (right_gets && returns_right)
                .then(|| column_at(right_offset + right_width + index));
            // A row of an outer join without a match has NULL in the columns
            // of D of the input without the row.
            let column = match (from_left, from_right) {
                (Some(left), Some(right)) if join_type == JoinType::Full => {
                    when(left.clone().is_null(), right).otherwise(left)?
                }
                (Some(_), Some(right)) if join_type == JoinType::Right => right,
                (Some(left), _) => left,
                (None, Some(right)) => right,
                (None, None) => {
                    return internal_err!("no input of the join got the columns of D");
                }
            };
            Ok(column.alias(name))
        });
        let expr = positions
            .into_iter()
            .zip(schema.iter())
            .map(|(position, (qualifier, field))| {
                Ok(column_at(position).alias_qualified(qualifier.cloned(), field.name()))
            })
            .chain(domain)
            .collect::<Result<Vec<_>>>()?;
        let projection = Projection::try_new(expr, Arc::new(joined))?;
        Ok(Removal::Removed(LogicalPlan::Projection(projection)))
    }

    /// An ASOF join keeps each row of its left input once and matches it with
    /// at most one row of its right input, on its own. So when the right side
    /// reads no binding, the dependent join can go into the left input, and
    /// the left-side expressions of the condition read the columns of $D$
    /// there. A binding read on the right side would have to restrict the
    /// rows each left row can match to those of its binding, which the
    /// condition can't express, so the push-down declines.
    fn push_through_asof_join(
        &self,
        join: AsOfJoin,
        inputs: &[Domain<'a>],
    ) -> Result<Removal> {
        let AsOfJoin {
            left,
            right,
            on,
            match_condition,
            join_constraint,
            schema,
        } = join;
        let AsOfMatch {
            left: match_left,
            op,
            right: match_right,
        } = *match_condition;
        let right_side_reads_binding = self.is_read_by(&right)?
            || self.reads_binding(&match_right)?
            || on
                .iter()
                .map(|(_, right_key)| self.reads_binding(right_key))
                .collect::<Result<Vec<_>>>()?
                .into_iter()
                .any(|reads| reads);
        if right_side_reads_binding {
            return Ok(Removal::Declined(
                "the dependent join can't be pushed through an ASOF join whose right side reads a binding"
                    .to_string(),
            ));
        }

        let left_width = left.schema().fields().len();
        let left = match inputs[0].push_down(Arc::unwrap_or_clone(left))? {
            Removal::Removed(left) => left,
            declined @ Removal::Declined(_) => return Ok(declined),
        };
        let on = on
            .into_iter()
            .map(|(left_key, right_key)| {
                Ok((self.replace_outer_references(left_key)?, right_key))
            })
            .collect::<Result<Vec<_>>>()?;
        let match_condition =
            AsOfMatch::new(self.replace_outer_references(match_left)?, op, match_right);
        let joined = LogicalPlan::AsOfJoin(AsOfJoin::try_new(
            Arc::new(left),
            right,
            on,
            match_condition,
            join_constraint,
        )?);

        // The join returns the columns of the left input, those of D among
        // them, then those of the right input. Return the columns of the
        // original join, under their original names, followed by those of D.
        let domain_width = self.bindings.len();
        let joined_schema = Arc::clone(joined.schema());
        let column_at = |position: usize| {
            Expr::Column(Column::from(joined_schema.qualified_field(position)))
        };
        let positions = (0..left_width)
            .chain(left_width + domain_width..joined_schema.fields().len());
        let expr = positions
            .zip(schema.iter())
            .map(|(position, (qualifier, field))| {
                column_at(position).alias_qualified(qualifier.cloned(), field.name())
            })
            .chain(
                self.bindings
                    .iter()
                    .enumerate()
                    .map(|(index, (_, name))| column_at(left_width + index).alias(name)),
            )
            .collect::<Vec<_>>();
        let projection = Projection::try_new(expr, Arc::new(joined))?;
        Ok(Removal::Removed(LogicalPlan::Projection(projection)))
    }

    /// Groups by the columns of $D$ as well, so that the aggregate computes its
    /// groups for each binding separately.
    fn push_through_aggregate(
        &self,
        aggregate: Aggregate,
        inputs: &[Domain<'a>],
    ) -> Result<Removal> {
        let Aggregate {
            input,
            group_expr,
            aggr_expr,
            schema,
            ..
        } = aggregate;
        // In SQL, an aggregate whose arguments read columns of the outer query
        // and none of the subquery belongs to the outer query. The SQL planner
        // puts it in the subquery anyway, so the rule declines it.
        for expr in &aggr_expr {
            if expr.column_refs().is_empty() && self.reads_binding(expr)? {
                return Ok(Removal::Declined(format!(
                    "the aggregate `{expr}` reads only columns of the outer query"
                )));
            }
        }
        let input = match inputs[0].push_down(Arc::unwrap_or_clone(input))? {
            Removal::Removed(input) => input,
            declined @ Removal::Declined(_) => return Ok(declined),
        };
        if let [Expr::GroupingSet(grouping_set)] = group_expr.as_slice() {
            return self.push_through_grouping_sets(
                input,
                grouping_set,
                &aggr_expr,
                &schema,
            );
        }
        let is_groupless = group_expr.is_empty();
        // A grouping expression that reads only bindings has one value for
        // each binding, so grouping by the columns of D groups by it already.
        // The projection above the aggregate computes it from them. Grouping
        // by it as well would repeat a column of D, which the aggregate drops.
        let mut grouping = vec![];
        let mut group_outputs = vec![];
        for expr in group_expr {
            let reads_only_bindings = expr.column_refs().is_empty()
                && self.reads_binding(&expr)?
                && !expr.is_volatile();
            let expr = self.replace_outer_references(expr)?;
            if reads_only_bindings {
                group_outputs.push(GroupOutput::FromDomain(expr));
            } else {
                group_outputs.push(GroupOutput::Grouped(grouping.len()));
                grouping.push(expr);
            }
        }
        let grouped_count = grouping.len();
        grouping.extend(self.columns());
        let aggregates = aggr_expr
            .iter()
            .cloned()
            .map(|expr| self.replace_outer_references(expr))
            .collect::<Result<Vec<_>>>()?;
        let grouped = LogicalPlan::Aggregate(Aggregate::try_new(
            Arc::new(input),
            grouping,
            aggregates,
        )?);

        if is_groupless {
            let mut columns = Vec::with_capacity(aggr_expr.len());
            let grouped_schema = Arc::clone(grouped.schema());
            for (index, (expr, (qualifier, field))) in
                aggr_expr.iter().zip(schema.iter()).enumerate()
            {
                let Some(value) = value_on_empty_input(expr, field.data_type())? else {
                    return Ok(Removal::Declined(format!(
                        "the value of `{expr}` on empty input is not known"
                    )));
                };
                columns.push(OutputColumn {
                    expr: Expr::Column(Column::from(
                        grouped_schema.qualified_field(self.bindings.len() + index),
                    )),
                    inner_name: field.name().clone(),
                    qualifier: qualifier.cloned(),
                    name: field.name().clone(),
                    on_empty: Some(lit(value)),
                });
            }
            return self.add_empty_groups(grouped, columns, None);
        }

        // The grouped aggregate returns the grouping columns, then the columns
        // of D, then the aggregates. Return the columns of the original
        // aggregate, under their original names, followed by those of D.
        let grouped_schema = Arc::clone(grouped.schema());
        let column_at = |position: usize| {
            Expr::Column(Column::from(grouped_schema.qualified_field(position)))
        };
        let aggregate_positions =
            grouped_count + self.bindings.len()..grouped_schema.fields().len();
        let expr = group_outputs
            .into_iter()
            .map(|output| match output {
                GroupOutput::Grouped(position) => column_at(position),
                GroupOutput::FromDomain(expr) => expr,
            })
            .chain(aggregate_positions.map(column_at))
            .zip(schema.iter())
            .map(|(expr, (qualifier, field))| {
                expr.alias_qualified(qualifier.cloned(), field.name())
            })
            .chain(self.columns())
            .collect::<Vec<_>>();
        let projection = Projection::try_new(expr, Arc::new(grouped))?;
        Ok(Removal::Removed(LogicalPlan::Projection(projection)))
    }

    /// Pushes the dependent join through an aggregate with grouping sets, whose
    /// input `input` the dependent join has been pushed through already.
    ///
    /// The columns of $D$ go first in every grouping set, so that the
    /// aggregate computes the sets for each binding separately. The internal
    /// grouping id, which `GROUPING()` reads, sets a bit for each grouping
    /// expression that a set leaves out, the last expression in the lowest
    /// bit, and puts an ordinal that tells identical sets apart in the bits
    /// above those (see [`Aggregate::INTERNAL_GROUPING_ID`]). The columns of
    /// $D$ are in every set, so their bits are zero, and only the ordinal moves
    /// up. The projection above the aggregate moves it back.
    ///
    /// An empty grouping set returns a row on empty input, as an aggregate
    /// without `GROUP BY` does, so a binding without input rows gets one row
    /// for each empty set, see [`Self::add_empty_groups`].
    fn push_through_grouping_sets(
        &self,
        input: LogicalPlan,
        grouping_set: &GroupingSet,
        aggr_expr: &[Expr],
        schema: &DFSchema,
    ) -> Result<Removal> {
        let sets: Vec<Vec<Expr>> = match grouping_set {
            GroupingSet::GroupingSets(sets) => sets.clone(),
            GroupingSet::Rollup(exprs) => {
                (0..=exprs.len()).map(|i| exprs[..i].to_vec()).collect()
            }
            GroupingSet::Cube(exprs) => powerset(exprs)?
                .into_iter()
                .map(|set| set.into_iter().cloned().collect())
                .collect(),
        };
        let expr_count = grouping_set.distinct_expr().len();
        let binding_count = self.bindings.len();

        let new_sets = sets
            .iter()
            .map(|set| {
                self.columns()
                    .map(Ok)
                    .chain(
                        set.iter()
                            .map(|expr| self.replace_outer_references(expr.clone())),
                    )
                    .collect::<Result<Vec<_>>>()
            })
            .collect::<Result<Vec<_>>>()?;
        let aggregates = aggr_expr
            .iter()
            .cloned()
            .map(|expr| self.replace_outer_references(expr))
            .collect::<Result<Vec<_>>>()?;
        let grouped = LogicalPlan::Aggregate(Aggregate::try_new(
            Arc::new(input),
            vec![Expr::GroupingSet(GroupingSet::GroupingSets(new_sets))],
            aggregates,
        )?);
        // The grouped aggregate returns the columns of D, the original grouping
        // expressions, the grouping id and the aggregates. Replacing outer
        // references can make a grouping expression a column of D.
        let grouped_schema = Arc::clone(grouped.schema());
        if grouped_schema.fields().len()
            != binding_count + expr_count + 1 + aggr_expr.len()
        {
            return Ok(Removal::Declined(
                "a grouping expression reads only bindings".to_string(),
            ));
        }

        // Move the ordinal of the grouping id back below the bits of the
        // grouping expressions.
        let id_type = schema.field(expr_count).data_type().clone();
        let max_ordinal = sets
            .iter()
            .map(|set| sets.iter().filter(|other| *other == set).count() - 1)
            .max()
            .unwrap_or(0);
        let new_id = Expr::Column(Column::from(
            grouped_schema.qualified_field(binding_count + expr_count),
        ));
        let semantic_mask = 1u64
            .checked_shl(expr_count as u32)
            .map_or(u64::MAX, |bit| bit - 1);
        let id = if max_ordinal == 0 {
            cast(new_id, id_type.clone())
        } else {
            let new_id = cast(new_id, DataType::UInt64);
            let ordinal = binary_expr(
                new_id.clone(),
                Operator::BitwiseShiftRight,
                lit((expr_count + binding_count) as u64),
            );
            cast(
                binary_expr(
                    binary_expr(new_id, Operator::BitwiseAnd, lit(semantic_mask)),
                    Operator::BitwiseOr,
                    binary_expr(
                        ordinal,
                        Operator::BitwiseShiftLeft,
                        lit(expr_count as u64),
                    ),
                ),
                id_type.clone(),
            )
        };

        // Each empty set has the grouping id of a set that leaves out every
        // grouping expression, with the ordinal of its occurrence.
        let empty_set_count = sets.iter().filter(|set| set.is_empty()).count();
        let copies =
            (empty_set_count > 1).then(|| (self.names.next("ordinal"), empty_set_count));
        let empty_set_id = cast(
            match &copies {
                Some((ordinal_name, _)) => binary_expr(
                    lit(semantic_mask),
                    Operator::BitwiseOr,
                    binary_expr(
                        Expr::Column(Column::new_unqualified(ordinal_name)),
                        Operator::BitwiseShiftLeft,
                        lit(expr_count as u64),
                    ),
                ),
                None => lit(semantic_mask),
            },
            id_type,
        );

        let mut columns = Vec::with_capacity(schema.fields().len());
        for (index, (qualifier, field)) in schema.iter().enumerate() {
            let position = binding_count + index;
            let grouped_column =
                Expr::Column(Column::from(grouped_schema.qualified_field(position)));
            let (expr, on_empty) = match index.cmp(&expr_count) {
                Ordering::Less => (grouped_column, None),
                Ordering::Equal => (id.clone(), Some(empty_set_id.clone())),
                Ordering::Greater => {
                    let aggregate = &aggr_expr[index - expr_count - 1];
                    let on_empty = if empty_set_count > 0 {
                        let Some(value) =
                            value_on_empty_input(aggregate, field.data_type())?
                        else {
                            return Ok(Removal::Declined(format!(
                                "the value of `{aggregate}` on empty input is not known"
                            )));
                        };
                        Some(lit(value))
                    } else {
                        None
                    };
                    (grouped_column, on_empty)
                }
            };
            columns.push(OutputColumn {
                expr,
                inner_name: self.names.next("output"),
                qualifier: qualifier.cloned(),
                name: field.name().clone(),
                on_empty,
            });
        }

        if empty_set_count == 0 {
            let expr = columns
                .into_iter()
                .map(|column| column.expr.alias_qualified(column.qualifier, column.name))
                .chain(self.columns())
                .collect::<Vec<_>>();
            let projection = Projection::try_new(expr, Arc::new(grouped))?;
            return Ok(Removal::Removed(LogicalPlan::Projection(projection)));
        }
        self.add_empty_groups(grouped, columns, copies.as_ref())
    }

    /// Returns a row for each binding that `grouped` has no group for, where
    /// `grouped` is an aggregate without `GROUP BY` or with an empty grouping
    /// set, grouped by the columns of $D$ as well.
    ///
    /// An aggregate without `GROUP BY` returns one row on empty input, but
    /// `grouped` returns no row for a binding without input rows. A left join
    /// of $D$ with `grouped` gives that binding a row, in which each aggregate
    /// takes its value on empty input, such as 0 for `count`. A marker column
    /// tells these rows apart from rows in which an aggregate is NULL.
    ///
    /// `columns` are the columns of the result, read from `grouped`. A column
    /// with a value for an empty group takes that value in the row of a binding
    /// without a group; the others are NULL there. With `copies`, the name of a
    /// column and a number $k$, such a binding gets $k$ rows instead, in which
    /// that column holds 0 to $k - 1$, for an aggregate with $k$ empty grouping
    /// sets.
    fn add_empty_groups(
        &self,
        grouped: LogicalPlan,
        columns: Vec<OutputColumn>,
        copies: Option<&(String, usize)>,
    ) -> Result<Removal> {
        // Alias both sides of the join, because both have the columns of D.
        let domain_alias = self.names.next("domain_scan");
        let grouped_alias = self.names.next("grouped");
        let marker = self.names.next("present");
        let grouped = LogicalPlanBuilder::from(grouped)
            .project(
                self.columns()
                    .chain(
                        columns
                            .iter()
                            .map(|column| column.expr.clone().alias(&column.inner_name)),
                    )
                    .chain([lit(true).alias(&marker)]),
            )?
            .alias(&grouped_alias)?
            .build()?;
        let keys = self
            .bindings
            .iter()
            .map(|(_, name)| {
                (
                    Column::new(Some(domain_alias.as_str()), name),
                    Column::new(Some(grouped_alias.as_str()), name),
                )
            })
            .unzip::<_, _, Vec<_>, Vec<_>>();
        let mut joined = LogicalPlanBuilder::from(LogicalPlan::from(self.cte.scan()))
            .alias(&domain_alias)?
            .join_detailed(
                grouped,
                JoinType::Left,
                keys,
                None,
                NullEquality::NullEqualsNull,
            )?
            .build()?;

        let is_empty_group =
            Expr::Column(Column::new(Some(grouped_alias.as_str()), &marker)).is_null();
        // Give a binding without a group one row for each copy, and keep one
        // row of the others.
        if let Some((name, count)) = copies {
            let ordinals = LogicalPlanBuilder::values(
                (0..*count)
                    .map(|ordinal| vec![lit(ordinal as u64)])
                    .collect(),
            )?
            .project([Expr::Column(Column::new_unqualified("column1")).alias(name)])?
            .build()?;
            let ordinal = Expr::Column(Column::new_unqualified(name));
            joined = LogicalPlanBuilder::from(joined)
                .join_on(
                    ordinals,
                    JoinType::Inner,
                    [is_empty_group.clone().or(ordinal.eq(lit(0u64)))],
                )?
                .build()?;
        }

        let expr = columns
            .into_iter()
            .map(|column| {
                let value = Expr::Column(Column::new(
                    Some(grouped_alias.as_str()),
                    &column.inner_name,
                ));
                let value = match column.on_empty {
                    Some(on_empty) => {
                        when(is_empty_group.clone(), on_empty).otherwise(value)?
                    }
                    None => value,
                };
                Ok(value.alias_qualified(column.qualifier, column.name))
            })
            .chain(self.bindings.iter().map(|(_, name)| {
                Ok(Expr::Column(Column::new(Some(domain_alias.as_str()), name))
                    .alias(name))
            }))
            .collect::<Result<Vec<_>>>()?;
        let projection = Projection::try_new(expr, Arc::new(joined))?;
        Ok(Removal::Removed(LogicalPlan::Projection(projection)))
    }

    /// The columns of $D$, as they appear in the output of [`Self::push_down`].
    fn columns(&self) -> impl Iterator<Item = Expr> + '_ {
        self.bindings
            .iter()
            .map(|(_, name)| Expr::Column(Column::new_unqualified(name)))
    }

    /// Replaces each outer reference to a binding in `expr` with the column of
    /// $D$ for that binding.
    pub(super) fn replace_outer_references(&self, expr: Expr) -> Result<Expr> {
        expr.transform_up(|expr| match &expr {
            Expr::OuterReferenceColumn(_, column) => match self.name_of(column) {
                Some(name) => Ok(Transformed::yes(Expr::Column(
                    Column::new_unqualified(name),
                ))),
                None => Ok(Transformed::no(expr)),
            },
            _ => Ok(Transformed::no(expr)),
        })
        .map(|transformed| transformed.data)
    }

    fn replace_outer_references_in_sort(
        &self,
        order_by: Vec<SortExpr>,
    ) -> Result<Vec<SortExpr>> {
        order_by
            .into_iter()
            .map(|sort| {
                let expr = self.replace_outer_references(sort.expr)?;
                Ok(SortExpr { expr, ..sort })
            })
            .collect()
    }

    /// Returns true if an expression of `plan` or of one of its inputs reads a
    /// binding.
    fn is_read_by(&self, plan: &LogicalPlan) -> Result<bool> {
        plan.exists(|node| {
            let mut reads = false;
            node.apply_expressions(|expr| {
                reads = self.reads_binding(expr)?;
                Ok(if reads {
                    TreeNodeRecursion::Stop
                } else {
                    TreeNodeRecursion::Continue
                })
            })?;
            Ok(reads)
        })
    }

    fn reads_binding(&self, expr: &Expr) -> Result<bool> {
        expr.exists(|expr| {
            Ok(matches!(
                expr,
                Expr::OuterReferenceColumn(_, column) if self.name_of(column).is_some()
            ))
        })
    }

    fn position_of(&self, column: &Column) -> Option<usize> {
        self.bindings
            .iter()
            .position(|(binding, _)| binding == column)
    }

    fn name_of(&self, column: &Column) -> Option<&str> {
        self.bindings
            .iter()
            .find(|(binding, _)| binding == column)
            .map(|(_, name)| name.as_str())
    }
}

/// Where the projection above an aggregate that the dependent join has been
/// pushed through, see [`Domain::push_through_aggregate`], gets the value of
/// a grouping expression of the original aggregate.
enum GroupOutput {
    /// The grouping column at this position of the new aggregate.
    Grouped(usize),
    /// This expression over the columns of $D$, for a grouping expression
    /// that reads only bindings.
    FromDomain(Expr),
}

/// A column of the result of an aggregate that the dependent join has been
/// pushed through, see [`Domain::add_empty_groups`].
struct OutputColumn {
    /// The value of the column, read from the grouped aggregate.
    expr: Expr,
    /// The name of the column between the grouped aggregate and the join with
    /// $D$.
    inner_name: String,
    qualifier: Option<TableReference>,
    name: String,
    /// The value of the column in the row of a binding without a group, or
    /// `None` for NULL.
    on_empty: Option<Expr>,
}

/// Returns the value of the aggregate expression `expr` on empty input, or
/// `None` if `expr` is not an aggregate function.
pub(super) fn value_on_empty_input(
    expr: &Expr,
    data_type: &DataType,
) -> Result<Option<datafusion_common::ScalarValue>> {
    match expr {
        Expr::Alias(alias) => value_on_empty_input(&alias.expr, data_type),
        Expr::AggregateFunction(aggregate) => {
            Ok(Some(aggregate.func.default_value(data_type)?))
        }
        _ => Ok(None),
    }
}

/// Returns the column of input `index` of `plan`, whose inputs are `inputs`,
/// that `plan` returns as `column`, or `None` if `plan` computes `column` or
/// takes it from another input.
fn input_column(
    plan: &LogicalPlan,
    inputs: &[&LogicalPlan],
    index: usize,
    column: &Column,
) -> Option<Column> {
    let input = inputs[index];
    match plan {
        // An output column that is a column of the input, renamed or not.
        LogicalPlan::Projection(projection) => {
            let position = projection.schema.index_of_column(column).ok()?;
            match projection.expr[position].clone().unalias_nested().data {
                Expr::Column(input_column) => Some(input_column),
                _ => None,
            }
        }
        // The alias may rename a column whose name an earlier column already
        // has, so the columns are matched by position.
        LogicalPlan::SubqueryAlias(alias) => {
            let position = alias.schema.index_of_column(column).ok()?;
            Some(Column::from(input.schema().qualified_field(position)))
        }
        LogicalPlan::Unnest(unnest) if unnest.exec_columns.contains(column) => None,
        // Only a column with one value in each partition or group keeps the
        // equivalence below the window or aggregate.
        LogicalPlan::Window(_) | LogicalPlan::Aggregate(_) => {
            key_columns(plan).contains(column).then(|| column.clone())
        }
        _ => {
            let from_input = input.schema().has_column(column);
            let from_other = inputs
                .iter()
                .enumerate()
                .any(|(other, plan)| other != index && plan.schema().has_column(column));
            (from_input && !from_other).then(|| column.clone())
        }
    }
}
