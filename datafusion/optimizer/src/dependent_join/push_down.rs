// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Pushes a dependent join with the binding domain $D$ down its right input,
//! one operator at a time.

use std::sync::Arc;

use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, DFSchema, JoinType, NullEquality, Result};
use datafusion_expr::expr::{Sort as SortExpr, WindowFunction};
use datafusion_expr::logical_plan::{FetchType, Limit, SkipType, Sort, Window};
use datafusion_expr::registry::FunctionRegistry;
use datafusion_expr::{
    Aggregate, Expr, ExprFunctionExt, Filter, LogicalPlan, LogicalPlanBuilder,
    MaterializedCteBuilder, Projection, Union, WindowFunctionDefinition, lit, when,
};

use super::{Names, Removal};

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
}

impl Domain<'_> {
    /// Returns the plan of $D \bowtie^{dep}$ `plan`: for each row of $D$, the
    /// rows of `plan` for that binding. Its columns are those of `plan`,
    /// followed by those of $D$.
    pub(super) fn push_down(&self, plan: LogicalPlan) -> Result<Removal> {
        // A dependent join with a right input that reads no binding is a
        // cross join.
        if !self.is_read_by(&plan)? {
            let plan = LogicalPlanBuilder::from(plan)
                .cross_join(self.cte.scan().into())?
                .build()?;
            return Ok(Removal::Removed(plan));
        }

        match plan {
            LogicalPlan::Filter(filter) => self.push_through_filter(filter),
            LogicalPlan::Projection(projection) => {
                self.push_through_projection(projection)
            }
            LogicalPlan::Union(union) => self.push_through_union(union),
            LogicalPlan::Aggregate(aggregate) => self.push_through_aggregate(aggregate),
            LogicalPlan::Limit(limit) => self.push_through_limit(limit),
            LogicalPlan::Sort(sort) => self.push_through_sort(sort),
            LogicalPlan::Window(window) => self.push_through_window(window),
            other => Ok(Removal::Declined(format!(
                "the dependent join can't be pushed through `{}`",
                other.display()
            ))),
        }
    }

    fn push_through_filter(&self, filter: Filter) -> Result<Removal> {
        let Filter {
            predicate, input, ..
        } = filter;
        let input = match self.push_down(Arc::unwrap_or_clone(input))? {
            Removal::Removed(input) => input,
            declined @ Removal::Declined(_) => return Ok(declined),
        };
        let predicate = self.replace_outer_references(predicate)?;
        let filter = Filter::try_new(predicate, Arc::new(input))?;
        Ok(Removal::Removed(LogicalPlan::Filter(filter)))
    }

    fn push_through_projection(&self, projection: Projection) -> Result<Removal> {
        let Projection {
            expr,
            input,
            schema,
            ..
        } = projection;
        let input = match self.push_down(Arc::unwrap_or_clone(input))? {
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

    fn push_through_union(&self, union: Union) -> Result<Removal> {
        let mut inputs = Vec::with_capacity(union.inputs.len());
        for input in union.inputs {
            match self.push_down(Arc::unwrap_or_clone(input))? {
                Removal::Removed(input) => inputs.push(Arc::new(input)),
                declined @ Removal::Declined(_) => return Ok(declined),
            }
        }
        Ok(Removal::Removed(LogicalPlan::Union(Union::try_new(
            inputs,
        )?)))
    }

    /// Keeps the first rows for each binding rather than the first rows of all
    /// bindings together. A limit directly above a sort keeps the first rows
    /// in the sort's order.
    fn push_through_limit(&self, limit: Limit) -> Result<Removal> {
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
        self.keep_first_rows(input, order_by, skip, fetch)
    }

    /// A sort with a fetch keeps the first rows for each binding. A sort
    /// without one sorts the rows of all bindings together, as it would
    /// for one binding.
    fn push_through_sort(&self, sort: Sort) -> Result<Removal> {
        let Sort { expr, input, fetch } = sort;
        if fetch.is_some() {
            return self.keep_first_rows(input, expr, 0, fetch);
        }
        let input = match self.push_down(Arc::unwrap_or_clone(input))? {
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
    /// numbered for each binding, as Neumann 2025, §4.4 describes.
    fn keep_first_rows(
        &self,
        input: Arc<LogicalPlan>,
        order_by: Vec<SortExpr>,
        skip: usize,
        fetch: Option<usize>,
    ) -> Result<Removal> {
        let input = match self.push_down(Arc::unwrap_or_clone(input))? {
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

    /// Partitions each window by the columns of $D$ as well, so that it
    /// computes its partitions for each binding separately.
    fn push_through_window(&self, window: Window) -> Result<Removal> {
        let Window {
            input,
            window_expr,
            schema,
        } = window;
        let input_width = input.schema().fields().len();
        let input = match self.push_down(Arc::unwrap_or_clone(input))? {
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

    /// Groups by the columns of $D$ as well, so that the aggregate computes its
    /// groups for each binding separately.
    fn push_through_aggregate(&self, aggregate: Aggregate) -> Result<Removal> {
        let Aggregate {
            input,
            group_expr,
            aggr_expr,
            schema,
            ..
        } = aggregate;
        if group_expr
            .iter()
            .any(|expr| matches!(expr, Expr::GroupingSet(_)))
        {
            return Ok(Removal::Declined(
                "the dependent join can't be pushed through grouping sets".to_string(),
            ));
        }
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
        let input = match self.push_down(Arc::unwrap_or_clone(input))? {
            Removal::Removed(input) => input,
            declined @ Removal::Declined(_) => return Ok(declined),
        };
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
            return self.add_empty_groups(grouped, &aggr_expr, &schema);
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

    /// Returns a row for each binding that `grouped`, an aggregate without
    /// `GROUP BY` grouped by the columns of $D$, has no group for.
    ///
    /// An aggregate without `GROUP BY` returns one row on empty input, but
    /// `grouped` returns no row for a binding without input rows. A left join
    /// of $D$ with `grouped` gives that binding a row, in which each aggregate
    /// takes its value on empty input, such as 0 for `count`. A marker column
    /// tells these rows apart from rows in which an aggregate is NULL.
    fn add_empty_groups(
        &self,
        grouped: LogicalPlan,
        aggr_expr: &[Expr],
        schema: &DFSchema,
    ) -> Result<Removal> {
        let mut values_on_empty_input = Vec::with_capacity(aggr_expr.len());
        for (expr, field) in aggr_expr.iter().zip(schema.fields()) {
            match value_on_empty_input(expr, field.data_type())? {
                Some(value) => values_on_empty_input.push(value),
                None => {
                    return Ok(Removal::Declined(format!(
                        "the value of `{expr}` on empty input is not known"
                    )));
                }
            }
        }

        // Alias both sides of the join, because both have the columns of D.
        let domain_alias = self.names.next("domain_scan");
        let grouped_alias = self.names.next("grouped");
        let marker = self.names.next("present");
        // The grouped aggregate returns the columns of D, then the aggregates,
        // whose names change when their arguments read bindings.
        let grouped_schema = Arc::clone(grouped.schema());
        let aggregates = schema.iter().enumerate().map(|(index, (_, field))| {
            Expr::Column(Column::from(
                grouped_schema.qualified_field(self.bindings.len() + index),
            ))
            .alias(field.name())
        });
        let grouped = LogicalPlanBuilder::from(grouped)
            .project(
                self.columns()
                    .chain(aggregates)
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
        let joined = LogicalPlanBuilder::from(LogicalPlan::from(self.cte.scan()))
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
        let expr = schema
            .iter()
            .zip(values_on_empty_input)
            .map(|((qualifier, field), value)| {
                let aggregate =
                    Expr::Column(Column::new(Some(grouped_alias.as_str()), field.name()));
                Ok(when(is_empty_group.clone(), lit(value))
                    .otherwise(aggregate)?
                    .alias_qualified(qualifier.cloned(), field.name()))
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
    fn replace_outer_references(&self, expr: Expr) -> Result<Expr> {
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

/// Returns the value of the aggregate expression `expr` on empty input, or
/// `None` if `expr` is not an aggregate function.
fn value_on_empty_input(
    expr: &Expr,
    data_type: &arrow::datatypes::DataType,
) -> Result<Option<datafusion_common::ScalarValue>> {
    match expr {
        Expr::Alias(alias) => value_on_empty_input(&alias.expr, data_type),
        Expr::AggregateFunction(aggregate) => {
            Ok(Some(aggregate.func.default_value(data_type)?))
        }
        _ => Ok(None),
    }
}
