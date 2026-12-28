// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Replaces dependent joins with ordinary joins: the second phase of
//! [`DecorrelateDependentJoins`](super::DecorrelateDependentJoins).
//!
//! [`remove_dependent_joins`] walks the plan from the top down and calls
//! [`remove_dependent_join`] for each [`DependentJoin`] that the first phase,
//! in [`super::from_subqueries`], created. Each function that can fail to
//! remove a dependent join returns a [`Removal`]: the replacement plan, or the
//! reason why the rule refuses. A refusal goes up unchanged, and the rule then
//! returns its input plan.
//!
//! # The three steps of [`remove_dependent_join`]
//!
//! 1. If the kind asks only whether the right input returns a row
//!    ([`reads_only_existence`]), remove the limits that can't change that
//!    ([`without_existence_limits`]), and answer without a join if the right
//!    input always returns a row ([`always_returns_a_row`]).
//!    Choose the join type from the kind, and refuse what the rule can't
//!    remove yet: a scalar subquery that [`returns_one_row_per_binding`]
//!    can't show to return at most one row per binding, a subquery expression
//!    inside the right input that reads the left input
//!    ([`find_left_column_read_by_subquery`]), or a volatile guard.
//! 2. The fast path: if every expression of the right input that reads a
//!    binding is a conjunct that [`pull_up`] can move up to the join, join on
//!    those conjuncts ([`join_on_pulled_up_predicates`]). [`PulledUp`] holds the
//!    right input without the conjuncts, and the conjuncts.
//! 3. The general path, through the binding domain $D$ (Neumann and Kemper
//!    2015). Refuse if the right input still contains a correlated subquery
//!    expression ([`find_correlated_subquery`]). Otherwise build $D$, the
//!    distinct bindings of the left input for which the guard is true, push
//!    the dependent join down the right input with [`Domain::push_down`],
//!    and join the left input with the result on the bindings, NULL equal to
//!    NULL. Where an equality makes every binding equal to a column of the
//!    subtree below it, the push-down gives each row that column as its
//!    binding instead of joining with $D$ (substitution). If no part of the
//!    result reads $D$ then, join the left input with it directly, NULL equal
//!    to nothing, and build no $D$. A right input that ends in an aggregate
//!    without `GROUP BY` reads $D$ for the row of a binding without input
//!    rows; [`join_through_groupless_aggregate`] joins it directly instead if
//!    substitution removes every other read.
//!
//! The rest of this module serves those steps:
//!
//! | Item                     | Purpose                                                                                       |
//! | ------------------------ | --------------------------------------------------------------------------------------------- |
//! | [`SharedLeft`]           | Reads the left input twice, once for $D$ and once for the join: evaluated twice if that is cheap and deterministic ([`can_evaluate_twice`]), materialized otherwise |
//! | [`AliasedRight`]         | Puts the new right input under a fresh alias, so its columns can't clash with those of the left input, and finds a column by its position before the alias |
//! | [`join_inputs`]          | Builds the join for both paths: keys, condition, pulled-up predicates, guard, and the null-aware mark or anti join for `IN` and `NOT IN` |
//! | [`in_from_mark_joins`]   | Builds the result of an `IN` comparison that can't be the first key of a null-aware join, such as one over a type that can't be hashed, from three plain mark joins |
//! | [`evaluate_under_guard`] | Evaluates the parts of the condition and of the pulled-up predicates that read only the left input under the guard |
//! | [`restore_schema`]       | Gives the join the schema of the dependent join it replaces                                   |
//!
//! # The push-down
//!
//! [`Domain::push_down`] returns $D \bowtie^{dep} R$ without dependent join:
//! for each row of $D$, the rows of $R$ for that binding, with the columns of
//! $D$ added. It has one function for each operator it can push through. A
//! subtree that reads no binding becomes a cross join with $D$, unless
//! equalities above it substitute the bindings, and at any other operator
//! that reads a binding, the push-down refuses.
//!
//! When the push-down meets the dependent join of a nested subquery, it pushes
//! $D$ into that join's left input and calls [`remove_dependent_join`] on it
//! right away (`Domain::push_through_dependent_join`). The two functions call
//! each other recursively, and that is how the general path removes the
//! dependent joins nested in a right input. After the fast path, the walk of
//! the rule reaches them in the new plan and removes them itself.
//!
//! # Examples
//!
//! These plans are the output of the rule (`logical_plan after
//! decorrelate_dependent_joins` in `EXPLAIN VERBOSE`), for tables `t1(a, k, v)`
//! and `t2(k, v)`.
//!
//! The fast path: for
//! `SELECT t1.a FROM t1 WHERE EXISTS (SELECT 1 FROM t2 WHERE t2.k = t1.k)`,
//! [`pull_up`] moves `t2.k = outer_ref(t1.k)` up to the join, and adds `t2.k`
//! to the subquery's projection:
//!
//! ```text
//! Projection: t1.a
//!   LeftSemi Join:  Filter: __dj_right_1.k = t1.k
//!     TableScan: t1
//!     SubqueryAlias: __dj_right_1
//!       Projection: Int64(1), t2.k
//!         TableScan: t2
//! ```
//!
//! The general path, continuing the example of [`super::from_subqueries`]:
//! the inequality `t2.k > t1.k` fixes no column, so neither [`pull_up`] nor
//! substitution removes the binding, and the rule builds $D$
//! (`__dj_domain_4`) from the rows that take the `THEN`. The left input is a
//! plain scan, so [`SharedLeft`] reads it twice. The push-down cross joins the
//! scan of `t2` with $D$, replaces the outer reference with `__dj_binding_3`,
//! groups by it, and adds a row for each binding without input rows, in which
//! `max` is NULL (the left join of `__dj_domain_scan_5` with `__dj_grouped_6`).
//! [`restore_schema`] adds the projection above the final left join.
//!
//! ```text
//! Projection: t1.a, CASE WHEN t1.a > Int32(1) THEN __dj_scalar_2 END AS CASE WHEN t1.a > Int64(1) THEN max(t2.v) END
//!   MaterializedCte: name=__dj_domain_4
//!     Distinct:
//!       Projection: t1.k AS __dj_binding_3
//!         Filter: t1.a > Int32(1) IS TRUE
//!           TableScan: t1
//!     Projection: t1.a, t1.k, t1.v, __dj_right_1.__dj_scalar_2 AS __dj_scalar_2
//!       Left Join: t1.k = __dj_right_1.__dj_binding_3
//!         TableScan: t1
//!         SubqueryAlias: __dj_right_1
//!           Projection: max(t2.v) AS __dj_scalar_2, __dj_binding_3
//!             Projection: max(t2.v), __dj_binding_3
//!               Projection: CASE WHEN __dj_grouped_6.__dj_present_7 IS NULL THEN Int32(NULL) ELSE __dj_grouped_6.max(t2.v) END AS max(t2.v), __dj_domain_scan_5.__dj_binding_3 AS __dj_binding_3
//!                 Left Join: __dj_domain_scan_5.__dj_binding_3 = __dj_grouped_6.__dj_binding_3
//!                   SubqueryAlias: __dj_domain_scan_5
//!                     MaterializedCteScan: name=__dj_domain_4
//!                   SubqueryAlias: __dj_grouped_6
//!                     Projection: __dj_binding_3, max(t2.v) AS max(t2.v), Boolean(true) AS __dj_present_7
//!                       Aggregate: groupBy=[[__dj_binding_3]], aggr=[[max(t2.v)]]
//!                         Filter: t2.k > __dj_binding_3
//!                           Cross Join:
//!                             TableScan: t2
//!                             MaterializedCteScan: name=__dj_domain_4
//! ```

use std::collections::HashSet;
use std::sync::Arc;

use datafusion_common::tree_node::{
    Transformed, TransformedResult, TreeNode, TreeNodeRecursion,
};
use datafusion_common::{
    Column, DFSchema, DFSchemaRef, NullEquality, Result, ScalarValue, internal_err,
};
use datafusion_expr::expr::{BinaryExpr, Case};
use datafusion_expr::logical_plan::{
    Aggregate, Distinct, EmptyRelation, FetchType, Projection, SkipType, Sort,
    SubqueryAlias,
};
use datafusion_expr::registry::FunctionRegistry;
use datafusion_expr::utils::{conjunction, split_conjunction};
use datafusion_expr::{
    Expr, ExprSchemable, Filter, JoinType, LogicalPlan, LogicalPlanBuilder,
    MaterializedCteBuilder, MaterializedCtePlan, Operator, binary_expr, lit, when,
};

use crate::decorrelate::is_partitionable_equality;
use crate::decorrelate_predicate_subquery::{
    in_element_may_hide_null, key_may_be_null_in_scope, order_null_aware_values,
    values_are_first_keys,
};

use super::node::{DependentJoin, DependentJoinKind};
use super::pull_up::{PulledUp, pull_up};
use super::push_down::{Domain, value_on_empty_input};
use super::{Names, Removal, free_outer_references};

/// Replaces the dependent joins of `plan` with ordinary joins, from the top
/// down. Removing a dependent join through $D$ also removes the dependent
/// joins nested in its right input. Returns the reason of the first dependent
/// join that can't be removed.
pub(super) fn remove_dependent_joins(
    plan: LogicalPlan,
    names: &Names,
    registry: Option<&dyn FunctionRegistry>,
) -> Result<Removal> {
    let mut declined = None;
    let removed = plan.transform_down_with_subqueries(|plan| {
        let Some(join) = DependentJoin::from_plan(&plan) else {
            return Ok(Transformed::no(plan));
        };
        match remove_dependent_join(join, names, registry)? {
            Removal::Removed(new_plan) => Ok(Transformed::yes(new_plan)),
            Removal::Declined(reason) => {
                declined = Some(reason);
                Ok(Transformed::new(plan, false, TreeNodeRecursion::Stop))
            }
        }
    })?;
    if let Some(reason) = declined {
        return Ok(Removal::Declined(reason));
    }

    let mut remaining = None;
    removed.data.apply_with_subqueries(|plan| {
        if DependentJoin::from_plan(plan).is_some() {
            remaining = Some(plan.display().to_string());
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    if let Some(remaining) = remaining {
        return internal_err!(
            "decorrelate_dependent_joins returned a plan that contains a dependent join: {remaining}"
        );
    }
    Ok(Removal::Removed(removed.data))
}

/// Replaces a dependent join with ordinary joins.
///
/// If the right input reads bindings only in filters that can move up to the
/// join, the dependent join becomes an ordinary join with those filters as its
/// condition. Otherwise the right input is evaluated once for each row of the
/// binding domain $D$, and a join matches the results to the rows of the left
/// input (Neumann and Kemper 2015, §3.2):
///
/// $L \bowtie^{dep} R \equiv L \bowtie_{L =_{A(D)} D} (D \bowtie^{dep} R)$
pub(super) fn remove_dependent_join(
    join: &DependentJoin,
    names: &Names,
    registry: Option<&dyn FunctionRegistry>,
) -> Result<Removal> {
    let simplified_right = match without_existence_limits(join)? {
        Some(right) => Some(right),
        None => without_distinct(join)?,
    };
    if let Some(right) = simplified_right {
        let join = DependentJoin::try_new(
            Arc::clone(&join.left),
            Arc::new(right),
            join.right_alias.clone(),
            join.kind.clone(),
            join.bindings.clone(),
            join.condition.clone(),
            join.guard.clone(),
        )?;
        return remove_dependent_join(&join, names, registry);
    }
    if reads_only_existence(join) && always_returns_a_row(&join.right) {
        return without_join_for_existing_row(join).map(Removal::Removed);
    }

    let join_type = match &join.kind {
        DependentJoinKind::Semi => JoinType::LeftSemi,
        DependentJoinKind::Anti => JoinType::LeftAnti,
        DependentJoinKind::Mark { .. } => JoinType::LeftMark,
        // DataFusion has no join that fails when a row of the left input finds
        // a second match. Until it has one, the rule accepts only a right input
        // that returns at most one row for each binding, for which a left join
        // gives the same rows.
        DependentJoinKind::Single if returns_one_row_per_binding(&join.right) => {
            JoinType::Left
        }
        // A scalar subquery that reads no outer column reaches the rule when
        // `enable_physical_uncorrelated_scalar_subquery` is off, or when a
        // rule removed its outer references but left them in
        // `outer_ref_columns`. `ScalarSubqueryToJoin` makes either a left join
        // on `true` whether or not it returns at most one row, and so does the
        // rule: for a subquery that returns more rows, each row of the left
        // input appears once per row, as the option's documentation warns.
        DependentJoinKind::Single if free_outer_references(&join.right)?.is_empty() => {
            JoinType::Left
        }
        DependentJoinKind::Single => {
            return Ok(Removal::Declined(format!(
                "the scalar subquery `{}` doesn't return at most one row per binding: it doesn't end in an aggregate without GROUP BY or grouped by columns fixed by outer references, or in a limit of one row, and its maximum number of rows isn't 1",
                join.right.display()
            )));
        }
        DependentJoinKind::Inner => JoinType::Inner,
        DependentJoinKind::Left => JoinType::Left,
    };

    // The bindings are the outer references of the right input's own
    // operators. A subquery inside the right input can read columns of the
    // left input as well, which no binding stands for.
    if let Some(column) = find_left_column_read_by_subquery(join)? {
        return Ok(Removal::Declined(format!(
            "a subquery inside the {} subquery reads the column {} of the left input `{}`",
            join.kind,
            column.flat_name(),
            join.left.display()
        )));
    }

    // The guard is evaluated twice: for D and in the expression that reads
    // the subquery's column. A volatile guard can be true in one and false in
    // the other.
    if let Some(guard) = join.guard.as_ref().filter(|guard| guard.is_volatile()) {
        return Ok(Removal::Declined(format!(
            "the guard {guard} of the {} subquery is volatile",
            join.kind
        )));
    }

    // If the right input reads bindings only in filters that can move up to
    // the join, join on those filters and build no D.
    if let Some(pulled_up) = pull_up(
        Arc::unwrap_or_clone(Arc::clone(&join.right)),
        &join.bindings,
    )? {
        return join_on_pulled_up_predicates(join, join_type, pulled_up, names);
    }

    if let Some(subquery) = find_correlated_subquery(&join.right)? {
        return Ok(Removal::Declined(format!(
            "the {} subquery contains the correlated subquery `{subquery}`",
            join.kind
        )));
    }

    // Build D from the rows of the left input for which the guard is true, so
    // that the right input is evaluated only for bindings that the original
    // expression evaluates it for. Each binding gets a column with a fresh
    // name, which no column of the right input has.
    let left = SharedLeft::new(Arc::unwrap_or_clone(Arc::clone(&join.left)), names)?;
    let bindings = join
        .bindings
        .iter()
        .map(|column| (column.clone(), names.next("binding")))
        .collect::<Vec<_>>();
    let mut guarded_left = LogicalPlanBuilder::from(left.read());
    if let Some(guard) = &join.guard {
        guarded_left = guarded_left.filter(guard.clone())?;
    }
    let domain_body = guarded_left
        .project(
            bindings
                .iter()
                .map(|(column, name)| Expr::Column(column.clone()).alias(name)),
        )?
        .distinct()?
        .build()?;
    let domain_cte = MaterializedCteBuilder::new(names.next("domain"), domain_body);

    let domain = Domain {
        cte: &domain_cte,
        bindings: &bindings,
        names,
        registry,
        equivalences: vec![],
    };
    if let Some(plan) = join_through_groupless_aggregate(join, &domain, names)? {
        return Ok(Removal::Removed(plan));
    }
    let right = match domain.push_down(Arc::unwrap_or_clone(Arc::clone(&join.right)))? {
        Removal::Removed(right) => right,
        declined @ Removal::Declined(_) => return Ok(declined),
    };

    // If substitution replaced every read of D, the right input gives each
    // row its binding values itself: join the left input with it directly, on
    // `binding = outer column`, NULL equal to nothing. Each substituted
    // equality rejected NULL in the original subquery. Without D, nothing
    // else restricts the right input to the rows for which the guard is true.
    if !reads_cte(&right, &domain_cte)? {
        let predicates = bindings
            .iter()
            .map(|(column, name)| {
                let (_, field) =
                    join.left.schema().qualified_field_from_column(column)?;
                Ok(Expr::Column(Column::new_unqualified(name)).eq(
                    Expr::OuterReferenceColumn(Arc::clone(field), column.clone()),
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        let right = AliasedRight::new(right, &join.right_alias)?;
        return join_inputs(
            Arc::unwrap_or_clone(Arc::clone(&join.left)),
            &right,
            join,
            join_type,
            vec![],
            predicates,
            join.guard.as_ref(),
            names,
        );
    }

    // Match each row of the left input with the results for its bindings.
    let right = AliasedRight::new(right, &join.right_alias)?;
    let keys = bindings
        .iter()
        .map(|(column, name)| {
            Ok((
                column.clone(),
                right.column(&Column::new_unqualified(name))?,
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    // D holds only the bindings of the rows for which the guard is true.
    let joined = match join_inputs(
        left.read(),
        &right,
        join,
        join_type,
        keys,
        vec![],
        None,
        names,
    )? {
        Removal::Removed(joined) => joined,
        declined @ Removal::Declined(_) => return Ok(declined),
    };

    let plan = domain_cte.build(joined)?.into();
    Ok(Removal::Removed(left.wrap(plan)?))
}

/// Replaces `join`, whose right input ends in an aggregate without `GROUP BY`
/// below projections, aliases and filters, with a left join of its left input
/// and that aggregate grouped by the bindings, if substitution removes every
/// read of $D$ from the aggregate's input. Returns `None` otherwise, and for a
/// `join` with a condition.
///
/// The aggregate returns a row for a binding without input rows, which the
/// grouped aggregate doesn't. The left join gives such a binding NULL in each
/// column of the grouped aggregate, and `CASE WHEN marker IS NULL THEN value
/// END` gives it the aggregate's value on empty input instead, as in
/// `ScalarSubqueryToJoin`. The projections, aliases and filters above the
/// aggregate handle each row on their own, so they are evaluated on the
/// joined row instead: a projection's expressions read those of the operator
/// below it, and the filters become one condition, which decides whether the
/// right input returns its row.
fn join_through_groupless_aggregate(
    join: &DependentJoin,
    domain: &Domain,
    names: &Names,
) -> Result<Option<LogicalPlan>> {
    if join.condition.is_some() {
        return Ok(None);
    }

    // Find the aggregate below the operators that handle each row on their
    // own. Their expressions are evaluated once for each place that reads
    // them, so a volatile one stops the rewrite, as does one that reads an
    // outer column.
    let mut above = vec![];
    let mut plan = join.right.as_ref();
    let aggregate = loop {
        let input = match plan {
            LogicalPlan::Projection(Projection { input, .. })
            | LogicalPlan::Filter(Filter { input, .. })
            | LogicalPlan::SubqueryAlias(SubqueryAlias { input, .. }) => input,
            LogicalPlan::Aggregate(aggregate) if aggregate.group_expr.is_empty() => {
                break aggregate;
            }
            _ => return Ok(None),
        };
        let mut evaluable = true;
        plan.apply_expressions(|expr| {
            evaluable &= !expr.is_volatile() && !expr.contains_outer();
            Ok(TreeNodeRecursion::Continue)
        })?;
        if !evaluable {
            return Ok(None);
        }
        above.push(plan);
        plan = input;
    };

    // Group the aggregate by the bindings, which substitution gives its input.
    let input =
        match domain.push_down(Arc::unwrap_or_clone(Arc::clone(&aggregate.input)))? {
            Removal::Removed(input) => input,
            Removal::Declined(_) => return Ok(None),
        };
    if reads_cte(&input, domain.cte)? {
        return Ok(None);
    }
    let mut empty_values = Vec::with_capacity(aggregate.aggr_expr.len());
    for (expr, (_, field)) in aggregate.aggr_expr.iter().zip(aggregate.schema.iter()) {
        let Some(value) = value_on_empty_input(expr, field.data_type())? else {
            return Ok(None);
        };
        empty_values.push(value);
    }
    let aggr_expr = aggregate
        .aggr_expr
        .iter()
        .cloned()
        .map(|expr| domain.replace_outer_references(expr))
        .collect::<Result<Vec<_>>>()?;
    let group_expr = domain
        .bindings
        .iter()
        .map(|(_, name)| Expr::Column(Column::new_unqualified(name)))
        .collect::<Vec<_>>();
    let grouped = LogicalPlan::Aggregate(Aggregate::try_new(
        Arc::new(input),
        group_expr,
        aggr_expr,
    )?);
    let marker = names.next("present");
    let grouped = LogicalPlanBuilder::from(grouped.clone())
        .project(
            grouped
                .schema()
                .columns()
                .into_iter()
                .map(Expr::Column)
                .chain([lit(true).alias(&marker)]),
        )?
        .build()?;
    let right = AliasedRight::new(grouped, &join.right_alias)?;

    // The aggregate's columns in the joined row, then the columns of each
    // operator above it, in terms of the columns of the join.
    let has_no_group =
        Expr::Column(right.column(&Column::new_unqualified(&marker))?).is_null();
    let unaliased = Arc::clone(&right.unaliased);
    let mut outputs = empty_values
        .into_iter()
        .enumerate()
        .map(|(index, value)| {
            let position = domain.bindings.len() + index;
            let column = Expr::Column(
                right.column(&Column::from(unaliased.qualified_field(position)))?,
            );
            Ok(if value.is_null() {
                column
            } else {
                when(has_no_group.clone(), lit(value)).otherwise(column)?
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let mut schema = Arc::clone(&aggregate.schema);
    let mut conditions = vec![];
    for node in above.into_iter().rev() {
        let inline = |expr: Expr| -> Result<Expr> {
            expr.unalias_nested()
                .data
                .transform_up(|expr| match expr {
                    Expr::Column(column) => Ok(Transformed::yes(
                        outputs[schema.index_of_column(&column)?].clone(),
                    )),
                    other => Ok(Transformed::no(other)),
                })
                .data()
        };
        match node {
            LogicalPlan::Projection(projection) => {
                outputs = projection
                    .expr
                    .iter()
                    .cloned()
                    .map(inline)
                    .collect::<Result<Vec<_>>>()?;
            }
            LogicalPlan::Filter(filter) => {
                conditions.push(inline(filter.predicate.clone())?)
            }
            _ => {}
        }
        schema = Arc::clone(node.schema());
    }

    // Join each row of the left input with the group of its bindings.
    let mut condition = domain
        .bindings
        .iter()
        .map(|(column, name)| {
            Ok(Expr::Column(column.clone())
                .eq(Expr::Column(right.column(&Column::new_unqualified(name))?)))
        })
        .collect::<Result<Vec<_>>>()?;
    // Without D, nothing else restricts the right input to the rows for which
    // the guard is true.
    if let Some(guard) = &join.guard {
        condition.insert(0, guard.clone());
    }
    let joined = LogicalPlanBuilder::from(Arc::unwrap_or_clone(Arc::clone(&join.left)))
        .join_detailed(
            right.plan.clone(),
            JoinType::Left,
            (Vec::<Column>::new(), Vec::<Column>::new()),
            // A dependent join without bindings or guard matches every row.
            Some(conjunction(condition).unwrap_or_else(|| lit(true))),
            NullEquality::NullEqualsNothing,
        )?
        .build()?;

    // Whether the right input returns its row, and its columns.
    let filter = conjunction(conditions);
    let returns_row = match &filter {
        Some(filter) => filter.clone().is_true(),
        None => lit(true),
    };
    let right_columns = |filtered: bool| {
        outputs
            .iter()
            .cloned()
            .zip(join.right.schema().iter())
            .map(|(expr, (qualifier, field))| {
                let expr = match &filter {
                    Some(filter) if filtered => {
                        when(filter.clone().is_true(), expr).end()?
                    }
                    _ => expr,
                };
                Ok(expr.alias_qualified(qualifier.cloned(), field.name()))
            })
            .collect::<Result<Vec<_>>>()
    };
    let left_columns = join.left.schema().columns().into_iter().map(Expr::Column);
    let builder = LogicalPlanBuilder::from(joined);
    let plan = match &join.kind {
        DependentJoinKind::Semi => builder.filter(returns_row)?.project(left_columns)?,
        DependentJoinKind::Anti => builder
            .filter(returns_row.is_false())?
            .project(left_columns)?,
        DependentJoinKind::Mark { column, .. } => {
            builder.project(left_columns.chain([returns_row.alias(column)]))?
        }
        DependentJoinKind::Inner => builder
            .filter(returns_row)?
            .project(left_columns.chain(right_columns(false)?))?,
        DependentJoinKind::Left | DependentJoinKind::Single => {
            builder.project(left_columns.chain(right_columns(true)?))?
        }
    };
    Ok(Some(plan.build()?))
}

/// Returns true if `plan` scans the materialized CTE that `cte` builds.
fn reads_cte(plan: &LogicalPlan, cte: &MaterializedCteBuilder) -> Result<bool> {
    let id = cte.scan().id();
    plan.exists(|node| {
        Ok(matches!(
            node,
            LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(scan)) if scan.id() == id
        ))
    })
}

/// Joins the left input of `join` with the right input from which [`pull_up()`]
/// removed the predicates that read bindings, on those predicates.
fn join_on_pulled_up_predicates(
    join: &DependentJoin,
    join_type: JoinType,
    pulled_up: PulledUp,
    names: &Names,
) -> Result<Removal> {
    let PulledUp { plan, predicates } = pulled_up;
    let right = AliasedRight::new(plan, &join.right_alias)?;
    join_inputs(
        Arc::unwrap_or_clone(Arc::clone(&join.left)),
        &right,
        join,
        join_type,
        vec![],
        predicates,
        // Without D, nothing else restricts the right input to the rows for
        // which the guard is true.
        join.guard.as_ref(),
        names,
    )
}

/// Builds the join that replaces `join`, with the schema of `join`.
///
/// The join matches each row of `left` with the rows of `right` whose `keys`
/// are equal, and for which the condition of `join` and the `predicates` are
/// true. The predicates read the columns of `left` as outer references, and
/// those of the right input as columns of the plan before the alias.
///
/// If `guard` is given, the join matches only the rows of `left` for which it
/// is true. The parts of the condition and of the predicates that read only
/// `left` are evaluated only for the rows for which the guard of `join` is
/// true, given or not: a join key, which `ExtractEquijoinPredicate` takes from
/// the equalities of the filter, is evaluated for every row.
///
/// In `keys`, NULL equals NULL: a row of D stands for one combination of
/// binding values, including combinations that contain NULL.
///
/// If `join` needs a null-aware join and its `IN` comparison wouldn't become
/// the first join key, which that join reads as the `IN` value, builds the
/// result from plain mark joins instead ([`in_from_mark_joins`]). Declines if
/// a multi-column `IN` has such comparisons, as `DecorrelatePredicateSubquery`
/// does.
#[expect(
    clippy::too_many_arguments,
    reason = "the two callers build the keys, predicates and guard differently"
)]
fn join_inputs(
    left: LogicalPlan,
    right: &AliasedRight,
    join: &DependentJoin,
    join_type: JoinType,
    keys: Vec<(Column, Column)>,
    predicates: Vec<Expr>,
    guard: Option<&Expr>,
    names: &Names,
) -> Result<Removal> {
    let read = |expr: Expr| read_under_guard(right, join, expr);

    // The comparison of `IN` or `NOT IN` needs a null-aware join only if, for
    // some tuple element, its value or the subquery's column can be NULL for a
    // row in the scope of an outer row, as in `DecorrelatePredicateSubquery`:
    // `x IN (SELECT y FROM t WHERE y = x)` can't be UNKNOWN. Each element holds
    // its value, the subquery's column, and whether either can be NULL in
    // scope.
    let in_elements = match (&join.kind, &join.condition) {
        (
            DependentJoinKind::Mark {
                three_valued: true, ..
            }
            | DependentJoinKind::Anti,
            Some(condition),
        ) => {
            let elements = split_conjunction(condition)
                .into_iter()
                .map(|equality| {
                    let Expr::BinaryExpr(BinaryExpr {
                        left: value,
                        op: Operator::Eq,
                        right: subquery_column,
                    }) = equality
                    else {
                        return internal_err!(
                            "the condition of a {} join is not `value = column`, or a conjunction of them",
                            join.kind
                        );
                    };
                    let Expr::Column(subquery_column) = subquery_column.as_ref() else {
                        return internal_err!(
                            "the subquery column of `IN` is not a column"
                        );
                    };
                    let value = value.as_ref().clone();
                    let subquery_column = join.unaliased_right_column(subquery_column)?;
                    let subquery_expr = Expr::Column(subquery_column.clone());
                    let may_be_null = key_may_be_null_in_scope(
                        value.nullable(join.left.schema())?,
                        &value,
                        true,
                        &predicates,
                    ) || key_may_be_null_in_scope(
                        subquery_expr.nullable(&right.unaliased)?,
                        &subquery_expr,
                        false,
                        &predicates,
                    );
                    Ok((value, subquery_column, may_be_null))
                })
                .collect::<Result<Vec<_>>>()?;
            elements
                .iter()
                .any(|(_, _, may_be_null)| *may_be_null)
                .then_some(elements)
        }
        _ => None,
    };

    let Some(in_elements) = in_elements else {
        let mut filter = join
            .condition
            .iter()
            .map(|condition| read_condition(right, join, condition.clone()))
            .chain(predicates.into_iter().map(read))
            .collect::<Result<Vec<_>>>()?;
        // The guard comes first: an `AND` evaluates a conjunct that fails only
        // on the rows that the conjuncts before it don't decide.
        if let Some(guard) = guard {
            filter.insert(0, guard.clone());
        }
        // The builder refuses a semi or anti join without a condition, so an
        // empty condition is `true`, as in `DecorrelatePredicateSubquery`.
        if keys.is_empty() && filter.is_empty() {
            filter.push(lit(true));
        }
        // `ExtractEquijoinPredicate` moves the equalities of the filter to the
        // keys only if the join compares keys with NULL equal to nothing.
        let null_equality = if keys.is_empty() {
            NullEquality::NullEqualsNothing
        } else {
            NullEquality::NullEqualsNull
        };
        let (left_keys, right_keys): (Vec<_>, Vec<_>) = keys.into_iter().unzip();
        let joined = LogicalPlanBuilder::from(left)
            .join_detailed(
                right.plan.clone(),
                join_type,
                (left_keys, right_keys),
                conjunction(filter),
                null_equality,
            )?
            .build()?;
        return Ok(Removal::Removed(restore_schema(joined, join, right)?));
    };

    // A null-aware mark join gives the three-valued result of the comparison,
    // and a null-aware anti join keeps the rows for which it is FALSE for
    // every row of the right input. Both read their first keys as the `IN`
    // values and compare their other keys with NULL equal to nothing, so the
    // keys of D go in the filter.
    //
    // A constant value can't be a join key, so it becomes a column of the left
    // input, as in `DecorrelatePredicateSubquery`.
    let mut constants = vec![];
    let in_elements = in_elements
        .into_iter()
        .map(|(value, subquery_column, may_be_null)| {
            if !value.column_refs().is_empty() {
                return (value, subquery_column, may_be_null);
            }
            let name = names.next("value");
            constants.push(value.alias(&name));
            let column = Expr::Column(Column::new_unqualified(name));
            (column, subquery_column, may_be_null)
        })
        .collect::<Vec<_>>();
    let left = if constants.is_empty() {
        left
    } else {
        LogicalPlanBuilder::from(left)
            .project(
                join.left
                    .schema()
                    .columns()
                    .into_iter()
                    .map(Expr::Column)
                    .chain(constants),
            )?
            .build()?
    };

    // The first `V` keys of a null-aware join are its `IN` value keys, see
    // `order_null_aware_values`.
    let (in_elements, value_keys) = if in_elements.len() > 1 {
        let keyed = in_elements
            .into_iter()
            .map(|(value, subquery_column, may_be_null)| {
                let index = join.right.schema().index_of_column(&subquery_column)?;
                let keeps_value_key = may_be_null
                    || in_element_may_hide_null(&value, &left, &join.right, index)?;
                Ok(((value, subquery_column), keeps_value_key))
            })
            .collect::<Result<Vec<_>>>()?;
        order_null_aware_values(keyed)
    } else {
        let elements = in_elements
            .into_iter()
            .map(|(value, subquery_column, _)| (value, subquery_column))
            .collect();
        (elements, 1)
    };

    // The comparisons, as the join reads them.
    let comparisons = in_elements
        .into_iter()
        .map(|(value, subquery_column)| {
            let value = match &join.guard {
                Some(join_guard) => {
                    evaluate_under_guard(value, join_guard, join.left.schema())?
                }
                None => value,
            };
            Ok((value, Expr::Column(right.column(&subquery_column)?)))
        })
        .collect::<Result<Vec<_>>>()?;

    // A guard before the comparisons consists of `IS TRUE` and `IS NOT TRUE`
    // terms, so it holds no equality.
    let filter = guard
        .cloned()
        .into_iter()
        .chain(
            comparisons
                .iter()
                .map(|(value, column)| value.clone().eq(column.clone())),
        )
        .chain(
            predicates
                .iter()
                .cloned()
                .map(read)
                .collect::<Result<Vec<_>>>()?,
        )
        .chain(keys.iter().map(|(left_key, right_key)| {
            binary_expr(
                Expr::Column(left_key.clone()),
                Operator::IsNotDistinctFrom,
                Expr::Column(right_key.clone()),
            )
        }))
        .collect::<Vec<_>>();
    let filter = conjunction(filter);

    // `ExtractEquijoinPredicate` takes the keys from the equalities of the
    // filter in order, and leaves an equality over types it can't hash in the
    // filter. If the value comparisons wouldn't be the first keys, the join
    // would read another key as an `IN` value.
    if !values_are_first_keys(
        comparisons[..value_keys]
            .iter()
            .map(|(value, column)| (value, column)),
        &filter.clone().unwrap_or_else(|| lit(true)),
        left.schema(),
        right.plan.schema(),
    )? {
        if let [(value, Expr::Column(column))] = comparisons.as_slice() {
            return in_from_mark_joins(
                left,
                right,
                join,
                value,
                column,
                &keys,
                &predicates,
                guard,
                names,
            );
        }
        let comparisons = comparisons
            .iter()
            .map(|(value, column)| value.clone().eq(column.clone()).to_string())
            .collect::<Vec<_>>()
            .join(", ");
        return Ok(Removal::Declined(format!(
            "the comparisons {comparisons} of the IN subquery don't become the first {value_keys} keys of its null-aware join"
        )));
    }

    let joined = LogicalPlanBuilder::from(left)
        .join_detailed_with_options(
            right.plan.clone(),
            join_type,
            (Vec::<Column>::new(), Vec::<Column>::new()),
            filter,
            NullEquality::NullEqualsNothing,
            true,
        )?
        .build()?;
    let LogicalPlan::Join(joined) = joined else {
        return internal_err!("the builder returned a plan that is not a join");
    };
    let joined = LogicalPlan::Join(joined.with_null_aware_value_keys(value_keys));
    Ok(Removal::Removed(restore_schema(joined, join, right)?))
}

/// Builds the three-valued result of the single `IN` comparison
/// `value = column` from three plain mark joins, as
/// `DecorrelatePredicateSubquery` does when the comparison can't be the first
/// key of a null-aware join, for example because its type can't be hashed.
///
/// The scope of an outer row is the condition of the join without the
/// comparison: the guard, the pulled-up predicates and the keys of D. The
/// three mark joins tell, for each outer row, whether the comparison is TRUE
/// for a row in scope (`matched`), whether a row in scope has a NULL `column`
/// (`has_null`), and whether any row is in scope (`non_empty`). The comparison
/// is then TRUE if `matched`, NULL if `has_null` or if `value` is NULL and
/// `non_empty`, and FALSE otherwise. For a mark kind, that result is the mark
/// column; an anti kind keeps the rows for which it is FALSE.
///
/// `column` is a column of `right`, and `value` reads the columns of `left`.
#[expect(
    clippy::too_many_arguments,
    reason = "the parts of the join that join_inputs has already built"
)]
fn in_from_mark_joins(
    left: LogicalPlan,
    right: &AliasedRight,
    join: &DependentJoin,
    value: &Expr,
    column: &Column,
    keys: &[(Column, Column)],
    predicates: &[Expr],
    guard: Option<&Expr>,
    names: &Names,
) -> Result<Removal> {
    // Each mark join reads a copy of the right input under an alias of its
    // own, so that the mark columns of the three joins have different names.
    let unaliased = right.unaliased_plan()?;
    let null_rows = LogicalPlanBuilder::from(unaliased.clone())
        .filter(Expr::Column(right.unaliased_column(column)?).is_null())?
        .build()?;
    let null_right = AliasedRight::new(null_rows, &names.next("right"))?;
    let any_right = AliasedRight::new(unaliased.clone(), &names.next("right"))?;

    let scope = |copy: &AliasedRight| -> Result<Vec<Expr>> {
        let mut scope = guard.cloned().into_iter().collect::<Vec<_>>();
        for predicate in predicates {
            scope.push(read_under_guard(copy, join, predicate.clone())?);
        }
        for (left_key, right_key) in keys {
            scope.push(binary_expr(
                Expr::Column(left_key.clone()),
                Operator::IsNotDistinctFrom,
                Expr::Column(right.same_column_in(copy, right_key)?),
            ));
        }
        Ok(scope)
    };
    let mark_join = |left: LogicalPlan, copy: &AliasedRight, filter: Vec<Expr>| {
        LogicalPlanBuilder::from(left)
            .join_detailed(
                copy.plan.clone(),
                JoinType::LeftMark,
                (Vec::<Column>::new(), Vec::<Column>::new()),
                Some(conjunction(filter).unwrap_or_else(|| lit(true))),
                NullEquality::NullEqualsNothing,
            )?
            .build()
    };
    let mut matched_filter = scope(right)?;
    matched_filter.push(value.clone().eq(Expr::Column(column.clone())));
    let joined = mark_join(left, right, matched_filter)?;
    let joined = mark_join(joined, &null_right, scope(&null_right)?)?;
    let joined = mark_join(joined, &any_right, scope(&any_right)?)?;

    let mark = |copy: &AliasedRight| {
        Expr::Column(Column::new(Some(copy.alias.as_str()), "mark"))
    };
    let unknown = mark(&null_right).or(value.clone().is_null().and(mark(&any_right)));
    let result = when(mark(right), lit(true))
        .when(unknown, lit(ScalarValue::Boolean(None)))
        .otherwise(lit(false))?;
    let left_columns = join.left.schema().columns().into_iter().map(Expr::Column);
    let plan = match &join.kind {
        DependentJoinKind::Mark { column, .. } => LogicalPlanBuilder::from(joined)
            .project(left_columns.chain([result.alias(column)]))?
            .build()?,
        DependentJoinKind::Anti => LogicalPlanBuilder::from(joined)
            .filter(result.is_false())?
            .project(left_columns)?
            .build()?,
        kind => return internal_err!("an IN comparison in a {kind} join"),
    };
    Ok(Removal::Removed(plan))
}

/// Rewrites `expr` to read the columns of the join of the left input of `join`
/// with `right`, see [`AliasedRight::read_in`], and evaluates its parts that
/// read only the left input under the guard of `join`.
fn read_under_guard(
    right: &AliasedRight,
    join: &DependentJoin,
    expr: Expr,
) -> Result<Expr> {
    let expr = right.read_in(expr)?;
    match &join.guard {
        Some(join_guard) => evaluate_under_guard(expr, join_guard, join.left.schema()),
        None => Ok(expr),
    }
}

/// Replaces each largest part of `expr` that reads columns of `left_schema`
/// and no other columns, and that isn't a column itself, with `CASE WHEN guard
/// THEN part END`, which evaluates the part only for the rows for which
/// `guard` is true.
fn evaluate_under_guard(
    expr: Expr,
    guard: &Expr,
    left_schema: &DFSchema,
) -> Result<Expr> {
    expr.transform_down(|expr| {
        let columns = expr.column_refs();
        let reads_only_left = !columns.is_empty()
            && columns.iter().all(|column| left_schema.has_column(column));
        if !reads_only_left || matches!(expr, Expr::Column(_)) {
            return Ok(Transformed::no(expr));
        }
        let guarded = Expr::Case(Case::new(
            None,
            vec![(Box::new(guard.clone()), Box::new(expr))],
            None,
        ));
        Ok(Transformed::new(guarded, true, TreeNodeRecursion::Jump))
    })
    .data()
}

/// The right input of the join that replaces a dependent join, under an alias
/// that keeps its columns apart from those of the left input when both read
/// the same table.
///
/// The alias renames the columns whose names repeat (`k`, `k:1`), so a column
/// of the aliased plan is found by its position in the plan before the alias.
struct AliasedRight {
    plan: LogicalPlan,
    alias: String,
    unaliased: DFSchemaRef,
}

impl AliasedRight {
    fn new(plan: LogicalPlan, alias: &str) -> Result<Self> {
        let unaliased = Arc::clone(plan.schema());
        let plan = LogicalPlanBuilder::from(plan).alias(alias)?.build()?;
        Ok(Self {
            plan,
            alias: alias.to_string(),
            unaliased,
        })
    }

    /// Returns the column of the aliased plan that is `column` of the plan
    /// before the alias.
    fn column(&self, column: &Column) -> Result<Column> {
        let index = self.unaliased.index_of_column(column)?;
        Ok(Column::from(self.plan.schema().qualified_field(index)))
    }

    /// Returns the column of the plan before the alias that is `column` of the
    /// aliased plan.
    fn unaliased_column(&self, column: &Column) -> Result<Column> {
        let index = self.plan.schema().index_of_column(column)?;
        Ok(Column::from(self.unaliased.qualified_field(index)))
    }

    /// Returns the column of `other`, a copy of this plan under another
    /// alias, that is `column` of this plan.
    fn same_column_in(&self, other: &AliasedRight, column: &Column) -> Result<Column> {
        let index = self.plan.schema().index_of_column(column)?;
        Ok(Column::from(other.plan.schema().qualified_field(index)))
    }

    /// Returns the plan before the alias.
    fn unaliased_plan(&self) -> Result<&LogicalPlan> {
        match &self.plan {
            LogicalPlan::SubqueryAlias(alias) => Ok(&alias.input),
            other => internal_err!("the right input is not aliased: {}", other.display()),
        }
    }

    /// Rewrites `expr`, which reads the columns of the left input as outer
    /// references and those of the plan before the alias as columns, to read
    /// both as columns of the join.
    fn read_in(&self, expr: Expr) -> Result<Expr> {
        expr.transform_up(|expr| match expr {
            Expr::Column(column) => {
                Ok(Transformed::yes(Expr::Column(self.column(&column)?)))
            }
            Expr::OuterReferenceColumn(_, column) => {
                Ok(Transformed::yes(Expr::Column(column)))
            }
            other => Ok(Transformed::no(other)),
        })
        .data()
    }
}

/// Rewrites the condition of `join` to read the columns of the join of its
/// left input with `right`, and evaluates its parts that read only the left
/// input under the guard of `join`.
fn read_condition(
    right: &AliasedRight,
    join: &DependentJoin,
    condition: Expr,
) -> Result<Expr> {
    let condition = condition
        .transform_up(|expr| match expr {
            Expr::Column(column)
                if column.relation.as_ref().map(|relation| relation.table())
                    == Some(join.right_alias.as_str()) =>
            {
                let column = right.column(&join.unaliased_right_column(&column)?)?;
                Ok(Transformed::yes(Expr::Column(column)))
            }
            other => Ok(Transformed::no(other)),
        })
        .data()?;
    match &join.guard {
        Some(join_guard) => {
            evaluate_under_guard(condition, join_guard, join.left.schema())
        }
        None => Ok(condition),
    }
}

/// Returns `joined`, the join that replaces `join`, with the schema of `join`.
///
/// For a kind that returns the columns of the right input, `joined` also
/// returns the columns that the rule added to the right input, and returns the
/// right input's columns under the alias of `right`.
fn restore_schema(
    joined: LogicalPlan,
    join: &DependentJoin,
    right: &AliasedRight,
) -> Result<LogicalPlan> {
    let left_columns = join.left.schema().columns().into_iter().map(Expr::Column);
    let right_columns = match &join.kind {
        DependentJoinKind::Semi | DependentJoinKind::Anti => return Ok(joined),
        // `LeftMark` names its column `mark` and qualifies it with the alias
        // of the right input.
        DependentJoinKind::Mark { column, .. } => {
            vec![
                Expr::Column(Column::new(Some(right.alias.as_str()), "mark"))
                    .alias(column),
            ]
        }
        DependentJoinKind::Inner
        | DependentJoinKind::Left
        | DependentJoinKind::Single => {
            join.right
                .schema()
                .iter()
                .map(|(qualifier, field)| {
                    let column = right.column(&Column::from((qualifier, field)))?;
                    Ok(Expr::Column(column)
                        .alias_qualified(qualifier.cloned(), field.name()))
                })
                .collect::<Result<Vec<_>>>()?
        }
    };
    LogicalPlanBuilder::from(joined)
        .project(left_columns.chain(right_columns))?
        .build()
}

/// Returns true if `join` reads only whether its right input returns a row
/// for each binding: if it is a semi, anti or mark join without a condition,
/// as for `EXISTS`.
fn reads_only_existence(join: &DependentJoin) -> bool {
    join.condition.is_none()
        && matches!(
            join.kind,
            DependentJoinKind::Semi
                | DependentJoinKind::Anti
                | DependentJoinKind::Mark { .. }
        )
}

/// Returns true if `plan` returns a row whatever its input returns: if it
/// ends in an aggregate without `GROUP BY`, which returns one row even for no
/// input rows, through operators whose output has rows exactly when their
/// input has rows.
fn always_returns_a_row(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Aggregate(aggregate) => aggregate.group_expr.is_empty(),
        LogicalPlan::Sort(Sort { fetch: Some(0), .. }) => false,
        LogicalPlan::Projection(_)
        | LogicalPlan::SubqueryAlias(_)
        | LogicalPlan::Sort(_)
        | LogicalPlan::Window(_)
        | LogicalPlan::Repartition(_)
        | LogicalPlan::Distinct(Distinct::All(_)) => {
            plan.inputs().into_iter().all(always_returns_a_row)
        }
        _ => false,
    }
}

/// Returns the plan that replaces `join`, which [`reads_only_existence`],
/// when its right input [`always_returns_a_row`]: the left input for a semi
/// join, no rows for an anti join, and the left input with a TRUE column for
/// a mark join.
fn without_join_for_existing_row(join: &DependentJoin) -> Result<LogicalPlan> {
    let left = Arc::unwrap_or_clone(Arc::clone(&join.left));
    match &join.kind {
        DependentJoinKind::Semi => Ok(left),
        DependentJoinKind::Anti => Ok(LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::clone(join.left.schema()),
        })),
        DependentJoinKind::Mark { column, .. } => {
            let left_columns = join.left.schema().columns().into_iter().map(Expr::Column);
            LogicalPlanBuilder::from(left)
                .project(left_columns.chain([lit(true).alias(column)]))?
                .build()
        }
        kind => internal_err!("a {kind} join reads more than whether a row exists"),
    }
}

/// Returns the right input of `join` without the limits that can't change
/// whether it returns a row, or `None` if it has no such limit or if `join`
/// doesn't [read only that](reads_only_existence).
///
/// A limit that skips no rows and fetches at least one returns a row exactly
/// when its input does, so the rule removes it, as `PullUpCorrelatedExpr` does
/// for `EXISTS`; a limit of no rows becomes an empty relation. That holds
/// below operators whose output has rows depending only on whether their
/// input has rows, and not, for example, below a filter, which a limit hands
/// different rows.
fn without_existence_limits(join: &DependentJoin) -> Result<Option<LogicalPlan>> {
    if !reads_only_existence(join) {
        return Ok(None);
    }
    let right = remove_existence_limits(Arc::unwrap_or_clone(Arc::clone(&join.right)))?;
    Ok(right.transformed.then_some(right.data))
}

/// Removes the limits of `plan` that [`without_existence_limits`] describes.
fn remove_existence_limits(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    match plan {
        LogicalPlan::Limit(limit) => {
            match (limit.get_skip_type()?, limit.get_fetch_type()?) {
                (SkipType::Literal(0), FetchType::Literal(Some(0))) => Ok(
                    Transformed::yes(LogicalPlan::EmptyRelation(EmptyRelation {
                        produce_one_row: false,
                        schema: Arc::clone(limit.input.schema()),
                    })),
                ),
                (SkipType::Literal(0), FetchType::Literal(_)) => {
                    let input = Arc::unwrap_or_clone(limit.input);
                    Ok(Transformed::yes(remove_existence_limits(input)?.data))
                }
                _ => Ok(Transformed::no(LogicalPlan::Limit(limit))),
            }
        }
        LogicalPlan::Projection(_)
        | LogicalPlan::SubqueryAlias(_)
        | LogicalPlan::Sort(_)
        | LogicalPlan::Window(_)
        | LogicalPlan::Repartition(_)
        | LogicalPlan::Distinct(Distinct::All(_))
        | LogicalPlan::Aggregate(_) => plan.map_children(remove_existence_limits),
        other => Ok(Transformed::no(other)),
    }
}

/// Returns the right input of `join` without the `DISTINCT`s that can't change
/// which rows match, or `None` if it has no such `DISTINCT` or if `join`
/// returns the rows of its right input.
///
/// A semi, anti or mark join asks only whether a matching row exists, so it
/// gives the same result for a row that its right input returns once as for
/// one it returns several times. A `DISTINCT`, which is an aggregate without
/// aggregate functions by the time the rule runs, then becomes a projection of
/// its keys. That holds below filters, projections and aliases, which handle
/// each row on their own, and not, for example, below an aggregate function,
/// which counts the repeated rows.
fn without_distinct(join: &DependentJoin) -> Result<Option<LogicalPlan>> {
    match join.kind {
        DependentJoinKind::Semi
        | DependentJoinKind::Anti
        | DependentJoinKind::Mark { .. } => {}
        DependentJoinKind::Inner
        | DependentJoinKind::Left
        | DependentJoinKind::Single => return Ok(None),
    }
    let right = remove_distinct(Arc::unwrap_or_clone(Arc::clone(&join.right)))?;
    Ok(right.transformed.then_some(right.data))
}

/// Removes the `DISTINCT`s of `plan` that [`without_distinct`] describes.
fn remove_distinct(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    match plan {
        LogicalPlan::Aggregate(aggregate)
            if aggregate.aggr_expr.is_empty()
                && !aggregate.group_expr.is_empty()
                && !aggregate
                    .group_expr
                    .iter()
                    .any(|expr| matches!(expr, Expr::GroupingSet(_))) =>
        {
            let keys = aggregate
                .group_expr
                .iter()
                .zip(aggregate.schema.iter())
                .map(|(expr, (qualifier, field))| {
                    expr.clone()
                        .alias_qualified(qualifier.cloned(), field.name())
                })
                .collect::<Vec<_>>();
            let input = remove_distinct(Arc::unwrap_or_clone(aggregate.input))?.data;
            let projection = LogicalPlanBuilder::from(input).project(keys)?.build()?;
            Ok(Transformed::yes(projection))
        }
        LogicalPlan::Projection(_)
        | LogicalPlan::Filter(_)
        | LogicalPlan::SubqueryAlias(_) => plan.map_children(remove_distinct),
        other => Ok(Transformed::no(other)),
    }
}

/// Returns true if `plan` returns at most one row for each binding: if
/// [`LogicalPlan::max_rows`] is at most 1, or if `plan` ends in an aggregate
/// or in a limit of at most one row, through operators that return at most as
/// many rows as their input.
///
/// `max_rows` covers a filter that fixes every column of a unique key, as in
/// `WHERE t2.id = t1.id` with `t2.id` a primary key: it counts an outer
/// reference as a fixed value. That is the check with which the analyzer
/// accepts a scalar subquery that isn't aggregated.
///
/// The aggregate has no `GROUP BY`, or groups only by columns that filters
/// directly below it fix for each binding, as in
/// `WHERE t2.a = t1.a GROUP BY t2.a`: for one binding, all its input rows then
/// have the same group key.
fn returns_one_row_per_binding(plan: &LogicalPlan) -> bool {
    if plan.max_rows().is_some_and(|max_rows| max_rows <= 1) {
        return true;
    }
    match plan {
        LogicalPlan::Projection(Projection { input, .. })
        | LogicalPlan::Filter(Filter { input, .. })
        | LogicalPlan::SubqueryAlias(SubqueryAlias { input, .. }) => {
            returns_one_row_per_binding(input)
        }
        LogicalPlan::Aggregate(aggregate) => {
            let fixed = columns_fixed_by_outer_references(&aggregate.input);
            aggregate.group_expr.iter().all(|expr| match expr {
                Expr::Column(column) => fixed.contains(column),
                _ => false,
            })
        }
        LogicalPlan::Limit(limit) => {
            matches!(limit.get_fetch_type(), Ok(FetchType::Literal(Some(0 | 1))))
        }
        LogicalPlan::Sort(sort) => matches!(sort.fetch, Some(0 | 1)),
        _ => false,
    }
}

/// Returns the columns that the filters at the top of `plan` fix for each
/// binding: a column whose equality with an expression that reads no column
/// of the subquery keeps the rows of one binding in one group, see
/// [`is_partitionable_equality`].
fn columns_fixed_by_outer_references(plan: &LogicalPlan) -> HashSet<Column> {
    let mut fixed = HashSet::new();
    let mut plan = plan;
    while let LogicalPlan::Filter(filter) = plan {
        for conjunct in split_conjunction(&filter.predicate) {
            if is_partitionable_equality(conjunct, filter.input.schema()) {
                fixed.extend(conjunct.column_refs().into_iter().cloned());
            }
        }
        plan = &filter.input;
    }
    fixed
}

/// How the rule reads the left input of a dependent join twice: once to build
/// $D$, and once for the join that replaces the dependent join.
enum SharedLeft {
    /// The left input is evaluated twice. It's cheap to evaluate again and
    /// returns the same rows each time.
    EvaluatedTwice(LogicalPlan),
    /// The left input is materialized, so that it is evaluated once.
    Materialized(MaterializedCteBuilder),
}

impl SharedLeft {
    /// Evaluates `left` twice if it consists only of scans, filters,
    /// projections and aliases whose expressions are deterministic, and
    /// materializes it otherwise.
    fn new(left: LogicalPlan, names: &Names) -> Result<Self> {
        if can_evaluate_twice(&left)? {
            Ok(Self::EvaluatedTwice(left))
        } else {
            Ok(Self::Materialized(MaterializedCteBuilder::new(
                names.next("left"),
                left,
            )))
        }
    }

    /// A plan that returns the rows of the left input.
    fn read(&self) -> LogicalPlan {
        match self {
            Self::EvaluatedTwice(left) => left.clone(),
            Self::Materialized(cte) => cte.scan().into(),
        }
    }

    /// Wraps `plan`, which reads the left input through [`Self::read`], so
    /// that the left input is evaluated for it.
    fn wrap(self, plan: LogicalPlan) -> Result<LogicalPlan> {
        match self {
            Self::EvaluatedTwice(_) => Ok(plan),
            Self::Materialized(cte) => Ok(cte.build(plan)?.into()),
        }
    }
}

/// Returns true if `plan` is cheap to evaluate a second time and returns the
/// same rows each time.
///
/// We assume that a table scan without a `fetch` returns the same rows each
/// time. A scan with a `fetch` returns any rows up to the limit, and a
/// subquery expression can be expensive or volatile itself, so neither
/// qualifies.
fn can_evaluate_twice(plan: &LogicalPlan) -> Result<bool> {
    let disqualified = plan.exists(|node| {
        let shape_qualifies = match node {
            LogicalPlan::TableScan(scan) => scan.fetch.is_none(),
            LogicalPlan::Filter(_)
            | LogicalPlan::Projection(_)
            | LogicalPlan::SubqueryAlias(_) => true,
            _ => false,
        };
        if !shape_qualifies {
            return Ok(true);
        }
        let mut has_subquery = false;
        node.apply_subqueries(|_| {
            has_subquery = true;
            Ok(TreeNodeRecursion::Stop)
        })?;
        let has_volatile_expression = node.expressions().iter().any(Expr::is_volatile);
        Ok(has_subquery || has_volatile_expression)
    })?;
    Ok(!disqualified)
}

/// Returns a column of the left input of `join` that a subquery inside its
/// right input reads, at any depth.
///
/// A column that both the left input and the right input provide counts as a
/// column of the left input, so the rule declines a dependent join that it
/// could remove.
fn find_left_column_read_by_subquery(join: &DependentJoin) -> Result<Option<Column>> {
    let left_schema = join.left.schema();
    let mut found = None;
    join.right.apply(|node| {
        node.apply_subqueries(|subquery| {
            subquery.apply_with_subqueries(|node| {
                node.apply_expressions(|expr| {
                    expr.apply(|expr| {
                        if let Expr::OuterReferenceColumn(_, column) = expr
                            && left_schema.has_column(column)
                        {
                            found = Some(column.clone());
                            return Ok(TreeNodeRecursion::Stop);
                        }
                        Ok(TreeNodeRecursion::Continue)
                    })
                })
            })
        })
    })?;
    Ok(found)
}

/// Returns the first subquery expression in `plan` whose subquery reads
/// columns of an enclosing query.
fn find_correlated_subquery(plan: &LogicalPlan) -> Result<Option<String>> {
    let mut found = None;
    plan.apply(|node| {
        node.apply_subqueries(|subquery| match subquery {
            LogicalPlan::Subquery(subquery) if !subquery.outer_ref_columns.is_empty() => {
                found = Some(subquery.subquery.display().to_string());
                Ok(TreeNodeRecursion::Stop)
            }
            _ => Ok(TreeNodeRecursion::Continue),
        })
    })?;
    Ok(found)
}
