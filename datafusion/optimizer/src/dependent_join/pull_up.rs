// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Pulls the predicates that read bindings out of the right input of a
//! dependent join, so that they can become part of the join condition
//! (Neumann 2025, §3.2, Fig. 3).

use std::sync::Arc;

use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, DFSchema, JoinType, NullEquality, Result};
use datafusion_expr::logical_plan::{AsOfJoin, Join};
use datafusion_expr::utils::{conjunction, split_conjunction_owned};
use datafusion_expr::{
    Expr, Filter, LogicalPlan, MaterializedCte, MaterializedCtePlan, Operator,
    Projection, SubqueryAlias, Unnest, binary_expr,
};

use super::node::DependentJoin;
use super::{filter_passes_into, key_columns};

/// The right input of a dependent join without the predicates that read
/// bindings.
pub(super) struct PulledUp {
    /// The right input without the predicates. Its output has every column
    /// that the predicates read.
    pub(super) plan: LogicalPlan,
    /// The predicates, which read columns of `plan` and outer references to
    /// bindings.
    pub(super) predicates: Vec<Expr>,
}

/// Removes the conjuncts that read a binding from the filters of `plan` and
/// from the conditions of its inner joins.
///
/// Each removed conjunct reaches the top of `plan` only through the inputs
/// that a filter can move out of ([`filter_passes_into`]), and through the
/// condition of an inner join, so it gives the same rows at the top. So a join
/// with the removed conjuncts as condition matches the same rows as the
/// dependent join.
///
/// Returns `None` if a binding is read anywhere else: by any other expression
/// of these operators, or by or below any other input. Bindings read in
/// subqueries of `plan` are not considered: the caller declines a dependent
/// join whose right input has such a subquery.
pub(super) fn pull_up(
    plan: LogicalPlan,
    bindings: &[Column],
) -> Result<Option<PulledUp>> {
    if !reads_binding(&plan, bindings)? {
        return Ok(Some(PulledUp {
            plan,
            predicates: vec![],
        }));
    }

    let inputs = plan.inputs().into_iter().zip(filter_passes_into(&plan));
    for (input, passes) in inputs {
        if !passes && reads_binding(input, bindings)? {
            return Ok(None);
        }
    }

    match plan {
        LogicalPlan::Filter(filter) => pull_up_from_filter(filter, bindings),
        LogicalPlan::Projection(projection) => {
            pull_up_through_projection(projection, bindings)
        }
        LogicalPlan::SubqueryAlias(alias) => {
            pull_up_through_subquery_alias(alias, bindings)
        }
        LogicalPlan::Unnest(unnest) => pull_up_through_unnest(unnest, bindings),
        LogicalPlan::Window(_) | LogicalPlan::Aggregate(_) => {
            pull_up_through_partitions(&plan, bindings)
        }
        LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(cte)) => {
            pull_up_from_materialized_cte(cte, bindings)
        }
        LogicalPlan::AsOfJoin(join) => pull_up_through_asof_join(join, bindings),
        LogicalPlan::Join(join) if !join.null_aware => {
            pull_up_through_join(join, bindings)
        }
        LogicalPlan::Extension(_) => match DependentJoin::from_plan(&plan) {
            Some(join) => pull_up_through_dependent_join(join, bindings),
            None => Ok(None),
        },
        _ => Ok(None),
    }
}

fn pull_up_from_filter(filter: Filter, bindings: &[Column]) -> Result<Option<PulledUp>> {
    let Filter {
        predicate, input, ..
    } = filter;
    let Some(PulledUp {
        plan: input,
        mut predicates,
    }) = pull_up(Arc::unwrap_or_clone(input), bindings)?
    else {
        return Ok(None);
    };

    let mut kept = vec![];
    for conjunct in split_conjunction_owned(predicate) {
        if contains_binding(&conjunct, bindings)? {
            predicates.push(conjunct);
        } else {
            kept.push(conjunct);
        }
    }
    let plan = match conjunction(kept) {
        Some(predicate) => {
            LogicalPlan::Filter(Filter::try_new(predicate, Arc::new(input))?)
        }
        None => input,
    };
    Ok(Some(PulledUp { plan, predicates }))
}

/// Pulls the predicates up through a projection that reads no binding itself,
/// and adds the columns the predicates read to the projection's output.
fn pull_up_through_projection(
    projection: Projection,
    bindings: &[Column],
) -> Result<Option<PulledUp>> {
    for expr in &projection.expr {
        if contains_binding(expr, bindings)? {
            return Ok(None);
        }
    }
    let Projection {
        mut expr,
        input,
        schema,
        ..
    } = projection;
    let Some(PulledUp {
        plan: input,
        predicates,
    }) = pull_up(Arc::unwrap_or_clone(input), bindings)?
    else {
        return Ok(None);
    };

    let read = predicates
        .iter()
        .flat_map(|predicate| predicate.column_refs())
        .cloned();
    if add_read_columns(&mut expr, &schema, read).is_none() {
        return Ok(None);
    }
    let plan = LogicalPlan::Projection(Projection::try_new(expr, Arc::new(input))?);
    Ok(Some(PulledUp { plan, predicates }))
}

/// Adds each column in `read` to `expr`, the expressions of a projection whose
/// output is `schema`, unless the projection already returns the column
/// unchanged. Returns how many columns it added.
///
/// Returns `None` if a column to add has the name of an output column, which
/// can be another expression under the same unqualified name: the columns of
/// the new output couldn't be told apart by name.
fn add_read_columns(
    expr: &mut Vec<Expr>,
    schema: &DFSchema,
    read: impl IntoIterator<Item = Column>,
) -> Option<usize> {
    let mut added_count = 0;
    for column in read {
        let returned = expr
            .iter()
            .any(|expr| matches!(expr, Expr::Column(output) if *output == column));
        if returned {
            continue;
        }
        if schema.has_column_with_unqualified_name(&column.name) {
            return None;
        }
        expr.push(Expr::Column(column));
        added_count += 1;
    }
    Some(added_count)
}

/// Pulls the predicates up through an alias, and makes them read the columns
/// of the alias. The alias renames a column whose name an earlier column
/// already has, so the predicates find their columns by position.
fn pull_up_through_subquery_alias(
    alias: SubqueryAlias,
    bindings: &[Column],
) -> Result<Option<PulledUp>> {
    let SubqueryAlias { input, alias, .. } = alias;
    let Some(PulledUp {
        plan: input,
        predicates,
    }) = pull_up(Arc::unwrap_or_clone(input), bindings)?
    else {
        return Ok(None);
    };

    let input_schema = Arc::clone(input.schema());
    let aliased = SubqueryAlias::try_new(Arc::new(input), alias)?;
    let predicates = predicates
        .into_iter()
        .map(|predicate| {
            predicate
                .transform(|expr| match expr {
                    Expr::Column(column) => {
                        let position = input_schema.index_of_column(&column)?;
                        let aliased_column =
                            Column::from(aliased.schema.qualified_field(position));
                        Ok(Transformed::yes(Expr::Column(aliased_column)))
                    }
                    other => Ok(Transformed::no(other)),
                })
                .map(|transformed| transformed.data)
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Some(PulledUp {
        plan: LogicalPlan::SubqueryAlias(aliased),
        predicates,
    }))
}

/// Pulls the predicates up through an unnest, which turns each input row into
/// rows of its own, unless a predicate reads a column that the unnest
/// replaces with its elements: such a predicate means something else above
/// the unnest. The unnest passes every other column of its input through
/// under the same name.
fn pull_up_through_unnest(
    unnest: Unnest,
    bindings: &[Column],
) -> Result<Option<PulledUp>> {
    let Unnest {
        input,
        exec_columns,
        options,
        ..
    } = unnest;
    let Some(PulledUp {
        plan: input,
        predicates,
    }) = pull_up(Arc::unwrap_or_clone(input), bindings)?
    else {
        return Ok(None);
    };
    let reads_unnested_column = predicates
        .iter()
        .flat_map(|predicate| predicate.column_refs())
        .any(|column| exec_columns.contains(column));
    if reads_unnested_column {
        return Ok(None);
    }
    let unnest = Unnest::try_new(Arc::new(input), exec_columns, options)?;
    Ok(Some(PulledUp {
        plan: LogicalPlan::Unnest(unnest),
        predicates,
    }))
}

/// Pulls the predicates up through a window or an aggregate that reads no
/// binding itself, if each predicate reads only its [`key_columns`]. Such a
/// predicate keeps or drops whole partitions or groups, and the window or
/// aggregate returns those columns unchanged. A volatile predicate stops the
/// pull-up: above the aggregate it would be evaluated once for each group
/// instead of once for each row.
///
/// Without key columns, the pull-up stops as well. An aggregate without
/// `GROUP BY` or with an empty grouping set returns a row also when a
/// predicate that reads only bindings drops every row of its input.
fn pull_up_through_partitions(
    plan: &LogicalPlan,
    bindings: &[Column],
) -> Result<Option<PulledUp>> {
    if node_reads_binding(plan, bindings)? {
        return Ok(None);
    }
    let keys = key_columns(plan);
    if keys.is_empty() {
        return Ok(None);
    }
    let expressions = plan.expressions();
    let input = LogicalPlan::clone(plan.inputs()[0]);
    let Some(PulledUp {
        plan: input,
        predicates,
    }) = pull_up(input, bindings)?
    else {
        return Ok(None);
    };
    for predicate in &predicates {
        let reads_only_keys = predicate
            .column_refs()
            .into_iter()
            .all(|column| keys.contains(column));
        if !reads_only_keys || predicate.is_volatile() {
            return Ok(None);
        }
    }
    let plan = plan.with_new_exprs(expressions, vec![input])?;
    Ok(Some(PulledUp { plan, predicates }))
}

/// Pulls the predicates up out of the continuation of a materialized CTE, whose
/// output is the output of the CTE.
fn pull_up_from_materialized_cte(
    cte: MaterializedCte,
    bindings: &[Column],
) -> Result<Option<PulledUp>> {
    let continuation = LogicalPlan::clone(cte.continuation());
    let Some(PulledUp {
        plan: continuation,
        predicates,
    }) = pull_up(continuation, bindings)?
    else {
        return Ok(None);
    };
    let cte = cte
        .map_continuation(|_| Ok(Transformed::yes(continuation)))?
        .data;
    Ok(Some(PulledUp {
        plan: cte.into(),
        predicates,
    }))
}

/// Pulls the predicates up out of the inputs of a join.
///
/// Removes the conjuncts that read a binding from the condition of an inner
/// join. An equality of the join's keys becomes `=`, or `IS NOT DISTINCT FROM`
/// if the join matches NULL with NULL. In the condition of another join, a
/// conjunct decides which rows match and which are filled with NULL, so a
/// binding read there stops the pull-up.
fn pull_up_through_join(join: Join, bindings: &[Column]) -> Result<Option<PulledUp>> {
    if join.join_type != JoinType::Inner {
        let condition = join
            .on
            .iter()
            .flat_map(|(left_key, right_key)| [left_key, right_key])
            .chain(&join.filter);
        for expr in condition {
            if contains_binding(expr, bindings)? {
                return Ok(None);
            }
        }
    }
    let Join {
        left,
        right,
        on,
        filter,
        join_type,
        join_constraint,
        null_equality,
        schema: _,
        null_aware: _,
        null_aware_value_keys: _,
    } = join;
    let Some(PulledUp {
        plan: left,
        mut predicates,
    }) = pull_up(Arc::unwrap_or_clone(left), bindings)?
    else {
        return Ok(None);
    };
    let Some(PulledUp {
        plan: right,
        predicates: right_predicates,
    }) = pull_up(Arc::unwrap_or_clone(right), bindings)?
    else {
        return Ok(None);
    };
    predicates.extend(right_predicates);

    let mut kept_on = vec![];
    for (left_key, right_key) in on {
        if contains_binding(&left_key, bindings)?
            || contains_binding(&right_key, bindings)?
        {
            let operator = match null_equality {
                NullEquality::NullEqualsNothing => Operator::Eq,
                NullEquality::NullEqualsNull => Operator::IsNotDistinctFrom,
            };
            predicates.push(binary_expr(left_key, operator, right_key));
        } else {
            kept_on.push((left_key, right_key));
        }
    }
    let mut kept_filter = vec![];
    for conjunct in filter.map(split_conjunction_owned).unwrap_or_default() {
        if contains_binding(&conjunct, bindings)? {
            predicates.push(conjunct);
        } else {
            kept_filter.push(conjunct);
        }
    }
    let plan = LogicalPlan::Join(Join::try_new(
        Arc::new(left),
        Arc::new(right),
        kept_on,
        conjunction(kept_filter),
        join_type,
        join_constraint,
        null_equality,
        false,
    )?);
    Ok(Some(PulledUp { plan, predicates }))
}

/// Pulls the predicates up out of the left input of a nested dependent join,
/// which the rule removes later, in its walk from the top down. A binding read
/// by its condition or its guard stops the pull-up.
fn pull_up_through_dependent_join(
    join: &DependentJoin,
    bindings: &[Column],
) -> Result<Option<PulledUp>> {
    for expr in join.condition.iter().chain(&join.guard) {
        if contains_binding(expr, bindings)? {
            return Ok(None);
        }
    }
    let Some(PulledUp {
        plan: left,
        predicates,
    }) = pull_up(LogicalPlan::clone(&join.left), bindings)?
    else {
        return Ok(None);
    };
    let join = DependentJoin::try_new(
        Arc::new(left),
        Arc::clone(&join.right),
        join.right_alias.clone(),
        join.kind.clone(),
        join.bindings.clone(),
        join.condition.clone(),
        join.guard.clone(),
    )?;
    Ok(Some(PulledUp {
        plan: join.into_plan(),
        predicates,
    }))
}

/// Pulls the predicates up out of the left input of an ASOF join. A binding
/// read by the condition stops the pull-up.
fn pull_up_through_asof_join(
    join: AsOfJoin,
    bindings: &[Column],
) -> Result<Option<PulledUp>> {
    let condition = join
        .on
        .iter()
        .flat_map(|(left_key, right_key)| [left_key, right_key])
        .chain([&join.match_condition.left, &join.match_condition.right]);
    for expr in condition {
        if contains_binding(expr, bindings)? {
            return Ok(None);
        }
    }
    let AsOfJoin {
        left,
        right,
        on,
        match_condition,
        join_constraint,
        schema: _,
    } = join;
    let Some(PulledUp {
        plan: left,
        predicates,
    }) = pull_up(Arc::unwrap_or_clone(left), bindings)?
    else {
        return Ok(None);
    };
    let plan = LogicalPlan::AsOfJoin(AsOfJoin::try_new(
        Arc::new(left),
        right,
        on,
        *match_condition,
        join_constraint,
    )?);
    Ok(Some(PulledUp { plan, predicates }))
}

/// Returns true if an expression of `plan` or of one of its inputs reads a
/// binding. Expressions in subqueries are not considered.
fn reads_binding(plan: &LogicalPlan, bindings: &[Column]) -> Result<bool> {
    plan.exists(|node| node_reads_binding(node, bindings))
}

fn node_reads_binding(node: &LogicalPlan, bindings: &[Column]) -> Result<bool> {
    let mut reads = false;
    node.apply_expressions(|expr| {
        reads = contains_binding(expr, bindings)?;
        Ok(if reads {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    })?;
    Ok(reads)
}

fn contains_binding(expr: &Expr, bindings: &[Column]) -> Result<bool> {
    expr.exists(|expr| {
        Ok(matches!(
            expr,
            Expr::OuterReferenceColumn(_, column) if bindings.contains(column)
        ))
    })
}
