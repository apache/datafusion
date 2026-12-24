// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Replaces subqueries with dependent joins.

use std::sync::Arc;

use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, Result, internal_err};
use datafusion_expr::expr::{Case, Exists};
use datafusion_expr::logical_plan::{Projection, Subquery};
use datafusion_expr::utils::{conjunction, split_conjunction, split_conjunction_owned};
use datafusion_expr::{Expr, Filter, LogicalPlan, LogicalPlanBuilder};

use super::Names;
use super::node::{DependentJoin, DependentJoinKind};

/// Replaces the supported subqueries of a `Filter` or a `Projection` with
/// dependent joins below it.
pub(super) fn create_dependent_joins(
    plan: LogicalPlan,
    names: &Names,
) -> Result<Transformed<LogicalPlan>> {
    match plan {
        LogicalPlan::Filter(filter) => create_for_filter(filter, names),
        LogicalPlan::Projection(projection) => create_for_projection(projection, names),
        other => Ok(Transformed::no(other)),
    }
}

/// Replaces each `EXISTS` and `NOT EXISTS` conjunct of a filter with a dependent
/// join of kind semi or anti, and each correlated scalar subquery with a
/// dependent join of kind single.
///
/// The conjuncts without a subquery go below the dependent joins, so that they
/// filter the left input. Each semi, anti or single join keeps or drops a row
/// of its left input on its own, so the order gives the same rows. A
/// comma-separated `FROM` is a cross join below the filter until
/// `push_down_filter` turns it into joins, and the left input must contain the
/// join conditions for that. The conjuncts that read the result of a scalar
/// subquery stay in a filter above the dependent joins.
fn create_for_filter(filter: Filter, names: &Names) -> Result<Transformed<LogicalPlan>> {
    let has_supported_subquery =
        split_conjunction(&filter.predicate)
            .into_iter()
            .any(|expr| {
                matches!(expr, Expr::Exists(_)) || has_correlated_scalar_subquery(expr)
            });
    if !has_supported_subquery {
        return Ok(Transformed::no(LogicalPlan::Filter(filter)));
    }

    let Filter {
        predicate, input, ..
    } = filter;
    let input_schema = Arc::clone(input.schema());
    let mut exists = vec![];
    let mut below = vec![];
    let mut above = vec![];
    let mut scalars = vec![];
    for conjunct in split_conjunction_owned(predicate) {
        if matches!(conjunct, Expr::Exists(_)) {
            exists.push(conjunct);
            continue;
        }
        let (conjunct, found) = extract_scalar_subqueries(conjunct, names)?;
        if found.is_empty() {
            below.push(conjunct);
        } else {
            above.push(conjunct);
            scalars.extend(found);
        }
    }

    let mut input = match conjunction(below) {
        Some(predicate) => LogicalPlan::Filter(Filter::try_new(predicate, input)?),
        None => Arc::unwrap_or_clone(input),
    };
    for expr in exists {
        let Expr::Exists(Exists { subquery, negated }) = expr else {
            return internal_err!("expected an EXISTS conjunct, got {expr}");
        };
        let kind = if negated {
            DependentJoinKind::Anti
        } else {
            DependentJoinKind::Semi
        };
        let bindings = bindings_of(&subquery)?;
        input = DependentJoin::try_new(
            Arc::new(input),
            subquery.subquery,
            kind,
            bindings,
            None,
            None,
        )?
        .into_plan();
    }
    if scalars.is_empty() {
        return Ok(Transformed::yes(input));
    }

    // The single joins add a column for each scalar subquery, which the
    // filter's output must not have.
    let input = add_single_joins(input, scalars)?;
    let filtered = match conjunction(above) {
        Some(predicate) => {
            LogicalPlan::Filter(Filter::try_new(predicate, Arc::new(input))?)
        }
        None => input,
    };
    let plan = LogicalPlanBuilder::from(filtered)
        .project(input_schema.columns().into_iter().map(Expr::Column))?
        .build()?;
    Ok(Transformed::yes(plan))
}

/// Replaces each correlated scalar subquery of a projection with a dependent
/// join of kind single below it.
fn create_for_projection(
    projection: Projection,
    names: &Names,
) -> Result<Transformed<LogicalPlan>> {
    if !projection.expr.iter().any(has_correlated_scalar_subquery) {
        return Ok(Transformed::no(LogicalPlan::Projection(projection)));
    }

    let Projection {
        expr,
        input,
        schema,
        ..
    } = projection;
    let mut scalars = vec![];
    let mut new_expr = Vec::with_capacity(expr.len());
    for (expr, (qualifier, field)) in expr.into_iter().zip(schema.iter()) {
        let (expr, found) = extract_scalar_subqueries(expr, names)?;
        if found.is_empty() {
            new_expr.push(expr);
        } else {
            // Keep the output column's name, which operators above read.
            new_expr.push(
                expr.unalias()
                    .alias_qualified(qualifier.cloned(), field.name()),
            );
            scalars.extend(found);
        }
    }
    let input = add_single_joins(Arc::unwrap_or_clone(input), scalars)?;
    let projection = Projection::try_new(new_expr, Arc::new(input))?;
    Ok(Transformed::yes(LogicalPlan::Projection(projection)))
}

/// Returns true if `expr` has a correlated scalar subquery that the rule
/// replaces.
///
/// A `CASE` evaluates its operand and its first condition for every row, and
/// its other parts only for some rows. A dependent join below the operator
/// would evaluate a subquery in those other parts for every row, and could
/// raise an error that the query doesn't raise, so those subqueries stay in
/// the plan.
fn has_correlated_scalar_subquery(expr: &Expr) -> bool {
    match expr {
        Expr::Case(Case {
            expr: operand,
            when_then_expr,
            ..
        }) => {
            operand
                .as_deref()
                .is_some_and(has_correlated_scalar_subquery)
                || when_then_expr
                    .first()
                    .is_some_and(|(when, _)| has_correlated_scalar_subquery(when))
        }
        Expr::ScalarSubquery(subquery) => !subquery.outer_ref_columns.is_empty(),
        _ => {
            let mut found = false;
            let _ = expr.apply_children(|child| {
                found = has_correlated_scalar_subquery(child);
                Ok(if found {
                    TreeNodeRecursion::Stop
                } else {
                    TreeNodeRecursion::Continue
                })
            });
            found
        }
    }
}

/// Replaces each correlated scalar subquery in `expr` that
/// [`has_correlated_scalar_subquery`] counts with a column with a fresh name,
/// and returns the subqueries with the names of their columns.
fn extract_scalar_subqueries(
    expr: Expr,
    names: &Names,
) -> Result<(Expr, Vec<(Subquery, String)>)> {
    let mut found = vec![];
    let expr = extract_scalar_subqueries_into(expr, names, &mut found)?;
    Ok((expr, found))
}

fn extract_scalar_subqueries_into(
    expr: Expr,
    names: &Names,
    found: &mut Vec<(Subquery, String)>,
) -> Result<Expr> {
    if let Expr::Case(Case {
        expr: operand,
        when_then_expr,
        else_expr,
    }) = expr
    {
        let operand = operand
            .map(|operand| extract_scalar_subqueries_into(*operand, names, found))
            .transpose()?
            .map(Box::new);
        let mut when_then = when_then_expr.into_iter();
        let first = match when_then.next() {
            Some((when, then)) => Some((
                Box::new(extract_scalar_subqueries_into(*when, names, found)?),
                then,
            )),
            None => None,
        };
        return Ok(Expr::Case(Case {
            expr: operand,
            when_then_expr: first.into_iter().chain(when_then).collect(),
            else_expr,
        }));
    }
    let expr = expr
        .map_children(|child| {
            extract_scalar_subqueries_into(child, names, found).map(Transformed::yes)
        })?
        .data;
    match expr {
        Expr::ScalarSubquery(subquery) if !subquery.outer_ref_columns.is_empty() => {
            let name = names.next("scalar");
            found.push((subquery, name.clone()));
            Ok(Expr::Column(Column::new_unqualified(name)))
        }
        other => Ok(other),
    }
}

/// Adds a dependent join of kind single above `input` for each scalar
/// subquery. The right input of each returns the subquery's value in a column
/// with the given name.
fn add_single_joins(
    mut input: LogicalPlan,
    scalars: Vec<(Subquery, String)>,
) -> Result<LogicalPlan> {
    for (subquery, name) in scalars {
        let bindings = bindings_of(&subquery)?;
        let value =
            Expr::Column(Column::from(subquery.subquery.schema().qualified_field(0)));
        let right = LogicalPlanBuilder::from(Arc::unwrap_or_clone(subquery.subquery))
            .project([value.alias(name)])?
            .build()?;
        input = DependentJoin::try_new(
            Arc::new(input),
            Arc::new(right),
            DependentJoinKind::Single,
            bindings,
            None,
            None,
        )?
        .into_plan();
    }
    Ok(input)
}

/// Returns the columns of the enclosing query that `subquery` reads in its own
/// operators.
fn bindings_of(subquery: &Subquery) -> Result<Vec<Column>> {
    subquery
        .outer_ref_columns
        .iter()
        .map(|expr| match expr {
            Expr::OuterReferenceColumn(_, column) => Ok(column.clone()),
            other => internal_err!("outer reference is not a column: {other}"),
        })
        .collect()
}
