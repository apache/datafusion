// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Weaker filters that [`PushDownFilter`] pushes below a projection when the
//! full filter stays above it, because inlining the projected expressions
//! into it would copy them too many times.
//!
//! [`PushDownFilter`]: crate::push_down_filter::PushDownFilter

use std::collections::HashMap;
use std::sync::Arc;

use datafusion_common::Column;
use datafusion_common::Result;
use datafusion_common::tree_node::{
    Transformed, TransformedResult, TreeNode, TreeNodeRecursion,
};
use datafusion_expr::expr::InList;
use datafusion_expr::utils::{
    conjunction, disjunction, split_binary, split_binary_owned, split_conjunction,
};
use datafusion_expr::{
    BinaryExpr, Distinct, Expr, LogicalPlan, Operator, Projection, or,
};
use indexmap::IndexSet;

use crate::push_down_filter::{replace_cols_by_column, unalias};
use crate::simplify_expressions::{ExprSimplifier, SimplifyContext};

/// For each `OR` predicate kept above `projection` because inlining it would
/// copy projected expressions too many times, returns weaker predicates that it
/// implies and that reference each computed column once.
///
/// For example, `(a = 1 AND b = 2) OR (a = 3 AND b = 4)` implies
/// `a IN (1, 3) AND b IN (2, 4)`. This weaker filter goes below the projection,
/// where it computes `a` once per row, and `b` only for the rows where `a`
/// matched, however many branches the `OR` has. The original filter stays
/// above and keeps only the rows that really match.
///
/// The comparisons with literals of branches that only use plain columns are
/// kept once, in front: `c = 0 OR (a = 1 AND b = 2) OR ...` implies
/// `c = 0 OR (a IN (..) AND b IN (..))`.
/// Repeating `c = 0` in a weaker predicate per column would let common
/// subexpression elimination rewrite them, so the next optimizer pass would no
/// longer find them below and push them again.
pub(crate) fn weaken_bloated_predicates(
    bloated: &[Expr],
    projection: &Projection,
    pushable_map: &HashMap<Column, &Expr>,
) -> Result<Vec<Expr>> {
    let mut weakened = vec![];
    for predicate in bloated {
        if !matches!(
            predicate,
            Expr::BinaryExpr(BinaryExpr {
                op: Operator::Or,
                ..
            })
        ) {
            continue;
        }
        let (computed_branches, plain_branches): (Vec<&Expr>, Vec<&Expr>) =
            split_binary(predicate, Operator::Or)
                .into_iter()
                .partition(|branch| {
                    !computed_columns_in_order(branch, pushable_map).is_empty()
                });
        // The weaker filter runs a plain branch before the computed branches that
        // can guard it, so it keeps only the comparisons with literals.
        let Some(plain_branches) = plain_branches
            .into_iter()
            .map(|branch| implied_plain_filter(branch, pushable_map))
            .collect::<Option<Vec<_>>>()
        else {
            continue;
        };
        let Some(computed_part) = disjunction(computed_branches.into_iter().cloned())
        else {
            continue;
        };

        let mut per_column = vec![];
        for computed in computed_columns_in_order(&computed_part, pushable_map) {
            if let Some(values) = implied_literals(&computed_part, &computed) {
                per_column.push(collapse_or_equalities(
                    Expr::Column(computed).in_list(values.into_iter().collect(), false),
                ));
            }
        }
        // Comparisons of plain columns with literals copy no expression, and
        // they let the scan prune, for example Parquet row groups. Collapsing
        // them into an `IN` list matches what `SimplifyExpressions` leaves, so a
        // later pass finds the filter below and does not push it again.
        if let Some(weak) = implied_plain_filter(&computed_part, pushable_map) {
            per_column.insert(0, collapse_or_equalities(weak));
        }
        if per_column.is_empty() {
            continue;
        }

        let candidates = if plain_branches.is_empty() {
            per_column
        } else {
            let weak =
                disjunction(plain_branches.into_iter().chain(conjunction(per_column)))
                    .expect("at least one branch");
            vec![weak]
        };
        for weak in candidates {
            if &weak == predicate {
                continue;
            }
            let inlined = replace_cols_by_column(weak.clone(), pushable_map)?;
            if !is_applied_below(projection.input.as_ref(), &inlined) {
                weakened.push(weak);
            }
        }
    }

    Ok(weakened)
}

/// Returns literals such that `expr` implies `column IN (literals)`, or `None`
/// if a branch does not restrict `column` to literals.
///
/// Only `=` and `IN` with literals count. The weaker filter runs without the
/// other conditions of its branch, so an expression that can fail (such as
/// `100 / column = 7`, guarded by another condition) or that is volatile must
/// not be part of it. Ranges such as `column > 1 AND column < 5` are left out
/// too: unlike equalities, they cannot be merged into one `IN` list, so the
/// weaker predicate would copy `column` once per branch.
fn implied_literals(expr: &Expr, column: &Column) -> Option<IndexSet<Expr>> {
    let is_column = |e: &Expr| matches!(e, Expr::Column(c) if c == column);
    let is_literal = |e: &Expr| matches!(e, Expr::Literal(..));
    match expr {
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => match op {
            Operator::Or => {
                let mut values = implied_literals(left, column)?;
                values.extend(implied_literals(right, column)?);
                Some(values)
            }
            Operator::And => {
                implied_literals(left, column).or_else(|| implied_literals(right, column))
            }
            Operator::Eq if is_column(left) && is_literal(right) => {
                Some(IndexSet::from([right.as_ref().clone()]))
            }
            Operator::Eq if is_column(right) && is_literal(left) => {
                Some(IndexSet::from([left.as_ref().clone()]))
            }
            _ => None,
        },
        Expr::InList(InList {
            expr,
            list,
            negated: false,
        }) if is_column(expr) && list.iter().all(is_literal) => {
            Some(list.iter().cloned().collect())
        }
        _ => None,
    }
}

/// Returns the computed (non-column, non-literal) projected columns referenced
/// by `expr`, in order of first reference.
fn computed_columns_in_order(
    expr: &Expr,
    pushable_map: &HashMap<Column, &Expr>,
) -> Vec<Column> {
    let mut columns: Vec<Column> = vec![];
    expr.apply(|e| {
        if let Expr::Column(col) = e
            && let Some(projected) = pushable_map.get(col)
            && !matches!(projected, Expr::Column(_) | Expr::Literal(..))
            && !columns.contains(col)
        {
            columns.push(col.clone());
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .expect("closure never fails");
    columns
}

/// Rewrites `c = v1 OR c = v2 OR ...` into `c IN (v1, v2, ...)` for every
/// column `c` compared with literals in the disjunction, so a weakened
/// predicate references each column once.
fn collapse_or_equalities(expr: Expr) -> Expr {
    let mut lists: Vec<(Expr, IndexSet<Expr>)> = vec![];
    let mut others = vec![];
    for disjunct in split_binary_owned(expr, Operator::Or) {
        let (col, values) = match disjunct {
            Expr::BinaryExpr(BinaryExpr {
                left,
                op: Operator::Eq,
                right,
            }) => match (*left, *right) {
                (col @ Expr::Column(_), lit @ Expr::Literal(..))
                | (lit @ Expr::Literal(..), col @ Expr::Column(_)) => {
                    (col, IndexSet::from([lit]))
                }
                (left, right) => {
                    others.push(left.eq(right));
                    continue;
                }
            },
            Expr::InList(InList {
                expr,
                list,
                negated: false,
            }) if matches!(expr.as_ref(), Expr::Column(_))
                && list.iter().all(|e| matches!(e, Expr::Literal(..))) =>
            {
                (*expr, list.into_iter().collect())
            }
            other => {
                others.push(other);
                continue;
            }
        };
        match lists.iter_mut().find(|(c, _)| c == &col) {
            Some((_, existing)) => existing.extend(values),
            None => lists.push((col, values)),
        }
    }
    let collapsed = lists.into_iter().map(|(col, values)| {
        if values.len() == 1 {
            col.eq(values.into_iter().next().unwrap())
        } else {
            col.in_list(values.into_iter().collect(), false)
        }
    });
    disjunction(others.into_iter().chain(collapsed))
        .expect("a disjunction has at least one branch")
}

/// Whether `predicate`, written over the output of `input`, is already applied
/// somewhere below `input`: in a `Filter`, a `TableScan` filter or a join filter.
///
/// After a weaker filter is pushed, other rules rewrite it or move it further
/// down: common subexpression elimination extracts parts of it, the simplifier
/// unwraps casts, and it can go through an alias or into a join. A later pass
/// must still find it, so both sides are compared after simplifying and after
/// resolving every column to the expression below that produces it.
fn is_applied_below(input: &LogicalPlan, predicate: &Expr) -> bool {
    let simplifier = ExprSimplifier::new(
        SimplifyContext::builder()
            .with_schema(Arc::clone(input.schema()))
            .build(),
    );
    let Ok(simplified) = simplifier.simplify(predicate.clone()) else {
        return false;
    };
    // Filters below are compared one `AND`ed predicate at a time, so the
    // simplified predicate is split the same way.
    split_conjunction(&simplified)
        .into_iter()
        .all(|p| contains_predicate(input, &resolve_columns(p.clone(), input)))
}

/// Whether `plan` or a node below it already filters rows with `target`.
/// `target` is written with its columns resolved by [`resolve_columns`].
fn contains_predicate(plan: &LogicalPlan, target: &Expr) -> bool {
    if let LogicalPlan::Union(union) = plan {
        // Rows come from every input, so every input must filter with `target`.
        return union.inputs.iter().all(|input| {
            contains_predicate(input, &rewrite_for_union_input(target, plan, input))
        });
    }
    // Found if this node filters with `target`, or if any node below does.
    applies_predicate(plan, target)
        || plan
            .inputs()
            .into_iter()
            .any(|input| contains_predicate(input, target))
}

/// Whether `target` is one of the `AND`ed predicates of the filter of `plan`
/// itself: a `Filter`, the filters of a `TableScan` or the filter of a `Join`.
fn applies_predicate(plan: &LogicalPlan, target: &Expr) -> bool {
    match plan {
        LogicalPlan::Filter(filter) => {
            has_conjunct(&filter.predicate, &filter.input, target)
        }
        LogicalPlan::TableScan(scan) => scan
            .filters
            .iter()
            .any(|filter| has_conjunct(filter, plan, target)),
        LogicalPlan::Join(join) => join
            .filter
            .as_ref()
            .is_some_and(|filter| has_conjunct(filter, plan, target)),
        _ => false,
    }
}

/// Whether one of the `AND`ed predicates in `predicate`, written over the
/// output of `input`, equals `target` once its columns are resolved.
fn has_conjunct(predicate: &Expr, input: &LogicalPlan, target: &Expr) -> bool {
    split_conjunction(predicate)
        .into_iter()
        .any(|p| resolve_columns(p.clone(), input) == *target)
}

/// Rewrites `target`, written over the output of `union`, for one of its
/// inputs: each output column becomes the expression that `input` computes
/// for it. Inputs can compute the same column differently (`a + 1` in one,
/// `a` in another), so this cannot be done by [`resolve_column`].
fn rewrite_for_union_input(
    target: &Expr,
    union: &LogicalPlan,
    input: &LogicalPlan,
) -> Expr {
    target
        .clone()
        .transform_up(|e| match e {
            Expr::Column(column) => match union.schema().index_of_column(&column) {
                Ok(i) => {
                    let (qualifier, field) = input.schema().qualified_field(i);
                    let column = Column::new(qualifier.cloned(), field.name());
                    Ok(Transformed::yes(resolve_column(&column, input)))
                }
                Err(_) => Ok(Transformed::no(Expr::Column(column))),
            },
            other => Ok(Transformed::no(other)),
        })
        .data()
        .expect("closure never fails")
}

/// Replaces each column of `expr`, written over the output of `plan`, with the
/// expression that produces it, looking through projections, aliases, joins
/// and nodes that pass their input columns through.
fn resolve_columns(expr: Expr, plan: &LogicalPlan) -> Expr {
    expr.transform_up(|e| match e {
        Expr::Column(column) => Ok(Transformed::yes(resolve_column(&column, plan))),
        other => Ok(Transformed::no(other)),
    })
    .data()
    .expect("closure never fails")
}

fn resolve_column(column: &Column, plan: &LogicalPlan) -> Expr {
    match plan {
        LogicalPlan::Projection(projection) => {
            match projection.schema.index_of_column(column) {
                Ok(i) => resolve_columns(
                    unalias(&projection.expr[i]).clone(),
                    &projection.input,
                ),
                Err(_) => Expr::Column(column.clone()),
            }
        }
        LogicalPlan::SubqueryAlias(alias) => match alias.schema.index_of_column(column) {
            Ok(i) => {
                let (qualifier, field) = alias.input.schema().qualified_field(i);
                resolve_column(
                    &Column::new(qualifier.cloned(), field.name()),
                    &alias.input,
                )
            }
            Err(_) => Expr::Column(column.clone()),
        },
        LogicalPlan::Join(join) => {
            if join.left.schema().has_column(column) {
                resolve_column(column, &join.left)
            } else if join.right.schema().has_column(column) {
                resolve_column(column, &join.right)
            } else {
                Expr::Column(column.clone())
            }
        }
        LogicalPlan::Aggregate(aggregate)
            if !aggregate
                .group_expr
                .iter()
                .any(|e| matches!(e, Expr::GroupingSet(_))) =>
        {
            match aggregate.schema.index_of_column(column) {
                Ok(i) if i < aggregate.group_expr.len() => resolve_columns(
                    unalias(&aggregate.group_expr[i]).clone(),
                    &aggregate.input,
                ),
                _ => Expr::Column(column.clone()),
            }
        }
        // An unnested column keeps the name of its input column but not its
        // values, so only the other columns pass through.
        LogicalPlan::Unnest(unnest) if !unnest.exec_columns.contains(column) => {
            resolve_column(column, &unnest.input)
        }
        LogicalPlan::Filter(_)
        | LogicalPlan::Sort(_)
        | LogicalPlan::Limit(_)
        | LogicalPlan::Repartition(_)
        | LogicalPlan::Window(_)
        | LogicalPlan::Distinct(Distinct::All(_)) => {
            resolve_column(column, plan.inputs()[0])
        }
        // Rules can drop the qualifier of a column (for example when they
        // unwrap a cast), so compare qualified columns.
        _ => match plan.schema().qualified_field_from_column(column) {
            Ok((qualifier, field)) => {
                Expr::Column(Column::new(qualifier.cloned(), field.name()))
            }
            Err(_) => Expr::Column(column.clone()),
        },
    }
}

/// Returns the part of `expr` that compares plain projected columns (columns
/// the projection passes through unchanged) with literals, or `None` if a
/// branch of an `OR` has no such comparison.
///
/// Other expressions are left out: they can be volatile or fail, for example
/// `100 / c > 2` or a regex comparison whose pattern does not compile, and in
/// the weaker filter they would run without the rest of their branch.
fn implied_plain_filter(
    expr: &Expr,
    pushable_map: &HashMap<Column, &Expr>,
) -> Option<Expr> {
    let is_plain = |e: &Expr| matches!(e, Expr::Column(c) if matches!(pushable_map.get(c), Some(Expr::Column(_))));
    let is_literal = |e: &Expr| matches!(e, Expr::Literal(..));
    match expr {
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::Or,
            right,
        }) => Some(or(
            implied_plain_filter(left, pushable_map)?,
            implied_plain_filter(right, pushable_map)?,
        )),
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::And,
            right,
        }) => conjunction(
            [left, right]
                .into_iter()
                .filter_map(|side| implied_plain_filter(side, pushable_map)),
        ),
        Expr::BinaryExpr(BinaryExpr { left, op, right })
            if matches!(
                op,
                Operator::Eq
                    | Operator::NotEq
                    | Operator::Lt
                    | Operator::LtEq
                    | Operator::Gt
                    | Operator::GtEq
                    | Operator::IsDistinctFrom
                    | Operator::IsNotDistinctFrom
            ) && (is_plain(left) && is_literal(right)
                || is_literal(left) && is_plain(right)) =>
        {
            Some(expr.clone())
        }
        Expr::InList(InList { expr: e, list, .. })
            if is_plain(e) && list.iter().all(is_literal) =>
        {
            Some(expr.clone())
        }
        _ => None,
    }
}
