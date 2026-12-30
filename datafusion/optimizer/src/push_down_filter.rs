// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! [`PushDownFilter`] applies filters as early as possible
//!
//! # Precedence: pure extraction projections win
//!
//! [`PushDownLeafProjections`] moves a *pure extraction projection* towards the
//! leaves. Such a projection has only `__datafusion_extracted_N` aliases and
//! pass-through columns. [`PushDownFilter`] moves filters towards the leaves
//! too. For an adjacent filter and pure extraction projection the two rules
//! want the opposite order, so they undo each other on every optimizer pass.
//!
//! **Invariant: `PushDownFilter` yields to a pure extraction projection.** A
//! filter is never moved below such a projection. The extraction projection
//! stays at the bottom of the plan, next to the scan, and the filter stays
//! above it.
//!
//! The reason is that the extraction projection is the node a source absorbs.
//! A Parquet scan merges it into the file projection and reads only the struct
//! leaf, which is what the rule exists for.
//!
//! The filter node stays above the projection, but its predicates still reach
//! the source. Usually `PushDownFilter` records them in
//! [`TableScan::filters`](datafusion_expr::logical_plan::TableScan) in the pass
//! that runs before the extraction projection exists. A filter can also reach
//! the projection later, for example when a rewrite puts a filter on an
//! optimized plan and optimizes it again. For that case, when the projection is
//! directly above a scan, `PushDownFilter` offers the scan each predicate that
//! reads only pass-through columns. The scan records the predicates that its
//! source accepts, and a predicate that the source applies exactly leaves the
//! filter.
//!
//! [`PushDownLeafProjections`]: crate::extract_leaf_expressions::PushDownLeafProjections

use datafusion_expr::logical_plan::MaterializedCtePlan;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow::datatypes::DataType;
use indexmap::IndexSet;
use itertools::Itertools;
use log::{Level, debug, log_enabled};

use datafusion_common::instant::Instant;
use datafusion_common::tree_node::{
    Transformed, TransformedResult, TreeNode, TreeNodeRecursion,
};
use datafusion_common::{
    Column, DFSchema, Result, ScalarValue, assert_eq_or_internal_err, internal_err,
    plan_err, qualified_name,
};
use datafusion_expr::expr::WindowFunction;
use datafusion_expr::expr_rewriter::replace_col;
use datafusion_expr::logical_plan::{Join, JoinType, LogicalPlan, TableScan};
use datafusion_expr::utils::{
    conjunction, expr_to_columns, split_conjunction, split_conjunction_owned,
};
use datafusion_expr::{
    BinaryExpr, Distinct, EmptyRelation, Expr, Filter, Operator, Projection,
    TableProviderFilterPushDown, and, or,
};

use datafusion_expr_common::projection_inlining::exceeds_projection_inlining_bloat;

use crate::extract_leaf_expressions::is_pure_extraction_projection;
use crate::optimizer::ApplyOrder;
use crate::simplify_expressions::{reorder_predicates, simplify_predicates};
use crate::utils::{
    ColumnReference, aggregate_emits_on_empty_input, has_all_column_refs,
    is_column_from_schema, is_restrict_null_predicate, schema_columns,
};
use crate::weaker_filter::weaken_bloated_predicates;
use crate::{OptimizerConfig, OptimizerRule};
use datafusion_expr::ExpressionPlacement;

/// Optimizer rule for pushing (moving) filter expressions down in a plan so
/// they are applied as early as possible.
///
/// # Introduction
///
/// The goal of this rule is to improve query performance by eliminating
/// redundant work.
///
/// For example, given a plan that sorts all values where `a > 10`:
///
/// ```text
///  Filter (a > 10)
///    Sort (a, b)
/// ```
///
/// A better plan is to filter the data *before* the Sort, which sorts fewer
/// rows and therefore does less work overall:
///
/// ```text
///  Sort (a, b)
///    Filter (a > 10)  <-- Filter is moved before the sort
/// ```
///
/// However it is not always possible to push filters down. For example, given a
/// plan that finds the top 3 values and then keeps only those that are greater
/// than 10, if the filter is pushed below the limit it would produce a
/// different result.
///
/// ```text
///  Filter (a > 10)   <-- cannot move this Filter before the limit
///    Limit (fetch=3)
///      Sort (a, b)
/// ```
///
///
/// More formally, a filter-commutative operation is an operation `op` that
/// satisfies `filter(op(data)) = op(filter(data))`.
///
/// The filter-commutative property is plan and column-specific. A filter on `a`
/// can be pushed through a `Aggregate(group_by = [a], agg=[sum(b)])`. However, a
/// filter on `sum(b)` cannot be pushed through the same aggregate.
///
/// # Handling Conjunctions
///
/// It is possible to only push down **part** of a filter expression if it is
/// connected with `AND`s (more formally if it is a "conjunction").
///
/// For example, given the following plan:
///
/// ```text
/// Filter(a > 10 AND sum(b) < 5)
///   Aggregate(group_by = [a], agg = [sum(b)])
/// ```
///
/// The `a > 10` is commutative with the `Aggregate` but `sum(b) < 5` is not.
/// Therefore it is possible to only push down part of the expression, resulting in:
///
/// ```text
/// Filter(sum(b) < 5)
///   Aggregate(group_by = [a], agg = [sum(b)])
///     Filter(a > 10)
/// ```
///
/// # Handling Column Aliases
///
/// This optimizer must sometimes handle rewriting filter expressions when they are
/// pushed. For example, consider a projection that aliases `a+1` to `"b"`:
///
/// ```text
/// Filter (b > 10)
///     Projection: [a+1 AS "b"]  <-- changes the name of `a+1` to `b`
/// ```
///
/// To push this filter below the `Projection`, all references to `b` must be
/// rewritten to `a+1`:
///
/// ```text
/// Projection: [a+1 AS "b"]
///     Filter: (a+1 > 10)  <--- changed from b to a+1
/// ```
/// # Implementation Notes
///
/// This implementation performs a single pass through the plan, "pushing" down
/// filters. When it passes through a filter, it stores that filter, and when it
/// reaches a plan node that does not commute with that filter, it adds the
/// filter to that place. When it passes through a projection, it re-writes the
/// filter's expression taking into account that projection.
#[derive(Default, Debug)]
pub struct PushDownFilter {}

/// See [`JoinType::on_lr_is_preserved`] for details.
pub(crate) fn on_lr_is_preserved(join_type: JoinType) -> (bool, bool) {
    join_type.on_lr_is_preserved()
}

/// Evaluates the columns referenced in the given expression to see if they refer
/// only to the left or right columns
#[derive(Debug)]
struct ColumnChecker<'a> {
    /// schema of left join input
    left_schema: &'a DFSchema,
    /// columns in left_schema, computed on demand
    left_columns: Option<HashSet<ColumnReference<'a>>>,
    /// schema of right join input
    right_schema: &'a DFSchema,
    /// columns in left_schema, computed on demand
    right_columns: Option<HashSet<ColumnReference<'a>>>,
}

impl<'a> ColumnChecker<'a> {
    fn new(left_schema: &'a DFSchema, right_schema: &'a DFSchema) -> Self {
        Self {
            left_schema,
            left_columns: None,
            right_schema,
            right_columns: None,
        }
    }

    /// Return true if the expression references only columns from the left side of the join
    fn is_left_only(&mut self, predicate: &Expr) -> bool {
        if self.left_columns.is_none() {
            self.left_columns = Some(schema_columns(self.left_schema));
        }
        has_all_column_refs(predicate, self.left_columns.as_ref().unwrap())
    }

    /// Return true if the expression references only columns from the right side of the join
    fn is_right_only(&mut self, predicate: &Expr) -> bool {
        if self.right_columns.is_none() {
            self.right_columns = Some(schema_columns(self.right_schema));
        }
        has_all_column_refs(predicate, self.right_columns.as_ref().unwrap())
    }
}

/// Determine whether the predicate can evaluate as the join conditions
fn can_evaluate_as_join_condition(predicate: &Expr) -> Result<bool> {
    Ok(!predicate.exists(|expr| match expr {
        Expr::Exists { .. }
        | Expr::InSubquery(_)
        | Expr::SetComparison(_)
        | Expr::ScalarSubquery(_)
        | Expr::OuterReferenceColumn(_, _)
        | Expr::Unnest(_) => Ok(true),
        Expr::Column(_)
        | Expr::Literal(_, _)
        | Expr::Placeholder(_)
        | Expr::ScalarVariable(_, _)
        | Expr::Alias(_)
        | Expr::BinaryExpr(_)
        | Expr::Like(_)
        | Expr::SimilarTo(_)
        | Expr::Not(_)
        | Expr::IsNotNull(_)
        | Expr::IsNull(_)
        | Expr::IsTrue(_)
        | Expr::IsFalse(_)
        | Expr::IsUnknown(_)
        | Expr::IsNotTrue(_)
        | Expr::IsNotFalse(_)
        | Expr::IsNotUnknown(_)
        | Expr::Negative(_)
        | Expr::Between(_)
        | Expr::Case(_)
        | Expr::Cast(_)
        | Expr::TryCast(_)
        | Expr::InList { .. }
        | Expr::ScalarFunction(_)
        | Expr::HigherOrderFunction(_)
        | Expr::Lambda(_)
        | Expr::LambdaVariable(_) => Ok(false),
        Expr::AggregateFunction(_) | Expr::WindowFunction(_) | Expr::GroupingSet(_) => {
            internal_err!("Unsupported predicate type")
        }
    })?)
}

/// examine OR clause to see if any useful clauses can be extracted and push down.
/// extract at least one qual from each sub clauses of OR clause, then form the quals
/// to new OR clause as predicate.
///
/// # Example
/// ```text
/// Filter: (a = c and a < 20) or (b = d and b > 10)
///     join/crossjoin:
///          TableScan: projection=[a, b]
///          TableScan: projection=[c, d]
/// ```
///
/// is optimized to
///
/// ```text
/// Filter: (a = c and a < 20) or (b = d and b > 10)
///     join/crossjoin:
///          Filter: (a < 20) or (b > 10)
///              TableScan: projection=[a, b]
///          TableScan: projection=[c, d]
/// ```
///
/// In general, predicates of this form:
///
/// ```sql
/// (A AND B) OR (C AND D)
/// ```
///
/// will be transformed to one of:
///
/// * `((A AND B) OR (C AND D)) AND (A OR C)`
/// * `((A AND B) OR (C AND D)) AND ((A AND B) OR C)`
/// * do nothing.
fn extract_or_clauses_for_join<'a>(
    filters: &'a [Expr],
    schema_cols: &'a HashSet<ColumnReference>,
) -> impl Iterator<Item = Expr> + 'a {
    // new formed OR clauses and their column references
    filters.iter().filter_map(move |expr| {
        if let Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::Or,
            right,
        }) = expr
        {
            let left_expr = extract_or_clause(left.as_ref(), schema_cols);
            let right_expr = extract_or_clause(right.as_ref(), schema_cols);

            // If nothing can be extracted from any sub clauses, do nothing for this OR clause.
            if let (Some(left_expr), Some(right_expr)) = (left_expr, right_expr) {
                return Some(or(left_expr, right_expr));
            }
        }
        None
    })
}

/// extract qual from OR sub-clause.
///
/// A predicate is extracted if it is not volatile and only references columns in
/// `schema_columns`.
///
/// For AND clause, we extract from both sub-clauses, then make new AND clause by extracted
/// clauses if both extracted; Otherwise, use the extracted clause from any sub-clauses or None.
///
/// For OR clause, we extract from both sub-clauses, then make new OR clause by extracted clauses if both extracted;
/// Otherwise, return None.
///
/// For other clause, apply the rule above to extract clause.
fn extract_or_clause(
    expr: &Expr,
    schema_columns: &HashSet<ColumnReference>,
) -> Option<Expr> {
    let mut predicate = None;

    match expr {
        Expr::BinaryExpr(BinaryExpr {
            left: l_expr,
            op: Operator::Or,
            right: r_expr,
        }) => {
            let l_expr = extract_or_clause(l_expr, schema_columns);
            let r_expr = extract_or_clause(r_expr, schema_columns);

            if let (Some(l_expr), Some(r_expr)) = (l_expr, r_expr) {
                predicate = Some(or(l_expr, r_expr));
            }
        }
        Expr::BinaryExpr(BinaryExpr {
            left: l_expr,
            op: Operator::And,
            right: r_expr,
        }) => {
            let l_expr = extract_or_clause(l_expr, schema_columns);
            let r_expr = extract_or_clause(r_expr, schema_columns);

            match (l_expr, r_expr) {
                (Some(l_expr), Some(r_expr)) => {
                    predicate = Some(and(l_expr, r_expr));
                }
                (Some(l_expr), None) => {
                    predicate = Some(l_expr);
                }
                (None, Some(r_expr)) => {
                    predicate = Some(r_expr);
                }
                (None, None) => {
                    predicate = None;
                }
            }
        }
        _ => {
            // A volatile predicate is not extracted: the original OR stays in the join
            // and evaluates it again.
            let volatile_or_other_columns = expr
                .exists(|e| {
                    Ok(match e {
                        Expr::Column(c) => !is_column_from_schema(c, schema_columns),
                        _ => e.is_volatile_node(),
                    })
                })
                .expect("exists closure is infallible");
            if !volatile_or_other_columns {
                predicate = Some(expr.clone());
            }
        }
    }

    predicate
}

/// push down join/cross-join
fn push_down_all_join(
    predicates: Vec<Expr>,
    inferred_join_predicates: Vec<Expr>,
    mut join: Join,
    on_filter: Vec<Expr>,
) -> Result<Transformed<LogicalPlan>> {
    let is_inner_join = join.join_type == JoinType::Inner;
    // Get pushable predicates from current optimizer state
    let (left_preserved, mut right_preserved) = join.join_type.lr_is_preserved();
    let (on_left_preserved, mut on_right_preserved) = on_lr_is_preserved(join.join_type);

    // Null-aware joins (e.g. `NOT IN` with a nullable subquery) implement SQL
    // three-valued logic: a NULL join key on the right/subquery side makes the
    // predicate UNKNOWN and empties the result. Anything pushed into the right
    // input runs before the join can observe those NULLs, so a null-rejecting
    // predicate would drop them and silently produce wrong results.
    // `infer_join_predicates` skips null-aware joins for the same reason.
    //
    // `on_right_preserved` is what actually matters here: it is what lets a
    // right-only join filter — the shape `<constant> NOT IN (<subquery>)`
    // produces — reach the subquery. `right_preserved` is already false for
    // every join type that can carry `null_aware` today, so clearing it is
    // defence in depth.
    if join.null_aware {
        right_preserved = false;
        on_right_preserved = false;
    }

    // The predicates can be divided to three categories:
    // 1) can push through join to its children(left or right)
    // 2) can be converted to join conditions if the join type is Inner
    // 3) should be kept as filter conditions
    let left_schema = join.left.schema();
    let right_schema = join.right.schema();

    let left_schema_columns = schema_columns(left_schema.as_ref());
    let right_schema_columns = schema_columns(right_schema.as_ref());

    let mut left_push = vec![];
    let mut right_push = vec![];
    let mut keep_predicates = vec![];
    let mut join_conditions = vec![];
    let mut checker = ColumnChecker::new(left_schema, right_schema);
    for predicate in predicates {
        if left_preserved && checker.is_left_only(&predicate) {
            left_push.push(predicate);
        } else if right_preserved && checker.is_right_only(&predicate) {
            right_push.push(predicate);
        } else if is_inner_join && can_evaluate_as_join_condition(&predicate)? {
            // Here we do not differ it is eq or non-eq predicate, ExtractEquijoinPredicate will extract the eq predicate
            // and convert to the join on condition
            join_conditions.push(predicate);
        } else {
            keep_predicates.push(predicate);
        }
    }

    // Push predicates inferred from the join expression
    for predicate in inferred_join_predicates {
        if checker.is_left_only(&predicate) {
            left_push.push(predicate);
        } else if checker.is_right_only(&predicate) {
            right_push.push(predicate);
        }
    }

    let mut on_filter_join_conditions = vec![];
    for on in on_filter {
        if on_left_preserved && checker.is_left_only(&on) {
            left_push.push(on)
        } else if on_right_preserved && checker.is_right_only(&on) {
            right_push.push(on)
        } else {
            on_filter_join_conditions.push(on)
        }
    }

    // Extract from OR clause, generate new predicates for both side of join if possible.
    // We only track the unpushable predicates above.
    if left_preserved {
        left_push.extend(extract_or_clauses_for_join(
            &keep_predicates,
            &left_schema_columns,
        ));
        left_push.extend(extract_or_clauses_for_join(
            &join_conditions,
            &left_schema_columns,
        ));
    }
    if right_preserved {
        right_push.extend(extract_or_clauses_for_join(
            &keep_predicates,
            &right_schema_columns,
        ));
        right_push.extend(extract_or_clauses_for_join(
            &join_conditions,
            &right_schema_columns,
        ));
    }

    // For predicates from join filter, we should check with if a join side is preserved
    // in term of join filtering.
    if on_left_preserved {
        left_push.extend(extract_or_clauses_for_join(
            &on_filter_join_conditions,
            &left_schema_columns,
        ));
    }
    if on_right_preserved {
        right_push.extend(extract_or_clauses_for_join(
            &on_filter_join_conditions,
            &right_schema_columns,
        ));
    }

    // Add any new join conditions as the non join predicates
    let join_conditions_empty = join_conditions.is_empty();
    join_conditions.extend(on_filter_join_conditions);
    join.filter = conjunction(join_conditions);

    if join_conditions_empty && left_push.is_empty() && right_push.is_empty() {
        // wrap the join on the filter whose predicates must be kept, if any
        return Ok(Transformed::no(with_filters(
            keep_predicates,
            LogicalPlan::Join(join),
        )));
    }

    if let Some(predicate) = conjunction(left_push) {
        join.left = Arc::new(LogicalPlan::Filter(Filter::new(predicate, join.left)));
    }

    if let Some(predicate) = conjunction(right_push) {
        join.right = Arc::new(LogicalPlan::Filter(Filter::new(predicate, join.right)));
    }

    // wrap the join on the filter whose predicates must be kept, if any
    Ok(Transformed::yes(with_filters(
        keep_predicates,
        LogicalPlan::Join(join),
    )))
}

fn push_down_join(
    mut join: Join,
    parent_predicate: Option<Expr>,
) -> Result<Transformed<LogicalPlan>> {
    // Split the parent predicate into individual conjunctive parts.
    let predicates = parent_predicate.map_or_else(Vec::new, split_conjunction_owned);

    // Extract conjunctions from the JOIN's ON filter, if present.
    let on_filters = join
        .filter
        .take()
        .map_or_else(Vec::new, split_conjunction_owned);

    // Are there any new join predicates that can be inferred from the filter expressions?
    let inferred_join_predicates = with_debug_timing("infer_join_predicates", || {
        infer_join_predicates(&join, &predicates, &on_filters)
    })?;

    if log_enabled!(Level::Debug) {
        debug!(
            "push_down_filter: join_type={:?}, parent_predicates={}, on_filters={}, inferred_join_predicates={}",
            join.join_type,
            predicates.len(),
            on_filters.len(),
            inferred_join_predicates.len()
        );
    }

    if on_filters.is_empty()
        && predicates.is_empty()
        && inferred_join_predicates.is_empty()
    {
        return Ok(Transformed::no(LogicalPlan::Join(join)));
    }

    push_down_all_join(predicates, inferred_join_predicates, join, on_filters)
}

/// Extracts any equi-join join predicates from the given filter expressions.
///
/// Parameters
/// * `join` the join in question
///
/// * `predicates` the pushed down filter expression
///
/// * `on_filters` filters from the join ON clause that have not already been
///   identified as join predicates
fn infer_join_predicates(
    join: &Join,
    predicates: &[Expr],
    on_filters: &[Expr],
) -> Result<Vec<Expr>> {
    // Null-aware joins (e.g. `NOT IN` with a nullable subquery) rely on SQL
    // three-valued logic: a NULL join key on the right/subquery side makes the
    // predicate UNKNOWN and empties the result, so those NULLs must reach the
    // join. Inferring an equi-key predicate here would rewrite a left-side
    // predicate onto the right side and, because the inferred predicate must be
    // null-rejecting, drop the subquery's NULL rows and produce wrong results.
    // Skip inference entirely for null-aware joins.
    if join.null_aware {
        return Ok(vec![]);
    }

    // Only allow both side key is column.
    let join_col_keys = join
        .on
        .iter()
        .filter_map(|(l, r)| {
            let left_col = l.try_as_col()?;
            let right_col = r.try_as_col()?;
            Some((left_col, right_col))
        })
        .collect::<Vec<_>>();

    let join_type = join.join_type;

    let mut inferred_predicates = InferredPredicates::new(join_type);

    infer_join_predicates_from_predicates(
        &join_col_keys,
        predicates,
        &mut inferred_predicates,
    )?;

    infer_join_predicates_from_on_filters(
        &join_col_keys,
        join_type,
        on_filters,
        &mut inferred_predicates,
    )?;

    Ok(inferred_predicates.predicates)
}

/// Inferred predicates collector.
/// When the JoinType is not Inner, we need to detect whether the inferred predicate can strictly
/// filter out NULL, otherwise ignore it. e.g.
/// ```text
/// SELECT * FROM t1 LEFT JOIN t2 ON t1.c0 = t2.c0 WHERE t2.c0 IS NULL;
/// ```
/// We cannot infer the predicate `t1.c0 IS NULL`, otherwise the predicate will be pushed down to
/// the left side, resulting in the wrong result.
struct InferredPredicates {
    predicates: Vec<Expr>,
    is_inner_join: bool,
}

impl InferredPredicates {
    fn new(join_type: JoinType) -> Self {
        Self {
            predicates: vec![],
            is_inner_join: join_type == JoinType::Inner,
        }
    }

    fn try_build_predicate(
        &mut self,
        predicate: Expr,
        replace_map: &HashMap<&Column, &Column>,
    ) -> Result<()> {
        if self.is_inner_join
            || matches!(
                is_restrict_null_predicate(
                    predicate.clone(),
                    replace_map.keys().copied()
                ),
                Ok(true)
            )
        {
            self.predicates.push(replace_col(predicate, replace_map)?);
        }

        Ok(())
    }
}

/// Infer predicates from the pushed down predicates.
///
/// Parameters
/// * `join_col_keys` column pairs from the join ON clause
///
/// * `predicates` the pushed down predicates
///
/// * `inferred_predicates` the inferred results
fn infer_join_predicates_from_predicates(
    join_col_keys: &[(&Column, &Column)],
    predicates: &[Expr],
    inferred_predicates: &mut InferredPredicates,
) -> Result<()> {
    infer_join_predicates_impl::<true, true>(
        join_col_keys,
        predicates,
        inferred_predicates,
    )
}

/// Infer predicates from the join filter.
///
/// Parameters
/// * `join_col_keys` column pairs from the join ON clause
///
/// * `join_type` the JoinType of Join
///
/// * `on_filters` filters from the join ON clause that have not already been
///   identified as join predicates
///
/// * `inferred_predicates` the inferred results
fn infer_join_predicates_from_on_filters(
    join_col_keys: &[(&Column, &Column)],
    join_type: JoinType,
    on_filters: &[Expr],
    inferred_predicates: &mut InferredPredicates,
) -> Result<()> {
    match join_type {
        JoinType::Full | JoinType::LeftAnti | JoinType::RightAnti => Ok(()),
        JoinType::Inner => infer_join_predicates_impl::<true, true>(
            join_col_keys,
            on_filters,
            inferred_predicates,
        ),
        JoinType::Left | JoinType::LeftSemi | JoinType::LeftMark => {
            infer_join_predicates_impl::<true, false>(
                join_col_keys,
                on_filters,
                inferred_predicates,
            )
        }
        JoinType::Right | JoinType::RightSemi | JoinType::RightMark => {
            infer_join_predicates_impl::<false, true>(
                join_col_keys,
                on_filters,
                inferred_predicates,
            )
        }
    }
}

/// Infer predicates from the given predicates.
///
/// Parameters
/// * `join_col_keys` column pairs from the join ON clause
///
/// * `input_predicates` the given predicates. It can be the pushed down predicates,
///   or it can be the filters of the Join
///
/// * `inferred_predicates` the inferred results
///
/// * `ENABLE_LEFT_TO_RIGHT` indicates that the right table related predicate can
///   be inferred from the left table related predicate
///
/// * `ENABLE_RIGHT_TO_LEFT` indicates that the left table related predicate can
///   be inferred from the right table related predicate
fn infer_join_predicates_impl<
    const ENABLE_LEFT_TO_RIGHT: bool,
    const ENABLE_RIGHT_TO_LEFT: bool,
>(
    join_col_keys: &[(&Column, &Column)],
    input_predicates: &[Expr],
    inferred_predicates: &mut InferredPredicates,
) -> Result<()> {
    let mut join_cols_to_replace = HashMap::new();
    for predicate in input_predicates {
        join_cols_to_replace.clear();

        for &col in &predicate.column_refs() {
            for (l, r) in join_col_keys.iter() {
                if ENABLE_LEFT_TO_RIGHT && col == *l {
                    join_cols_to_replace.insert(col, *r);
                    break;
                }
                if ENABLE_RIGHT_TO_LEFT && col == *r {
                    join_cols_to_replace.insert(col, *l);
                    break;
                }
            }
        }
        // Inference adds a copy of the predicate for the other input and keeps the
        // original, so a volatile predicate would run on both inputs
        if join_cols_to_replace.is_empty() || predicate.is_volatile() {
            continue;
        }

        inferred_predicates
            .try_build_predicate(predicate.clone(), &join_cols_to_replace)?;
    }
    Ok(())
}

/// Whether `expr` depends on any of the columns named in `names`.
///
/// This is the columns `Expr::column_refs` would collect plus the outer columns
/// that any subquery inside `expr` correlates on. A subquery records those in
/// `Subquery::outer_ref_columns` rather than as an `Expr::Column` in the
/// predicate, and `Expr`'s own traversal does not descend into that field, so
/// looking only at `column_refs` would report such a predicate as depending on
/// nothing and let it be pushed past a node that asked to keep those columns.
fn references_any_column(expr: &Expr, names: &HashSet<String>) -> bool {
    let mut found = false;
    expr.apply(|e| {
        let outer_refs = match e {
            Expr::Column(col) => {
                if names.contains(&col.name) {
                    found = true;
                    return Ok(TreeNodeRecursion::Stop);
                }
                return Ok(TreeNodeRecursion::Continue);
            }
            Expr::Exists(exists) => &exists.subquery.outer_ref_columns,
            Expr::InSubquery(in_subquery) => &in_subquery.subquery.outer_ref_columns,
            Expr::ScalarSubquery(subquery) => &subquery.outer_ref_columns,
            Expr::SetComparison(set_comparison) => {
                &set_comparison.subquery.outer_ref_columns
            }
            _ => return Ok(TreeNodeRecursion::Continue),
        };
        if outer_refs.iter().any(|outer_ref| {
            matches!(outer_ref, Expr::OuterReferenceColumn(_, c) if names.contains(&c.name))
        }) {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .expect("traversal is infallible");
    found
}

impl OptimizerRule for PushDownFilter {
    fn name(&self) -> &str {
        "push_down_filter"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::TopDown)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let _ = config;
        if let LogicalPlan::Join(join) = plan {
            return push_down_join(join, None);
        }

        let LogicalPlan::Filter(mut filter) = plan else {
            return Ok(Transformed::no(plan));
        };

        let predicate = split_conjunction_owned(filter.predicate.clone());
        let old_predicate_len = predicate.len();
        let new_predicates =
            with_debug_timing("simplify_predicates", || simplify_predicates(predicate))?;

        if log_enabled!(Level::Debug) {
            debug!(
                "push_down_filter: simplify_predicates old_count={}, new_count={}",
                old_predicate_len,
                new_predicates.len()
            );
        }

        // Place cheap predicates before expensive ones, so the `AND`
        // evaluator's right-side short-circuit can skip evaluating expensive
        // predicates on rows that have already been filtered out.
        let (new_predicates, reorder_changed) = reorder_predicates(new_predicates);

        // An OR branch can change without changing the number of conjuncts.
        // Ignore permutations from grouping comparisons by column: the cost
        // reordering above decides when to change predicate evaluation order.
        let predicates_changed = if old_predicate_len != new_predicates.len() {
            true
        } else {
            let old_predicates = split_conjunction(&filter.predicate);
            new_predicates
                .iter()
                .zip(&old_predicates)
                .any(|(new, old)| new != *old)
                && {
                    let new_predicates: IndexSet<_> = new_predicates.iter().collect();
                    old_predicates
                        .iter()
                        .any(|old| !new_predicates.contains(old))
                }
        };
        if predicates_changed || reorder_changed {
            let Some(new_predicate) = conjunction(new_predicates) else {
                // new_predicates is empty - remove the filter entirely
                // Return the child plan without the filter
                return Ok(Transformed::yes(Arc::unwrap_or_clone(filter.input)));
            };
            filter.predicate = new_predicate;
        }

        // A provider accepting Exact pushdown would absorb FALSE into its scan,
        // hiding the contradiction from EliminateFilter and still invoking scan().
        if matches!(
            filter.predicate,
            Expr::Literal(ScalarValue::Boolean(Some(false)), _)
        ) {
            return Ok(Transformed::yes(LogicalPlan::EmptyRelation(
                EmptyRelation {
                    produce_one_row: false,
                    schema: Arc::clone(filter.input.schema()),
                },
            )));
        }

        // If the child has a fetch (limit) or skip (offset), pushing a filter
        // below it would change semantics: the limit/offset should apply before
        // the filter, not after.
        if filter.input.fetch()?.is_some() || filter.input.skip()?.is_some() {
            return Ok(Transformed::new(
                LogicalPlan::Filter(filter),
                predicates_changed || reorder_changed,
                TreeNodeRecursion::Continue,
            ));
        }

        let result = match Arc::unwrap_or_clone(filter.input) {
            LogicalPlan::Filter(mut child_filter) => {
                // Child filters first to preserve execution order.
                // Use IndexSet to remove duplicates while preserving predicate order.
                let new_predicates: IndexSet<Expr> =
                    split_conjunction_owned(child_filter.predicate)
                        .into_iter()
                        .chain(split_conjunction_owned(filter.predicate))
                        .collect();

                let Some(new_predicate) = conjunction(new_predicates) else {
                    return plan_err!("at least one expression exists");
                };

                child_filter.predicate = new_predicate;
                self.rewrite(LogicalPlan::Filter(child_filter), config)
            }
            LogicalPlan::Repartition(mut repartition) => {
                filter.input = repartition.input;
                repartition.input = Arc::new(LogicalPlan::Filter(filter));
                Ok(Transformed::yes(LogicalPlan::Repartition(repartition)))
            }
            LogicalPlan::Distinct(distinct) => {
                let distinct = match distinct {
                    Distinct::All(input) => {
                        filter.input = input;
                        Distinct::All(Arc::new(LogicalPlan::Filter(filter)))
                    }
                    Distinct::On(mut distinct) => {
                        filter.input = distinct.input;
                        distinct.input = Arc::new(LogicalPlan::Filter(filter));
                        Distinct::On(distinct)
                    }
                };

                Ok(Transformed::yes(LogicalPlan::Distinct(distinct)))
            }
            LogicalPlan::Sort(mut sort) => {
                filter.input = sort.input;
                sort.input = Arc::new(LogicalPlan::Filter(filter));
                Ok(Transformed::yes(LogicalPlan::Sort(sort)))
            }
            LogicalPlan::SubqueryAlias(mut subquery_alias) => {
                let mut replace_map =
                    HashMap::with_capacity(subquery_alias.input.schema().fields().len());
                for (i, (qualifier, field)) in
                    subquery_alias.input.schema().iter().enumerate()
                {
                    let (sub_qualifier, sub_field) =
                        subquery_alias.schema.qualified_field(i);
                    replace_map.insert(
                        qualified_name(sub_qualifier, sub_field.name()),
                        Expr::Column(Column::new(qualifier.cloned(), field.name())),
                    );
                }

                filter.predicate = replace_cols_by_name(filter.predicate, &replace_map)?;
                filter.input = subquery_alias.input;
                subquery_alias.input = Arc::new(LogicalPlan::Filter(filter));
                Ok(Transformed::yes(LogicalPlan::SubqueryAlias(subquery_alias)))
            }
            LogicalPlan::Projection(projection) => {
                let predicates = split_conjunction_owned(filter.predicate.clone());
                let (mut result, keep_predicates) =
                    rewrite_projection(predicates, projection)?;
                if result.transformed {
                    result.data = with_filters(keep_predicates, result.data)
                } else {
                    filter.input = Arc::new(result.data);
                    result.data = LogicalPlan::Filter(filter)
                }

                Ok(result)
            }
            LogicalPlan::Unnest(mut unnest) => {
                let predicates = split_conjunction_owned(filter.predicate.clone());
                let mut non_unnest_predicates = vec![];
                let mut unnest_predicates = vec![];
                let mut unnest_struct_columns = vec![];

                for idx in &unnest.struct_type_columns {
                    let (sub_qualifier, field) =
                        unnest.input.schema().qualified_field(*idx);
                    if let DataType::Struct(children) = field.data_type() {
                        let field_name = field.name();
                        for child in children {
                            let child_name = child.name();
                            unnest_struct_columns.push(Column::new(
                                sub_qualifier.cloned(),
                                format!("{field_name}.{child_name}"),
                            ));
                        }
                    }
                }

                let mut accum: HashSet<Column> = HashSet::new();
                for predicate in predicates {
                    // collect all the Expr::Column in predicate recursively
                    accum.clear();
                    expr_to_columns(&predicate, &mut accum)?;

                    let contains_list_columns =
                        unnest.list_type_columns.iter().any(|(_, unnest_list)| {
                            accum.contains(&unnest_list.output_column)
                        });
                    let contains_struct_columns =
                        unnest_struct_columns.iter().any(|c| accum.contains(c));

                    if contains_list_columns || contains_struct_columns {
                        unnest_predicates.push(predicate);
                    } else {
                        non_unnest_predicates.push(predicate);
                    }
                }

                // Unnest predicates should not be pushed down.
                // If no non-unnest predicates exist, early return
                if non_unnest_predicates.is_empty() {
                    filter.input = Arc::new(LogicalPlan::Unnest(unnest));
                    return Ok(Transformed::new(
                        LogicalPlan::Filter(filter),
                        predicates_changed || reorder_changed,
                        TreeNodeRecursion::Continue,
                    ));
                }

                // Push down non-unnest filter predicate
                // Unnest
                //   Unnest Input (Projection)
                // -> rewritten to
                // Unnest
                //   Filter
                //     Unnest Input (Projection)

                // Safe to unwrap since non_unnest_predicates is not empty.
                filter.predicate = conjunction(non_unnest_predicates).unwrap();
                filter.input = unnest.input;
                // Directly assign new filter plan as the new unnest's input.
                // The new filter plan will go through another rewrite pass since the rule itself
                // is applied recursively to all the child from top to down
                unnest.input = Arc::new(LogicalPlan::Filter(filter));
                Ok(Transformed::yes(with_filters(
                    unnest_predicates,
                    LogicalPlan::Unnest(unnest),
                )))
            }
            LogicalPlan::Union(mut union) => {
                let mut inputs = Vec::with_capacity(union.inputs.len());
                let mut replace_map = HashMap::with_capacity(union.schema.fields().len());
                for input in union.inputs {
                    replace_map.clear();
                    for (i, (qualifier, field)) in input.schema().iter().enumerate() {
                        let (union_qualifier, union_field) =
                            union.schema.qualified_field(i);
                        replace_map.insert(
                            qualified_name(union_qualifier, union_field.name()),
                            Expr::Column(Column::new(qualifier.cloned(), field.name())),
                        );
                    }

                    let push_predicate =
                        replace_cols_by_name(filter.predicate.clone(), &replace_map)?;
                    inputs.push(Arc::new(LogicalPlan::Filter(Filter::new(
                        push_predicate,
                        input,
                    ))))
                }

                union.inputs = inputs;
                Ok(Transformed::yes(LogicalPlan::Union(union)))
            }
            LogicalPlan::Aggregate(mut agg) => {
                // We can push down Predicate which in groupby_expr.
                // Volatile group keys are excluded: below the aggregate, the
                // predicate would evaluate the key again and see a different
                // value than the one used for grouping.
                let non_volatile_group_exprs: Vec<Expr> = agg
                    .group_expr
                    .iter()
                    .filter(|expr| !expr.is_volatile())
                    .cloned()
                    .collect();
                let group_expr_columns = expr_columns(&non_volatile_group_exprs);
                let emits_on_empty = aggregate_emits_on_empty_input(&agg.group_expr);

                // As for plan Filter: Column(a+b) > 0 -- Agg: groupby:[Column(a)+Column(b)]
                // After push, we need to replace `a+b` with Column(a)+Column(b)
                // So we need create a replace_map, add {`a+b` --> Expr(Column(a)+Column(b))}
                //
                // Keyed by the output column, the same key `group_expr_columns`
                // is built from, so a predicate admitted below cannot miss its
                // replacement. See `replace_cols_by_column` for why the flat
                // name is not enough.
                let mut replace_map = HashMap::with_capacity(agg.group_expr.len());
                for expr in &agg.group_expr {
                    let (relation, name) = expr.qualified_name();
                    replace_map.insert(Column::new(relation, name), unalias(expr));
                }

                let predicates = split_conjunction_owned(filter.predicate);
                let mut keep_predicates = vec![];
                let mut push_predicates = vec![];
                for expr in predicates {
                    let cols = expr.column_refs();
                    // A grand total emits a row even when the predicate empties its input.
                    if !expr.is_volatile()
                        && !emits_on_empty
                        && cols.iter().all(|c| group_expr_columns.contains(c))
                    {
                        push_predicates.push(replace_cols_by_column(expr, &replace_map)?);
                    } else {
                        keep_predicates.push(expr);
                    }
                }

                // If we have a filter to push, we push it down to the input of the aggregate
                let result = if let Some(predicate) = conjunction(push_predicates) {
                    filter.predicate = predicate;
                    filter.input = agg.input;
                    agg.input = Arc::new(LogicalPlan::Filter(filter));
                    Transformed::yes(LogicalPlan::Aggregate(agg))
                } else {
                    Transformed::no(LogicalPlan::Aggregate(agg))
                };

                // If there are any remaining predicates we can't push, add them back as a filter
                result.map_data(|plan| Ok(with_filters(keep_predicates, plan)))
            }
            // Tries to push filters based on the partition key(s) of the window function(s) used.
            // Example:
            //   Before:
            //     Filter: (a > 1) and (b > 1) and (c > 1)
            //      Window: func() PARTITION BY [a] ...
            //   ---
            //   After:
            //     Filter: (b > 1) and (c > 1)
            //      Window: func() PARTITION BY [a] ...
            //        Filter: (a > 1)
            LogicalPlan::Window(mut window) => {
                // Retrieve the set of potential partition keys where we can push filters by.
                // Unlike aggregations, where there is only one statement per SELECT, there can be
                // multiple window functions, each with potentially different partition keys.
                // Therefore, we need to ensure that any potential partition key returned is used in
                // ALL window functions. Otherwise, filters cannot be pushed by through that column.
                // Arrow buffer memory accounting does not affect expression hashing.
                fn extract_partition_keys(func: &WindowFunction) -> HashSet<&Expr> {
                    func.params.partition_by.iter().collect()
                }

                // Arrow buffer memory accounting does not affect expression hashing.
                let potential_partition_keys = window
                    .window_expr
                    .iter()
                    .map(|e| {
                        match e {
                            Expr::WindowFunction(window_func) => {
                                extract_partition_keys(window_func)
                            }
                            Expr::Alias(alias) => {
                                if let Expr::WindowFunction(window_func) =
                                    alias.expr.as_ref()
                                {
                                    extract_partition_keys(window_func)
                                } else {
                                    // window functions expressions are only Expr::WindowFunction
                                    unreachable!()
                                }
                            }
                            _ => {
                                // window functions expressions are only Expr::WindowFunction
                                unreachable!()
                            }
                        }
                    })
                    // performs the set intersection of the partition keys of all window functions,
                    // returning only the common ones
                    .reduce(|a, b| &a & &b)
                    .unwrap_or_default();

                let predicates = split_conjunction_owned(filter.predicate);
                let mut keep_predicates = vec![];
                let mut push_predicates = vec![];
                for expr in predicates {
                    // A volatile predicate has to stay above the window: pushing it
                    // changes which rows the window function sees.
                    if !expr.is_volatile()
                        && reads_only_partition_keys(&expr, &potential_partition_keys)?
                    {
                        push_predicates.push(expr);
                    } else {
                        keep_predicates.push(expr);
                    }
                }

                // Unlike with aggregations, there are no cases where we have to replace, e.g.,
                // `a+b` with Column(a+b). This is because partition expressions are not available
                // as standalone columns to the user: while an aggregation on `a+b` becomes
                // Column(a + b), in a window partition it stays `func() PARTITION BY [a + b] ...`.
                // That is why the predicate is matched against the key expressions themselves and
                // can be pushed unchanged.

                // If we have a filter to push, we push it down to the input of the aggregate
                let result = if let Some(predicate) = conjunction(push_predicates) {
                    filter.predicate = predicate;
                    filter.input = window.input;
                    window.input = Arc::new(LogicalPlan::Filter(filter));
                    Transformed::yes(LogicalPlan::Window(window))
                } else {
                    Transformed::no(LogicalPlan::Window(window))
                };

                // If there are any remaining predicates we can't push, add them back as a filter
                result.map_data(|plan| Ok(with_filters(keep_predicates, plan)))
            }
            LogicalPlan::Join(join) => push_down_join(join, Some(filter.predicate)),
            // Pushes deterministic left-only predicates below the ASOF join and
            // mirrors eligible equality-key predicates to the right input.
            // Example:
            //   Before:
            //     Filter: l.key = 42
            //       AsOfJoin: on=[l.key = r.key]
            //         Left
            //         Right
            //   ---
            //   After:
            //     AsOfJoin: on=[l.key = r.key]
            //       Filter: l.key = 42
            //         Left
            //       Filter: r.key = 42
            //         Right
            LogicalPlan::AsOfJoin(mut join) => {
                // ASOF emits exactly one output row per left row without
                // changing left values, so deterministic left-only predicates
                // can run before matching. Right or mixed predicates must stay
                // above the join because unmatched right fields are NULL-padded.
                let (push_predicates, keep_predicates): (Vec<_>, Vec<_>) =
                    split_conjunction_owned(filter.predicate)
                        .into_iter()
                        .partition(|predicate| {
                            !predicate.is_volatile()
                                && predicate.column_refs().iter().all(|column| {
                                    join.left.schema().is_column_from_schema(column)
                                })
                        });

                // Every matching pair has equal key values, so a deterministic
                // predicate that refers only to left keys also holds for the
                // corresponding right keys. Expression-based join keys are not
                // mirrored because they cannot be replaced column-for-column.
                let key_replacements = join
                    .on
                    .iter()
                    .filter_map(|(left, right)| {
                        Some((left.try_as_col()?, right.try_as_col()?))
                    })
                    .collect::<HashMap<_, _>>();
                let mut right_predicates = Vec::new();
                for predicate in &push_predicates {
                    let columns = predicate.column_refs();
                    if !columns.is_empty()
                        && columns
                            .iter()
                            .all(|column| key_replacements.contains_key(column))
                    {
                        right_predicates
                            .push(replace_col(predicate.clone(), &key_replacements)?);
                    }
                }
                if let Some(predicate) = conjunction(right_predicates) {
                    join.right =
                        Arc::new(LogicalPlan::Filter(Filter::new(predicate, join.right)));
                }

                let result = if let Some(predicate) = conjunction(push_predicates) {
                    filter.predicate = predicate;
                    filter.input = join.left;
                    join.left = Arc::new(LogicalPlan::Filter(filter));
                    Transformed::yes(LogicalPlan::AsOfJoin(join))
                } else {
                    Transformed::no(LogicalPlan::AsOfJoin(join))
                };

                result.map_data(|plan| Ok(with_filters(keep_predicates, plan)))
            }
            LogicalPlan::TableScan(scan) => {
                let pushed = push_down_into_table_scan(
                    &scan,
                    split_conjunction(&filter.predicate).into_iter().enumerate(),
                )?;
                match pushed {
                    Some((scan, exact)) => Ok(Transformed::yes(with_filters(
                        without_exact(split_conjunction_owned(filter.predicate), &exact),
                        LogicalPlan::TableScan(scan),
                    ))),
                    // The filter keeps its predicate as it is. A predicate
                    // rebuilt from its conjuncts can associate differently.
                    None => {
                        filter.input = Arc::new(LogicalPlan::TableScan(scan));
                        Ok(Transformed::new(
                            LogicalPlan::Filter(filter),
                            predicates_changed || reorder_changed,
                            TreeNodeRecursion::Continue,
                        ))
                    }
                }
            }
            LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(cte)) => {
                // The output is the output of the continuation, so the filter
                // moves onto the continuation. The body is shared by every scan
                // of the CTE and is never filtered for one of them.
                let cte = cte.map_continuation(|continuation| {
                    Filter::try_new(filter.predicate, Arc::new(continuation))
                        .map(|filter| Transformed::yes(LogicalPlan::Filter(filter)))
                })?;
                Ok(Transformed::yes(cte.data.into()))
            }
            // A scan reads the shared body, so the filter stays above it.
            scan @ LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(_)) => {
                filter.input = Arc::new(scan);
                Ok(Transformed::no(LogicalPlan::Filter(filter)))
            }
            LogicalPlan::Extension(extension_plan) => {
                // This check prevents the Filter from being removed when the extension node has no children,
                // so we return the original Filter unchanged.
                if extension_plan.node.inputs().is_empty() {
                    filter.input = Arc::new(LogicalPlan::Extension(extension_plan));
                    return Ok(Transformed::new(
                        LogicalPlan::Filter(filter),
                        predicates_changed || reorder_changed,
                        TreeNodeRecursion::Continue,
                    ));
                }
                let prevent_cols =
                    extension_plan.node.prevent_predicate_push_down_columns();

                // determine if we can push any predicates down past the extension node

                // each element is true for push, false to keep
                let predicate_push_or_keep: Vec<bool> =
                    split_conjunction(&filter.predicate)
                        .iter()
                        .map(|expr| !references_any_column(expr, &prevent_cols))
                        .collect();

                // all predicates are kept, no changes needed
                if predicate_push_or_keep.iter().all(|&x| !x) {
                    filter.input = Arc::new(LogicalPlan::Extension(extension_plan));
                    return Ok(Transformed::new(
                        LogicalPlan::Filter(filter),
                        predicates_changed || reorder_changed,
                        TreeNodeRecursion::Continue,
                    ));
                }

                // going to push some predicates down, so split the predicates
                let mut keep_predicates = vec![];
                let mut push_predicates = vec![];
                for (push, expr) in predicate_push_or_keep
                    .into_iter()
                    .zip(split_conjunction_owned(filter.predicate))
                {
                    if !push {
                        keep_predicates.push(expr);
                    } else {
                        push_predicates.push(expr);
                    }
                }

                // Unwrap - push_predicates is not empty, predicate_push_or_keep checked.
                let predicate = conjunction(push_predicates).unwrap();
                let new_children = extension_plan
                    .node
                    .inputs()
                    .into_iter()
                    .map(|child| {
                        LogicalPlan::Filter(Filter::new(
                            predicate.clone(),
                            Arc::new(child.clone()),
                        ))
                    })
                    .collect();

                // extension with new inputs.
                let extension = LogicalPlan::Extension(extension_plan);
                let new_plan =
                    extension.with_new_exprs(extension.expressions(), new_children)?;
                Ok(Transformed::yes(with_filters(keep_predicates, new_plan)))
            }
            child => {
                filter.input = Arc::new(child);
                Ok(Transformed::no(LogicalPlan::Filter(filter)))
            }
        };
        result.map(|mut result| {
            result.transformed |= predicates_changed || reorder_changed;
            result
        })
    }
}

/// Counts the number of [`Expr`] AST nodes in `expr`.
fn expr_node_count(expr: &Expr) -> usize {
    let mut count = 0;
    expr.apply(|_| {
        count += 1;
        Ok(TreeNodeRecursion::Continue)
    })
    .expect("closure never fails");
    count
}

/// Counts how often `predicate` uses each column of `pushable_map`.
fn pushable_column_uses<'a>(
    predicate: &Expr,
    pushable_map: &'a HashMap<Column, &Expr>,
) -> HashMap<&'a Column, usize> {
    let mut uses = HashMap::new();
    predicate
        .apply(|e| {
            if let Expr::Column(c) = e
                && let Some((column, _)) = pushable_map.get_key_value(c)
            {
                *uses.entry(column).or_default() += 1;
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .expect("closure never fails");
    uses
}

/// Splits `predicates` into those that can be inlined below the projection and
/// those that stay above it, using the same rule as the physical
/// `ProjectionExec::gather_filters_for_pushdown`: see
/// [`exceeds_projection_inlining_bloat`]. `kept` are the predicates that stay
/// above the projection for another reason.
fn partition_bloated_predicates<'a>(
    predicates: Vec<Expr>,
    pushable_map: &HashMap<Column, &Expr>,
    kept: impl IntoIterator<Item = &'a Expr>,
) -> (Vec<Expr>, Vec<Expr>) {
    let references = predicates
        .iter()
        .map(|predicate| pushable_column_uses(predicate, pushable_map))
        .collect::<Vec<_>>();
    let kept_columns = kept
        .into_iter()
        .flat_map(|predicate| pushable_column_uses(predicate, pushable_map))
        .map(|(column, _)| column)
        .collect::<HashSet<_>>();
    let exceeds_bloat =
        exceeds_projection_inlining_bloat(&references, &kept_columns, |column| {
            expr_node_count(pushable_map[column])
        });

    let (bloated, pushable): (Vec<_>, Vec<_>) = predicates
        .into_iter()
        .zip(exceeds_bloat)
        .partition(|(_, exceeds_bloat)| *exceeds_bloat);
    (
        pushable
            .into_iter()
            .map(|(predicate, _)| predicate)
            .collect(),
        bloated
            .into_iter()
            .map(|(predicate, _)| predicate)
            .collect(),
    )
}

fn contains_subquery_or_outer_ref(expr: &Expr) -> bool {
    expr.exists(|e| {
        Ok(matches!(
            e,
            Expr::Exists(_)
                | Expr::InSubquery(_)
                | Expr::SetComparison(_)
                | Expr::ScalarSubquery(_)
                | Expr::OuterReferenceColumn(_, _)
        ))
    })
    .unwrap_or(false)
}

/// Splits `projection` around `split_predicates` when unreferenced computed
/// expressions exist, so filter-referenced expressions run once below the
/// filter and unreferenced expressions run only on surviving rows.
///
/// Returns `Ok(Some(plan))` when split, or `Ok(None)` when splitting would be
/// a no-op or unsafe (in which case the caller keeps `split_predicates` above
/// `projection`).
fn try_split_projection(
    split_predicates: &[Expr],
    projection: &Projection,
) -> Result<Option<LogicalPlan>> {
    let mut referenced_indices: HashSet<usize> = HashSet::new();
    for pred in split_predicates {
        let mut cols = HashSet::new();
        expr_to_columns(pred, &mut cols)?;
        for c in cols {
            if let Ok(idx) = projection.schema.index_of_column(&c) {
                referenced_indices.insert(idx);
            }
        }
    }

    // Only split when at least one unreferenced output computes a non-column
    // expression. Splitting purely pass-through columns creates a no-op upper
    // projection and would loop on subsequent optimizer passes.
    let has_unreferenced_computed =
        projection.expr.iter().enumerate().any(|(i, expr)| {
            !referenced_indices.contains(&i) && !matches!(unalias(expr), Expr::Column(_))
        });
    if !has_unreferenced_computed {
        return Ok(None);
    }

    // Skip splitting if any unreferenced expression contains subqueries or
    // outer references that cannot be tracked via `expr_to_columns`.
    if projection.expr.iter().enumerate().any(|(i, expr)| {
        !referenced_indices.contains(&i) && contains_subquery_or_outer_ref(expr)
    }) {
        return Ok(None);
    }

    let input_schema = projection.input.schema();
    let mut lower_exprs = Vec::new();
    let mut lower_passthrough_cols: HashSet<Column> = HashSet::new();
    let mut lower_field_names: HashSet<String> = HashSet::new();

    for (i, expr) in projection.expr.iter().enumerate() {
        if referenced_indices.contains(&i) {
            lower_exprs.push(expr.clone());
            lower_field_names.insert(projection.schema.field(i).name().clone());
            if let Expr::Column(c) = expr
                && let Ok((q, f)) = input_schema.qualified_field_from_column(c)
            {
                lower_passthrough_cols.insert(Column::new(q.cloned(), f.name()));
            }
        }
    }

    let mut needed_passthroughs: IndexSet<Column> = IndexSet::new();
    for (i, expr) in projection.expr.iter().enumerate() {
        if !referenced_indices.contains(&i) {
            let mut cols = HashSet::new();
            expr_to_columns(expr, &mut cols)?;
            let mut sorted_cols: Vec<Column> = cols.into_iter().collect();
            sorted_cols.sort();
            for c in sorted_cols {
                let Ok((q, f)) = input_schema.qualified_field_from_column(&c) else {
                    return Ok(None);
                };
                needed_passthroughs.insert(Column::new(q.cloned(), f.name()));
            }
        }
    }

    for c in needed_passthroughs {
        if lower_passthrough_cols.contains(&c) {
            continue;
        }
        if lower_field_names.contains(&c.name) {
            // An expression computed in the lower projection shadows this input
            // column's unqualified name; fall back to keeping the filter above.
            return Ok(None);
        }
        lower_field_names.insert(c.name.clone());
        lower_passthrough_cols.insert(c.clone());
        lower_exprs.push(Expr::Column(c));
    }

    let Ok(lower_proj) = Projection::try_new(lower_exprs, Arc::clone(&projection.input))
    else {
        return Ok(None);
    };

    let Some(split_predicate) = conjunction(split_predicates.iter().cloned()) else {
        return Ok(None);
    };
    let Ok(split_filter) = Filter::try_new(
        split_predicate,
        Arc::new(LogicalPlan::Projection(lower_proj)),
    ) else {
        return Ok(None);
    };

    let upper_exprs: Vec<Expr> = projection
        .expr
        .iter()
        .enumerate()
        .map(|(i, expr)| {
            if referenced_indices.contains(&i) {
                let (qualifier, field) = projection.schema.qualified_field(i);
                Expr::Column(Column::new(qualifier.cloned(), field.name()))
            } else {
                expr.clone()
            }
        })
        .collect();

    let Ok(upper_proj) =
        Projection::try_new(upper_exprs, Arc::new(LogicalPlan::Filter(split_filter)))
    else {
        return Ok(None);
    };

    if upper_proj.schema != projection.schema {
        return Ok(None);
    }

    Ok(Some(LogicalPlan::Projection(upper_proj)))
}

/// Attempts to push `predicate` into a `FilterExec` below `projection
///
/// # Returns
/// (plan, remaining_predicate)
///
/// `plan` is a LogicalPlan for `projection` with possibly a new FilterExec below it.
/// `remaining_predicate` is any part of the predicate that could not be pushed down
///
/// # Args
/// - predicates: Split predicates like `[foo=5, bar=6]`
/// - projection: The target projection plan to push down the predicates
///
/// # Example
///
/// Pushing a predicate like `foo=5 AND bar=6` with an input plan like this:
///
/// ```text
/// Projection(foo, c+d as bar)
/// ```
///
/// Might result in returning `remaining_predicate` of `bar=6` and a plan like
///
/// ```text
/// Projection(foo, c+d as bar)
///  Filter(foo=5)
///   ...
/// ```
fn rewrite_projection(
    predicates: Vec<Expr>,
    mut projection: Projection,
) -> Result<(Transformed<LogicalPlan>, Vec<Expr>)> {
    // Precedence rule: a filter never moves below a pure extraction projection.
    //
    // `PushDownLeafProjections` moves such a projection below an adjacent
    // filter, so a filter that moved below it is put back above it in the same
    // optimizer pass. The two rules then undo each other on every pass until
    // the pass limit stops them, and the surviving plan is decided by rule
    // order alone. `PushDownFilter` yields here, because the extraction
    // projection is the node the source absorbs: leaving it at the bottom keeps
    // Parquet struct field pruning.
    //
    // See the module documentation of `extract_leaf_expressions` for the
    // full statement of the invariant.
    //
    // The filter node stays above, but a predicate that reads only
    // pass-through columns is still offered to a scan directly below. The
    // filter can reach this position after the pass that created the
    // extraction projection, for example when a rewrite puts a filter on an
    // optimized subtree and optimizes the result again. Without this step the
    // source would never see the predicate.
    if is_pure_extraction_projection(&projection.expr) {
        return push_down_through_extraction_projection_into_scan(predicates, projection);
    }

    // Partition projection expressions into non-pushable vs pushable.
    // Non-pushable expressions are volatile (must not be duplicated) or
    // MoveTowardsLeafNodes (cheap expressions like get_field where re-inlining
    // into a filter causes optimizer instability — ExtractLeafExpressions will
    // undo the push-down, creating an infinite loop that runs until the
    // iteration limit is hit).
    //
    // Keyed by the output column rather than its flat name, for the reason
    // given on `replace_cols_by_column`. `EliminateGroupByConstant` can leave a
    // projection that outputs both `t.a` and `CAST(t.a AS ...)` under that one
    // name.
    let (non_pushable_map, pushable_map): (HashMap<_, _>, HashMap<_, _>) = projection
        .schema
        .iter()
        .zip(projection.expr.iter())
        .map(|((qualifier, field), expr)| {
            (Column::new(qualifier.cloned(), field.name()), unalias(expr))
        })
        .partition(|(_, value)| {
            value.is_volatile()
                || value.placement() == ExpressionPlacement::MoveTowardsLeafNodes
        });

    let mut candidate_predicates = Vec::with_capacity(predicates.len());
    let mut keep_predicates = vec![];
    for expr in predicates {
        if contains_column(&expr, &non_pushable_map) {
            keep_predicates.push(expr);
        } else {
            candidate_predicates.push(expr);
        }
    }

    let (mut push_predicates, bloated) = partition_bloated_predicates(
        candidate_predicates,
        &pushable_map,
        &keep_predicates,
    );
    push_predicates.extend(weaken_bloated_predicates(
        &bloated,
        &projection,
        &pushable_map,
    )?);
    let rewritten = conjunction(push_predicates)
        .map(|expr| replace_cols_by_column(expr, &pushable_map))
        .transpose()?;

    let mut transformed = false;
    if let Some(expr) = rewritten {
        // re-write all filters based on this projection
        // E.g. in `Filter: b\n  Projection: a > 1 as b`, we can swap them, but the filter must be "a > 1"
        projection.input =
            Arc::new(LogicalPlan::Filter(Filter::new(expr, projection.input)));
        transformed = true;
    }

    if !bloated.is_empty() {
        if let Some(split_plan) = try_split_projection(&bloated, &projection)? {
            return Ok((Transformed::yes(split_plan), keep_predicates));
        }
        keep_predicates.extend(bloated);
    }

    let projection = LogicalPlan::Projection(projection);
    let projection = if transformed {
        Transformed::yes(projection)
    } else {
        Transformed::no(projection)
    };

    Ok((projection, keep_predicates))
}

/// Offers the indexed `candidates` to the source of `scan`.
///
/// Returns the scan with every accepted predicate recorded, and the positions
/// of the predicates the source applies exactly. Returns `None` when nothing
/// changes: the scan has a fetch or a positive skip (both apply after the scan
/// filters), no candidate is eligible, the source accepts no candidate, or no
/// predicate is applied exactly and the scan already records every accepted
/// predicate. The source is not asked in the first two cases.
fn push_down_into_table_scan<'a>(
    scan: &TableScan,
    candidates: impl IntoIterator<Item = (usize, &'a Expr)>,
) -> Result<Option<(TableScan, HashSet<usize>)>> {
    if scan.fetch.is_some() || scan.skip.is_some_and(|n| n > 0) {
        return Ok(None);
    }

    // The result of a scalar subquery is not available until execution, and a
    // volatile predicate must run once per row of the filter.
    let (positions, predicates): (Vec<usize>, Vec<&Expr>) = candidates
        .into_iter()
        .filter(|(_, p)| !p.contains_scalar_subquery() && !p.is_volatile())
        .unzip();
    if predicates.is_empty() {
        return Ok(None);
    }

    let supported = scan.source.supports_filters_pushdown(&predicates)?;
    assert_eq_or_internal_err!(
        predicates.len(),
        supported.len(),
        "Vec returned length: {} from supports_filters_pushdown is not the same size as the filters passed, which length is: {}",
        supported.len(),
        predicates.len()
    );

    let mut exact = HashSet::new();
    let mut accepted = vec![];
    for ((position, predicate), support) in
        positions.into_iter().zip(predicates).zip(supported)
    {
        match support {
            TableProviderFilterPushDown::Exact => {
                exact.insert(position);
                accepted.push(predicate);
            }
            TableProviderFilterPushDown::Inexact => accepted.push(predicate),
            TableProviderFilterPushDown::Unsupported => {}
        }
    }

    if accepted.is_empty() {
        return Ok(None);
    }

    let new_scan_filters: Vec<Expr> = scan
        .filters
        .iter()
        .chain(accepted)
        .unique()
        .cloned()
        .collect();
    if exact.is_empty() && scan.filters == new_scan_filters {
        return Ok(None);
    }

    // The bounds check above makes this succeed. It stays as a backstop.
    Ok(scan
        .clone()
        .try_with_filters(new_scan_filters)
        .ok()
        .map(|scan| (scan, exact)))
}

/// Returns the predicates whose position is not in `exact`, in their order.
fn without_exact(predicates: Vec<Expr>, exact: &HashSet<usize>) -> Vec<Expr> {
    predicates
        .into_iter()
        .enumerate()
        .filter(|(i, _)| !exact.contains(i))
        .map(|(_, p)| p)
        .collect()
}

/// Offers the predicates that read only pass-through columns of a pure
/// extraction projection to the scan directly below it.
///
/// The projection and the filter keep their order, so `PushDownLeafProjections`
/// has nothing to undo. The scan records each predicate its source accepts. A
/// predicate the source applies exactly is removed from the returned
/// predicates, which the caller keeps above the projection. A second call adds
/// no scan filter that is already present, so the plan is a fixed point.
fn push_down_through_extraction_projection_into_scan(
    predicates: Vec<Expr>,
    mut projection: Projection,
) -> Result<(Transformed<LogicalPlan>, Vec<Expr>)> {
    let LogicalPlan::TableScan(scan) = projection.input.as_ref() else {
        return Ok((
            Transformed::no(LogicalPlan::Projection(projection)),
            predicates,
        ));
    };

    // A pass-through column has the same name above and below the projection,
    // so a predicate that reads only such columns needs no rewrite.
    let pass_through: HashSet<&Column> = projection
        .expr
        .iter()
        .filter_map(Expr::try_as_col)
        .collect();
    let reads_only_pass_through = |predicate: &Expr| {
        predicate
            .column_refs()
            .iter()
            .all(|column| pass_through.contains(column))
    };

    let Some((scan, exact)) = push_down_into_table_scan(
        scan,
        predicates
            .iter()
            .enumerate()
            .filter(|(_, predicate)| reads_only_pass_through(predicate)),
    )?
    else {
        return Ok((
            Transformed::no(LogicalPlan::Projection(projection)),
            predicates,
        ));
    };

    // The predicates the scan does not apply exactly stay above the
    // projection, in the order that `reorder_predicates` chose by cost.
    let keep_predicates = without_exact(predicates, &exact);
    projection.input = Arc::new(LogicalPlan::TableScan(scan));
    Ok((
        Transformed::yes(LogicalPlan::Projection(projection)),
        keep_predicates,
    ))
}

/// Creates a new LogicalPlan::Filter node.
///
/// Deprecated: use [`Filter::try_new`] directly.
#[deprecated(since = "55.0.0", note = "Use `Filter::try_new` instead")]
pub fn make_filter(predicate: Expr, input: Arc<LogicalPlan>) -> Result<LogicalPlan> {
    Filter::try_new(predicate, input).map(LogicalPlan::Filter)
}

impl PushDownFilter {
    #[expect(missing_docs)]
    pub fn new() -> Self {
        Self {}
    }
}

fn with_debug_timing<T, F>(label: &'static str, f: F) -> Result<T>
where
    F: FnOnce() -> Result<T>,
{
    if !log_enabled!(Level::Debug) {
        return f();
    }
    let start = Instant::now();
    let result = f();
    debug!(
        "push_down_filter_timing: section={label}, elapsed_us={}",
        start.elapsed().as_micros()
    );
    result
}

/// replaces columns by its name on the projection.
pub fn replace_cols_by_name(
    e: Expr,
    replace_map: &HashMap<String, impl AsRef<Expr>>,
) -> Result<Expr> {
    e.transform_up(|expr| {
        if let Expr::Column(c) = &expr
            && let Some(new_expr) = replace_map.get(&c.flat_name())
        {
            Ok(Transformed::yes(new_expr.as_ref().clone()))
        } else {
            Ok(Transformed::no(expr))
        }
    })
    .data()
}

/// Replaces column references by the expression the node below computes for
/// that column.
///
/// Keyed by [`Column`] rather than by its flat name, because a qualified column
/// `t.a` and an unqualified field named `t.a` are different columns that share a
/// flat name, and a node can output both.
pub(crate) fn replace_cols_by_column(
    e: Expr,
    replace_map: &HashMap<Column, impl AsRef<Expr>>,
) -> Result<Expr> {
    e.transform_up(|expr| {
        if let Expr::Column(c) = &expr
            && let Some(new_expr) = replace_map.get(c)
        {
            Ok(Transformed::yes(new_expr.as_ref().clone()))
        } else {
            Ok(Transformed::no(expr))
        }
    })
    .data()
}

/// Unalias expression reference.
pub(crate) fn unalias(expr: &Expr) -> &Expr {
    if let Expr::Alias(alias) = expr {
        unalias(&alias.expr)
    } else {
        expr
    }
}

/// check whether the expression uses the columns in `check_map`.
fn contains_column<T>(e: &Expr, check_map: &HashMap<Column, T>) -> bool {
    e.exists(|expr| Ok(matches!(expr, Expr::Column(c) if check_map.contains_key(c))))
        .unwrap()
}

fn with_filters(predicates: Vec<Expr>, plan: LogicalPlan) -> LogicalPlan {
    if let Some(predicate) = conjunction(predicates) {
        LogicalPlan::Filter(Filter::new(predicate, Arc::new(plan)))
    } else {
        plan
    }
}

/// Can `expr` be evaluated below a window with these `PARTITION BY` keys?
///
/// A predicate that reads only the partition keys is constant within each
/// partition, so filtering before the window drops whole partitions and leaves
/// the surviving rows' window values unchanged. "Reads only the keys" is checked
/// structurally: every column reference must sit inside a subtree that is equal
/// to one of the keys. Given `PARTITION BY a, b + c`:
///
/// * `a < 5`, `b + c = 4` and `(b + c) + 1 > 10` can be pushed down
/// * `d < 5` and `b < 5` cannot (`b` on its own is not a key), and neither can
///   `c + b = 4` (the match is structural, `c + b` is not `b + c`)
///
/// A predicate containing a subquery is never pushed: what the subquery reads is
/// not visible from the expression tree.
fn reads_only_partition_keys(
    expr: &Expr,
    partition_keys: &HashSet<&Expr>,
) -> Result<bool> {
    let mut reads_something_else = false;
    expr.apply(|node| {
        Ok(if partition_keys.contains(&node) {
            // the whole key was matched, so whatever it reads is accounted for
            TreeNodeRecursion::Jump
        } else if reads_beyond_this_node(node) {
            reads_something_else = true;
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    })?;
    Ok(!reads_something_else)
}

/// Does this node read data that walking its children cannot account for? A
/// column reads itself; a subquery reads whatever its plan reads, which
/// `Expr::apply` does not visit.
fn reads_beyond_this_node(node: &Expr) -> bool {
    matches!(
        node,
        Expr::Column(_)
            | Expr::OuterReferenceColumn(..)
            | Expr::ScalarSubquery(_)
            | Expr::Exists(_)
            | Expr::InSubquery(_)
            | Expr::SetComparison(_)
    )
}

fn expr_columns(exprs: &[Expr]) -> HashSet<Column> {
    exprs
        .iter()
        .map(|expr| {
            let (relation, name) = expr.qualified_name();
            Column::new(relation, name)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use datafusion_expr_common::projection_inlining::MAX_PROJECTION_INLINING_BLOAT;
    use std::cmp::Ordering;
    use std::fmt::{Debug, Formatter};
    use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

    use arrow::datatypes::{Field, Metadata, Schema, SchemaRef};
    use async_trait::async_trait;

    use datafusion_common::{DFSchemaRef, DataFusionError, ScalarValue, Spans};
    use datafusion_expr::expr::{ScalarFunction, SetComparison, SetQuantifier};
    use datafusion_expr::logical_plan::table_scan;
    use datafusion_expr::{
        ColumnarValue, ExprFunctionExt, Extension, LogicalPlanBuilder,
        ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Subquery, TableScan,
        TableSource, TableType, UserDefinedLogicalNodeCore, Volatility,
        WindowFunctionDefinition, col, exists, in_list, in_subquery, lit, out_ref_col,
    };

    use crate::OptimizerContext;
    use crate::assert_optimized_plan_eq_snapshot;
    use crate::optimizer::Optimizer;
    use crate::simplify_expressions::SimplifyExpressions;
    use crate::test::udfs::leaf_udf_expr;
    use crate::test::*;
    use datafusion_expr::test::function_stub::{count, sum};
    use insta::assert_snapshot;

    use super::*;

    fn observe(_plan: &LogicalPlan, _rule: &dyn OptimizerRule) {}

    macro_rules! assert_optimized_plan_equal {
        (
            $plan:expr,
            @ $expected:literal $(,)?
        ) => {{
            let optimizer_ctx = OptimizerContext::new().with_max_passes(1);
            let rules: Vec<Arc<dyn crate::OptimizerRule + Send + Sync>> = vec![Arc::new(PushDownFilter::new())];
            assert_optimized_plan_eq_snapshot!(
                optimizer_ctx,
                rules,
                $plan,
                @ $expected,
            )
        }};
    }

    macro_rules! assert_optimized_plan_eq_with_rewrite_predicate {
        (
            $plan:expr,
            @ $expected:literal $(,)?
        ) => {{
            let optimizer = Optimizer::with_rules(vec![
                Arc::new(SimplifyExpressions::new()),
                Arc::new(PushDownFilter::new()),
            ]);
            let optimized_plan = optimizer.optimize($plan, &OptimizerContext::new(), observe)?;
            assert_snapshot!(optimized_plan, @ $expected);
            Ok::<(), DataFusionError>(())
        }};
    }

    /// For testing that we don't return [Transformed::yes] when not necessary,
    /// as it triggers rebuilding parent plan nodes.
    macro_rules! assert_plan_not_transformed {
        ($plan:expr) => {{
            let transformed = PushDownFilter::new()
                .rewrite($plan, &OptimizerContext::new())
                .expect("failed to optimize plan");
            assert!(!transformed.transformed);
        }};
    }

    #[test]
    fn filter_before_projection() -> Result<()> {
        let table_scan = test_table_scan()?;
        let plan = LogicalPlanBuilder::from(table_scan)
            .project(vec![col("a"), col("b")])?
            .filter(col("a").eq(lit(1i64)))?
            .build()?;
        // filter is before projection
        assert_optimized_plan_equal!(
            plan,
            @r"
        Projection: test.a, test.b
          TableScan: test, full_filters=[test.a = Int64(1)]
        "
        )
    }

    #[test]
    fn filter_after_limit() -> Result<()> {
        let table_scan = test_table_scan()?;
        let plan = LogicalPlanBuilder::from(table_scan)
            .project(vec![col("a"), col("b")])?
            .limit(0, Some(10))?
            .filter(col("a").eq(lit(1i64)))?
            .build()?;
        // filter is before single projection
        assert_optimized_plan_equal!(
            plan,
            @r"
        Filter: test.a = Int64(1)
          Limit: skip=0, fetch=10
            Projection: test.a, test.b
              TableScan: test
        "
        )
    }

    #[test]
    fn filter_no_columns() -> Result<()> {
        let table_scan = test_table_scan()?;
        let plan = LogicalPlanBuilder::from(table_scan)
            .filter(lit(0i64).eq(lit(1i64)))?
            .build()?;
        assert_optimized_plan_equal!(
            plan,
            @"TableScan: test, full_filters=[Int64(0) = Int64(1)]"
        )
    }

    #[test]
    fn filter_jump_2_plans() -> Result<()> {
        let table_scan = test_table_scan()?;
        let plan = LogicalPlanBuilder::from(table_scan)
            .project(vec![col("a"), col("b"), col("c")])?
            .project(vec![col("c"), col("b")])?
            .filter(col("a").eq(lit(1i64)))?
            .build()?;
        // filter is before double projection
        assert_optimized_plan_equal!(
            plan,
            @r"
        Projection: test.c, test.b
          Projection: test.a, test.b, test.c
            TableScan: test, full_filters=[test.a = Int64(1)]
        "
        )
    }

    #[test]
    fn filter_move_agg() -> Result<()> {
        let table_scan = test_table_scan()?;
        let plan = LogicalPlanBuilder::from(table_scan)
            .aggregate(vec![col("a")], vec![sum(col("b")).alias("total_salary")])?
            .filter(col("a").gt(lit(10i64)))?
            .build()?;
        // filter of key aggregation is commutative
        assert_optimized_plan_equal!(
            plan,
            @r"
        Aggregate: groupBy=[[test.a]], aggr=[[sum(test.b) AS total_salary]]
          TableScan: test, full_filters=[test.a > Int64(10)]
        "
        )
    }

    /// verifies that filters with unusual column names are pushed down through aggregate operators
    #[test]
    fn filter_move_agg_special() -> Result<()> {
        let schema = Schema::new(vec![
            Field::new("$a", DataType::UInt32, false),
            Field::new("$b", DataType::UInt32, false),
            Field::new("$c", DataType::UInt32, false),
        ]);
        let table_scan = table_scan(Some("test"), &schema, None)?.build()?;

        let plan = LogicalPlanBuilder::from(table_scan)
            .aggregate(vec![col("$a")], vec![sum(col("$b")).alias("total_salary")])?
            .filter(col("$a").gt(lit(10i64)))?
            .build()?;
        // filter of key aggregation is commutative
        assert_optimized_plan_equal!(
            plan,
            @r"
        Aggregate: groupBy=[[test.$a]], aggr=[[sum(test.$b) AS total_salary]]
          TableScan: test, full_filters=[test.$a > Int64(10)]
        "
        )
    }

    #[test]
    fn filter_complex_group_by() -> Result<()> {
        let table_scan = test_table_scan()?;
        let plan = LogicalPlanBuilder::from(table_scan)
            .aggregate(vec![add(col("b"), col("a"))], vec![sum(col("a")), col("b")])?
            .filter(col("b").gt(lit(10i64)))?
            .build()?;
        assert_optimized_plan_equal!(
            plan,
            @r"
        Filter: test.b > Int64(10)
          Aggregate: groupBy=[[test.b + test.a]], aggr=[[sum(test.a), test.b]]
            TableScan: test
        "
        )
    }

    #[test]
    fn push_agg_need_replace_expr() -> Result<()> {
        let plan = LogicalPlanBuilder::from(test_table_scan()?)
            .aggregate(vec![add(col("b"), col("a"))], vec![sum(col("a")), col("b")])?
            .filter(col("test.b + test.a").gt(lit(10i64)))?
            .build()?;
        assert_optimized_plan_equal!(
            plan,
            @r"
        Aggregate: groupBy=[[test.b + test.a]], aggr=[[sum(test.a), test.b]]
          TableScan: test, full_filters=[test.b + test.a > Int64(10)]
        "
        )
    }

    #[test]
    fn filter_keep_agg() -> Result<()> {
        let table_scan = test_table_scan()?;
        let plan = LogicalPlanBuilder::from(table_scan)
            .aggregate(vec![col("a")], vec![sum(col("b")).alias("b")])?
            .filter(col("b").gt(lit(10i64)))?
            .build()?;
        assert_plan_not_transformed!(plan.clone());

        // filter of aggregate is after aggregation since they are non-commutative
        assert_optimized_plan_equal!(
            plan,
            @r"
        Filter: b > Int64(10)
          Aggregate: groupBy=[[test.a]], aggr=[[sum(test.b) AS b]]
            TableScan: test
        "
        )
    }

    /// verifies that when partitioning by 'a' and 'b', and filtering by 'b', 'b' is pushed
    #[test]
    fn filter_move_window() -> Result<()> {
        let table_scan = test_table_scan()?;

        let window = Expr::from(WindowFunction::new(
            WindowFunctionDefinition::WindowUDF(
                datafusion_functions_window::rank::rank_udwf(),
            ),
            vec![],
        ))
        .partition_by(vec![col("a"), col("b")])
        .order_by(vec![col("c").sort(true, true)])
        .build()
        .unwrap();

        let plan = LogicalPlanBuilder::from(table_scan)
            .window(vec![window])?
            .filter(col("b").gt(lit(10i64)))?
            .build()?;

        assert_optimized_plan_equal!(
            plan,
            @r"
        WindowAggr: windowExpr=[[rank() PARTITION BY [test.a, test.b] ORDER BY [test.c ASC NULLS FIRST] ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]]
          TableScan: test, full_filters=[test.b > Int64(10)]
        "
        )
    }

    /// verifies that filters with unusual identifier names are pushed down through window functions
    #[test]
    fn filter_window_special_identifier() -> Result<()> {
        let schema = Schema::new(vec![
            Field::new("$a", DataType::UInt32, false),
            Field::new("$b", DataType::UInt32, false),
            Field::new("$c", DataType::UInt32, false),
        ]);
        let table_scan = table_scan(Some("test"), &schema, None)?.build()?;

        let window = Expr::from(WindowFunction::new(
            WindowFunctionDefinition::WindowUDF(
                datafusion_functions_window::rank::rank_udwf(),
            ),
            vec![],
        ))
        .partition_by(vec![col("$a"), col("$b")])
        .order_by(vec![col("$c").sort(true, true)])
        .build()
        .unwrap();

        let plan = LogicalPlanBuilder::from(table_scan)
            .window(vec![window])?
            .filter(col("$b").gt(lit(10i64)))?
            .build()?;

        assert_optimized_plan_equal!(
            plan,
            @r"
        WindowAggr: windowExpr=[[rank() PARTITION BY [test.$a, test.$b] ORDER BY [test.$c ASC NULLS FIRST] ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]]
          TableScan: test, full_filters=[test.$b > Int64(10)]
        "
        )
    }

    /// verifies that when partitioning by 'a' and 'b', and filtering by 'a' and 'b', both 'a' and
    /// 'b' are pushed
    #[test]
    fn filter_move_complex_window() -> Result<()> {
        let table_scan = test_table_scan()?;

        let window = Expr::from(WindowFunction::new(
            WindowFunctionDefinition::WindowUDF(
                datafusion_functions_window::rank::rank_udwf(),
            ),
            vec![],
        ))
        .partition_by(vec![col("a"), col("b")])
        .order_by(vec![col("c").sort(true, true)])
        .build()
        .unwrap();

        let plan = LogicalPlanBuilder::from(table_scan)
            .window(vec![window])?
            .filter(and(col("a").gt(lit(10i64)), col("b").eq(lit(1i64))))?
            .build()?;

        assert_optimized_plan_equal!(
            plan,
            @r"
        WindowAggr: windowExpr=[[rank() PARTITION BY [test.a, test.b] ORDER BY [test.c ASC NULLS FIRST] ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]]
          TableScan: test, full_filters=[test.a > Int64(10), test.b = Int64(1)]
        "
        )
    }

    /// verifies that when partitioning by 'a' and filtering by 'a' and 'b', only 'a' is pushed
    #[test]
    fn filter_move_partial_window() -> Result<()> {
        let table_scan = test_table_scan()?;

        let window = Expr::from(WindowFunction::new(
            WindowFunctionDefinition::WindowUDF(
                datafusion_functions_window::rank::rank_udwf(),
            ),
            vec![],
        ))
        .partition_by(vec![col("a")])
        .order_by(vec![col("c").sort(true, true)])
        .build()
        .unwrap();

        let plan = LogicalPlanBuilder::from(table_scan)
            .window(vec![window])?
            .filter(and(col("a").gt(lit(10i64)), col("b").eq(lit(1i64))))?
            .build()?;

        assert_optimized_plan_equal!(
            plan,
            @r"
        Filter: test.b = Int64(1)
          WindowAggr: windowExpr=[[rank() PARTITION BY [test.a] ORDER BY [test.c ASC NULLS FIRST] ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]]
            TableScan: test, full_filters=[test.a > Int64(10)]
        "
        )
    }

    /// verifies that a filter on an expression partition key is pushed; the
    /// remaining shapes (mixed keys, operand order, subqueries, volatile
    /// predicates, several windows) are covered in
    /// `push_down_filter_regression.slt`
    #[test]
    fn filter_expression_move_window() -> Result<()> {
        let table_scan = test_table_scan()?;

        let window = Expr::from(WindowFunction::new(
            WindowFunctionDefinition::WindowUDF(
                datafusion_functions_window::rank::rank_udwf(),
            ),
            vec![],
        ))
        .partition_by(vec![add(col("a"), col("b"))]) // PARTITION BY a + b
        .order_by(vec![col("c").sort(true, true)])
        .build()
        .unwrap();

        let plan = LogicalPlanBuilder::from(table_scan)
            .window(vec![window])?
            .filter(add(col("a"), col("b")).gt(lit(10i64)))? // a + b > 10
            .build()?;

        assert_optimized_plan_equal!(
            plan,
            @r"
        WindowAggr: windowExpr=[[rank() PARTITION BY [test.a + test.b] ORDER BY [test.c ASC NULLS FIRST] ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]]
          TableScan: test, full_filters=[test.a + test.b > Int64(10)]
        "
        )
    }

    /// verifies that when we use multiple window functions with a common partition key, the filter
    /// on that key is pushed
    #[test]
    fn filter_multiple_windows_common_partitions() -> Result<()> {
        let table_scan = test_table_scan()?;

        let window1 = Expr::from(WindowFunction::new(
            WindowFunctionDefinition::WindowUDF(
                datafusion_functions_window::rank::rank_udwf(),
            ),
            vec![],
        ))
        .partition_by(vec![col("a")])
        .order_by(vec![col("c").sort(true, true)])
        .build()
        .unwrap();

        let window2 = Expr::from(WindowFunction::new(
            WindowFunctionDefinition::WindowUDF(
                datafusion_functions_window::rank::rank_udwf(),
            ),
            vec![],
        ))
        .partition_by(vec![col("b"), col("a")])
        .order_by(vec![col("c").sort(true, true)])
        .build()
        .unwrap();

        let plan = LogicalPlanBuilder::from(table_scan)
            .window(vec![window1, window2])?
            .filter(col("a").gt(lit(10i64)))? // a appears in both window functions
            .build()?;

        assert_optimized_plan_equal!(
            plan,
            @r"
        WindowAggr: windowExpr=[[rank() PARTITION BY [test.a] ORDER BY [test.c ASC NULLS FIRST] ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW, rank() PARTITION BY [test.b, test.a] ORDER BY [test.c ASC NULLS FIRST] ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]]
          TableScan: test, full_filters=[test.a > Int64(10)]
        "
        )
    }

    /// verifies that when we use multiple window functions with different partitions keys, the
    /// filter cannot be pushed
    #[test]
    fn filter_multiple_windows_disjoint_partitions() -> Result<()> {
        let table_scan = test_table_scan()?;

        let window1 = Expr::from(WindowFunction::new(
            WindowFunctionDefinition::WindowUDF(
                datafusion_functions_window::rank::rank_udwf(),
            ),
            vec![],
        ))
        .partition_by(vec![col("a")])
        .order_by(vec![col("c").sort(true, true)])
        .build()
        .unwrap();

        let window2 = Expr::from(WindowFunction::new(
            WindowFunctionDefinition::WindowUDF(
                datafusion_functions_window::rank::rank_udwf(),
            ),
            vec![],
        ))
        .partition_by(vec![col("b"), col("a")])
        .order_by(vec![col("c").sort(true, true)])
        .build()
        .unwrap();

        let plan = LogicalPlanBuilder::from(table_scan)
            .window(vec![window1, window2])?
            .filter(col("b").gt(lit(10i64)))? // b only appears in one window function
            .build()?;

        assert_optimized_plan_equal!(
            plan,
            @r"
        Filter: test.b > Int64(10)
          WindowAggr: windowExpr=[[rank() PARTITION BY [test.a] ORDER BY [test.c ASC NULLS FIRST] ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW, rank() PARTITION BY [test.b, test.a] ORDER BY [test.c ASC NULLS FIRST] ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]]
            TableScan: test
        "
        )
    }

    /// verifies that a filter is pushed to before a projection, the filter expression is correctly re-written
    #[test]
    fn alias() -> Result<()> {
        let table_scan = test_table_scan()?;
        let plan = LogicalPlanBuilder::from(table_scan)
            .project(vec![col("a").alias("b"), col("c")])?
            .filter(col("b").eq(lit(1i64)))?
            .build()?;
        // filter is before projection
        assert_optimized_plan_equal!(
            plan,
            @r"
        Projection: test.a AS b, test.c
          TableScan: test, full_filters=[test.a = Int64(1)]
        "
        )
    }

    fn add(left: Expr, right: Expr) -> Expr {
        Expr::BinaryExpr(BinaryExpr::new(
            Box::new(left),
            Operator::Plus,
            Box::new(right),
        ))
    }

    fn multiply(left: Expr, right: Expr) -> Expr {
        Expr::BinaryExpr(BinaryExpr::new(
            Box::new(left),
            Operator::Multiply,
            Box::new(right),
        ))
    }

    /// verifies that a filter is pushed to before a projection with a complex expression, the filter expression is correctly re-written
    #[test]
    fn complex_expression() -> Result<()> {
        let table_scan = test_table_scan()?;
        let plan = LogicalPlanBuilder::from(table_scan)
            .project(vec![
                add(multiply(col("a"), lit(2)), col("c")).alias("b"),
                col("c"),
            ])?
            .filter(col("b").eq(lit(1i64)))?
            .build()?;

        // not part of the test, just good to know:
        assert_snapshot!(plan,
        @r"
        Filter: b = Int64(1)
          Projection: test.a * Int32(2) + test.c AS b, test.c
            TableScan: test
        ",
        );
        // filter is before projection
        assert_optimized_plan_equal!(
            plan,
            @r"
        Projection: test.a * Int32(2) + test.c AS b, test.c
          TableScan: test, full_filters=[test.a * Int32(2) + test.c = Int64(1)]
        "
        )
    }

    /// verifies that when a filter is pushed to after 2 projections, the filter expression is correctly re-written
    #[test]
    fn complex_plan() -> Result<()> {
        let table_scan = test_table_scan()?;
        let plan = LogicalPlanBuilder::from(table_scan)
            .project(vec![
                add(multiply(col("a"), lit(2)), col("c")).alias("b"),
                col("c"),
            ])?
            // second projection where we rename columns, just to make it difficult
            .project(vec![multiply(col("b"), lit(3)).alias("a"), col("c")])?
            .filter(col("a").eq(lit(1i64)))?
            .build()?;

        // not part of the test, just good to know:
        assert_snapshot!(plan,
        @r"
        Filter: a = Int64(1)
          Projection: b * Int32(3) AS a, test.c
            Projection: test.a * Int32(2) + test.c AS b, test.c
              TableScan: test
        ",
        );
        // filter is before the projections
        assert_optimized_plan_equal!(
            plan,
            @r"
        Projection: b * Int32(3) AS a, test.c
          Projection: test.a * Int32(2) + test.c AS b, test.c
            TableScan: test, full_filters=[(test.a * Int32(2) + test.c) * Int32(3) = Int64(1)]
        "
        )
    }

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct NoopPlan {
        input: Vec<LogicalPlan>,
        schema: DFSchemaRef,
    }

    // Manual implementation needed because of `schema` field. Comparison excludes this field.
    impl PartialOrd for NoopPlan {
        fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
            self.input
                .partial_cmp(&other.input)
                // TODO (https://github.com/apache/datafusion/issues/17477) avoid recomparing all fields
                .filter(|cmp| *cmp != Ordering::Equal || self == other)
        }
    }

    impl UserDefinedLogicalNodeCore for NoopPlan {
        fn name(&self) -> &str {
            "NoopPlan"
        }

        fn inputs(&self) -> Vec<&LogicalPlan> {
            self.input.iter().collect()
        }

        fn schema(&self) -> &DFSchemaRef {
            &self.schema
        }

        fn expressions(&self) -> Vec<Expr> {
            self.input
                .iter()
                .flat_map(|child| child.expressions())
                .collect()
        }

        fn prevent_predicate_push_down_columns(&self) -> HashSet<String> {
            HashSet::from_iter(vec!["c".to_string()])
        }

        fn fmt_for_explain(&self, f: &mut Formatter) -> std::fmt::Result {
            write!(f, "NoopPlan")
        }

        fn with_exprs_and_inputs(
            &self,
            _exprs: Vec<Expr>,
            inputs: Vec<LogicalPlan>,
        ) -> Result<Self> {
            Ok(Self {
                input: inputs,
                schema: Arc::clone(&self.schema),
            })
        }

        fn supports_limit_pushdown(&self) -> bool {
            false // Disallow limit push-down by default
        }
    }

    #[test]
    fn user_defined_plan_outer_referenced_column() -> Result<()> {
        let table_scan = test_table_scan()?;

        // A subquery correlated on `test.c` — the column `NoopPlan` refuses to
        // have predicates pushed past. The correlation is carried by the
        // subquery's `outer_ref_columns`, not by an `Expr::Column` in the
        // predicate itself.
        let subquery = LogicalPlanBuilder::from(test_table_scan_with_name("sq")?)
            .filter(out_ref_col(DataType::UInt32, "test.c").eq(col("sq.a")))?
            .project(vec![col("sq.a")])?
            .build()?;

        let custom_plan = LogicalPlan::Extension(Extension {
            node: Arc::new(NoopPlan {
                input: vec![table_scan.clone()],
                schema: Arc::clone(table_scan.schema()),
            }),
        });
        let plan = LogicalPlanBuilder::from(custom_plan)
            .filter(exists(Arc::new(subquery)))?
            .build()?;

        // The predicate depends on `test.c`, so it must stay above NoopPlan.
        assert_optimized_plan_equal!(
            plan,
            @r"
        Filter: EXISTS (<subquery>)
          Subquery:
            Projection: sq.a
              TableScan: sq, full_filters=[outer_ref(test.c) = sq.a]
          NoopPlan
            TableScan: test
        "
        )
    }

    #[test]
    fn user_defined_plan_outer_referenced_column_set_comparison() -> Result<()> {
        let table_scan = test_table_scan()?;

        // `test.a > ANY (SELECT sq.a FROM sq WHERE test.c = sq.a)`: the
        // comparison expression names only `test.a`, so the dependency on
        // `test.c` exists solely in the subquery's `outer_ref_columns`.
        let subquery = LogicalPlanBuilder::from(test_table_scan_with_name("sq")?)
            .filter(out_ref_col(DataType::UInt32, "test.c").eq(col("sq.a")))?
            .project(vec![col("sq.a")])?
            .build()?;
        let outer_ref_columns = subquery.all_out_ref_exprs();
        let set_comparison = Expr::SetComparison(SetComparison::new(
            Box::new(col("test.a")),
            Subquery {
                subquery: Arc::new(subquery),
                outer_ref_columns,
                spans: Spans::new(),
            },
            Operator::Gt,
            SetQuantifier::Any,
        ));

        let custom_plan = LogicalPlan::Extension(Extension {
            node: Arc::new(NoopPlan {
                input: vec![table_scan.clone()],
                schema: Arc::clone(table_scan.schema()),
            }),
        });
        let plan = LogicalPlanBuilder::from(custom_plan)
            .filter(set_comparison)?
            .build()?;

        // The predicate depends on `test.c`, so it must stay above NoopPlan.
        assert_optimized_plan_equal!(
            plan,
            @r"
        Filter: test.a > ANY (<subquery>)
          Subquery:
            Projection: sq.a
              TableScan: sq, full_filters=[outer_ref(test.c) = sq.a]
          NoopPlan
            TableScan: test
        "
        )
    }

    #[test]
    fn user_defined_plan() -> Result<()> {
        let table_scan = test_table_scan()?;

        let custom_plan = LogicalPlan::Extension(Extension {
            node: Arc::new(NoopPlan {
                input: vec![table_scan.clone()],
                schema: Arc::clone(table_scan.schema()),
            }),
        });
        let plan = LogicalPlanBuilder::from(custom_plan)
            .filter(col("a").eq(lit(1i64)))?
            .build()?;

        // Push filter below NoopPlan
        assert_optimized_plan_equal!(
            plan,
            @r"
        NoopPlan
          TableScan: test, full_filters=[test.a = Int64(1)]
        "
        )?;

        let custom_plan = LogicalPlan::Extension(Extension {
            node: Arc::new(NoopPlan {
                input: vec![table_scan.clone()],
                schema: Arc::clone(table_scan.schema()),
            }),
        });
        let plan = LogicalPlanBuilder::from(custom_plan)
            .filter(col("a").eq(lit(1i64)).and(col("c").eq(lit(2i64))))?
            .build()?;

        // Push only predicate on `a` below NoopPlan
        assert_optimized_plan_equal!(
            plan,
            @r"
        Filter: test.c = Int64(2)
          NoopPlan
            TableScan: test, full_filters=[test.a = Int64(1)]
        "
        )?;

        let custom_plan = LogicalPlan::Extension(Extension {
            node: Arc::new(NoopPlan {
                input: vec![table_scan.clone(), table_scan.clone()],
                schema: Arc::clone(table_scan.schema()),
            }),
        });
        let plan = LogicalPlanBuilder::from(custom_plan)
            .filter(col("a").eq(lit(1i64)))?
            .build()?;

        // Push filter below NoopPlan for each child branch
        assert_optimized_plan_equal!(
            plan,
            @r"
        NoopPlan
          TableScan: test, full_filters=[test.a = Int64(1)]
          TableScan: test, full_filters=[test.a = Int64(1)]
        "
        )?;

        let custom_plan = LogicalPlan::Extension(Extension {
            node: Arc::new(NoopPlan {
                input: vec![table_scan.clone(), table_scan.clone()],
                schema: Arc::clone(table_scan.schema()),
            }),
        });
        let plan = LogicalPlanBuilder::from(custom_plan)
            .filter(col("a").eq(lit(1i64)).and(col("c").eq(lit(2i64))))?
            .build()?;

        // Push only predicate on `a` below NoopPlan
        assert_optimized_plan_equal!(
            plan,
            @r"
        Filter: test.c = Int64(2)
          NoopPlan
            TableScan: test, full_filters=[test.a = Int64(1)]
            TableScan: test, full_filters=[test.a = Int64(1)]
        "
        )
    }

    /// verifies that when two filters apply after an aggregation that only allows one to be pushed, one is pushed
    /// and the other not.
    #[test]
    fn multi_filter() -> Result<()> {
        // the aggregation allows one filter to pass (b), and the other one to not pass (sum(c))
        let table_scan = test_table_scan()?;
        let plan = LogicalPlanBuilder::from(table_scan)
            .project(vec![col("a").alias("b"), col("c")])?
            .aggregate(vec![col("b")], vec![sum(col("c"))])?
            .filter(col("b").gt(lit(10i64)))?
            .filter(col("sum(test.c)").gt(lit(10i64)))?
            .build()?;

        // not part of the test, just good to know:
        assert_snapshot!(plan,
        @r"
        Filter: sum(test.c) > Int64(10)
          Filter: b > Int64(10)
            Aggregate: groupBy=[[b]], aggr=[[sum(test.c)]]
              Projection: test.a AS b, test.c
                TableScan: test
        ",
        );
        // filter is before the projections
        assert_optimized_plan_equal!(
            plan,
            @r"
        Filter: sum(test.c) > Int64(10)
          Aggregate: groupBy=[[b]], aggr=[[sum(test.c)]]
            Projection: test.a AS b, test.c
              TableScan: test, full_filters=[test.a > Int64(10)]
        "
        )
    }

    /// verifies that when a filter with two predicates is applied after an aggregation that only allows one to be pushed, one is pushed
    /// and the other not.
    #[test]
    fn split_filter() -> Result<()> {
        // the aggregation allows one filter to pass (b), and the other one to not pass (sum(c))
        let table_scan = test_table_scan()?;
        let plan = LogicalPlanBuilder::from(table_scan)
            .project(vec![col("a").alias("b"), col("c")])?
            .aggregate(vec![col("b")], vec![sum(col("c"))])?
            .filter(and(
                col("sum(test.c)").gt(lit(10i64)),
                and(col("b").gt(lit(10i64)), col("sum(test.c)").lt(lit(20i64))),
            ))?
            .build()?;

        // not part of the test, just good to know:
        assert_snapshot!(plan,
        @r"
        Filter: sum(test.c) > Int64(10) AND b > Int64(10) AND sum(test.c) < Int64(20)
          Aggregate: groupBy=[[b]], aggr=[[sum(test.c)]]
            Projection: test.a AS b, test.c
              TableScan: test
        ",
        );
        // filter is before the projections
        assert_optimized_plan_equal!(
            plan,
            @r"
        Filter: sum(test.c) > Int64(10) AND sum(test.c) < Int64(20)
          Aggregate: groupBy=[[b]], aggr=[[sum(test.c)]]
            Projection: test.a AS b, test.c
              TableScan: test, full_filters=[test.a > Int64(10)]
        "
        )
    }

    /// verifies that when two limits are in place, we jump neither
    #[test]
    fn double_limit() -> Result<()> {
        let table_scan = test_table_scan()?;
        let plan = LogicalPlanBuilder::from(table_scan)
            .project(vec![col("a"), col("b")])?
            .limit(0, Some(20))?
            .limit(0, Some(10))?
            .project(vec![col("a"), col("b")])?
            .filter(col("a").eq(lit(1i64)))?
            .build()?;
        // filter does not just any of the limits
        assert_optimized_plan_equal!(
            plan,
            @r"
        Projection: test.a, test.b
          Filter: test.a = Int64(1)
            Limit: skip=0, fetch=10
              Limit: skip=0, fetch=20
                Projection: test.a, test.b
                  TableScan: test
        "
        )
    }

    #[test]
    fn union_all() -> Result<()> {
        let table_scan = test_table_scan()?;
        let table_scan2 = test_table_scan_with_name("test2")?;
        let plan = LogicalPlanBuilder::from(table_scan)
            .union(LogicalPlanBuilder::from(table_scan2).build()?)?
            .filter(col("a").eq(lit(1i64)))?
            .build()?;
        // filter appears below Union
        assert_optimized_plan_equal!(
            plan,
            @r"
        Union
          TableScan: test, full_filters=[test.a = Int64(1)]
          TableScan: test2, full_filters=[test2.a = Int64(1)]
        "
        )
    }

    #[test]
    fn union_all_on_projection() -> Result<()> {
        let table_scan = test_table_scan()?;
        let table = LogicalPlanBuilder::from(table_scan)
            .project(vec![col("a").alias("b")])?
            .alias("test2")?;

        let plan = table
            .clone()
            .union(table.build()?)?
            .filter(col("b").eq(lit(1i64)))?
            .build()?;

        // filter appears below Union
        assert_optimized_plan_equal!(
            plan,
            @r"
        Union
          SubqueryAlias: test2
            Projection: test.a AS b
              TableScan: test, full_filters=[test.a = Int64(1)]
          SubqueryAlias: test2
            Projection: test.a AS b
              TableScan: test, full_filters=[test.a = Int64(1)]
        "
        )
    }

    #[test]
    fn test_union_different_schema() -> Result<()> {
        let left = LogicalPlanBuilder::from(test_table_scan()?)
            .project(vec![col("a"), col("b"), col("c")])?
            .build()?;

        let schema = Schema::new(vec![
            Field::new("d", DataType::UInt32, false),
            Field::new("e", DataType::UInt32, false),
            Field::new("f", DataType::UInt32, false),
        ]);
        let right = table_scan(Some("test1"), &schema, None)?
            .project(vec![col("d"), col("e"), col("f")])?
            .build()?;
        let filter = and(col("test.a").eq(lit(1)), col("test1.d").gt(lit(2)));
        let plan = LogicalPlanBuilder::from(left)
            .cross_join(right)?
            .project(vec![col("test.a"), col("test1.d")])?
            .filter(filter)?
            .build()?;

        assert_optimized_plan_equal!(
            plan,
            @r"
        Projection: test.a, test1.d
          Cross Join:
            Projection: test.a, test.b, test.c
              TableScan: test, full_filters=[test.a = Int32(1)]
            Projection: test1.d, test1.e, test1.f
              TableScan: test1, full_filters=[test1.d > Int32(2)]
        "
        )
    }

    #[test]
    fn test_project_same_name_different_qualifier() -> Result<()> {
        let table_scan = test_table_scan()?;
        let left = LogicalPlanBuilder::from(table_scan)
            .project(vec![col("a"), col("b"), col("c")])?
            .build()?;
        let right_table_scan = test_table_scan_with_name("test1")?;
        let right = LogicalPlanBuilder::from(right_table_scan)
            .project(vec![col("a"), col("b"), col("c")])?
            .build()?;
        let filter = and(col("test.a").eq(lit(1)), col("test1.a").gt(lit(2)));
        let plan = LogicalPlanBuilder::from(left)
            .cross_join(right)?
            .project(vec![col("test.a"), col("test1.a")])?
            .filter(filter)?
            .build()?;

        assert_optimized_plan_equal!(
            plan,
            @r"
        Projection: test.a, test1.a
          Cross Join:
            Projection: test.a, test.b, test.c
              TableScan: test, full_filters=[test.a = Int32(1)]
            Projection: test1.a, test1.b, test1.c
              TableScan: test1, full_filters=[test1.a > Int32(2)]
        "
        )
    }

    /// verifies that filters with the same columns are correctly placed
    #[test]
    fn filter_2_breaks_limits() -> Result<()> {
        let table_scan = test_table_scan()?;
        let plan = LogicalPlanBuilder::from(table_scan)
            .project(vec![col("a")])?
            .filter(col("a").lt_eq(lit(1i64)))?
            .limit(0, Some(1))?
            .project(vec![col("a")])?
            .filter(col("a").gt_eq(lit(1i64)))?
            .build()?;
        // Should be able to move both filters below the projections

        // not part of the test
        assert_snapshot!(plan,
        @r"
        Filter: test.a >= Int64(1)
          Projection: test.a
            Limit: skip=0, fetch=1
              Filter: test.a <= Int64(1)
                Projection: test.a
                  TableScan: test
        ",
        );
        assert_optimized_plan_equal!(
            plan,
            @r"
        Projection: test.a
          Filter: test.a >= Int64(1)
            Limit: skip=0, fetch=1
              Projection: test.a
                TableScan: test, full_filters=[test.a <= Int64(1)]
        "
        )
    }

    /// verifies that filters to be placed on the same depth are ANDed
    #[test]
    fn two_filters_on_same_depth() -> Result<()> {
        let table_scan = test_table_scan()?;
        let plan = LogicalPlanBuilder::from(table_scan)
            .limit(0, Some(1))?
            .filter(col("a").lt_eq(lit(1i64)))?
            .filter(col("a").gt_eq(lit(1i64)))?
            .project(vec![col("a")])?
            .build()?;

        // not part of the test
        assert_snapshot!(plan,
        @r"
        Projection: test.a
          Filter: test.a >= Int64(1)
            Filter: test.a <= Int64(1)
              Limit: skip=0, fetch=1
                TableScan: test
        ",
        );
        assert_optimized_plan_equal!(
            plan,
            @r"
        Projection: test.a
          Filter: test.a <= Int64(1) AND test.a >= Int64(1)
            Limit: skip=0, fetch=1
              TableScan: test
        "
        )
    }

    /// verifies that filters on a plan with user nodes are not lost
    /// (ARROW-10547)
    #[test]
    fn filters_user_defined_node() -> Result<()> {
        let table_scan = test_table_scan()?;
        let plan = LogicalPlanBuilder::from(table_scan)
            .filter(col("a").lt_eq(lit(1i64)))?
            .build()?;

        let plan = user_defined::new(plan);

        // not part of the test
        assert_snapshot!(plan,
        @r"
        TestUserDefined
          Filter: test.a <= Int64(1)
            TableScan: test
        ",
        );
        assert_optimized_plan_equal!(
            plan,
            @r"
        TestUserDefined
          TableScan: test, full_filters=[test.a <= Int64(1)]
        "
        )
    }

    /// post-on-join predicates on a column common to both sides is pushed to both sides
    #[test]
    fn filter_on_join_on_common_independent() -> Result<()> {
        let table_scan = test_table_scan()?;
        let left = LogicalPlanBuilder::from(table_scan).build()?;
        let right_table_scan = test_table_scan_with_name("test2")?;
        let right = LogicalPlanBuilder::from(right_table_scan)
            .project(vec![col("a")])?
            .build()?;
        let plan = LogicalPlanBuilder::from(left)
            .join(
                right,
                JoinType::Inner,
                (vec![Column::from_name("a")], vec![Column::from_name("a")]),
                None,
            )?
            .filter(col("test.a").lt_eq(lit(1i64)))?
            .build()?;

        // not part of the test, just good to know:
        assert_snapshot!(plan,
        @r"
        Filter: test.a <= Int64(1)
          Inner Join: test.a = test2.a
            TableScan: test
            Projection: test2.a
              TableScan: test2
        ",
        );
        // filter sent to side before the join
        assert_optimized_plan_equal!(
            plan,
            @r"
        Inner Join: test.a = test2.a
          TableScan: test, full_filters=[test.a <= Int64(1)]
          Projection: test2.a
            TableScan: test2, full_filters=[test2.a <= Int64(1)]
        "
        )
    }

    /// post-using-join predicates on a column common to both sides is pushed to both sides
    #[test]
    fn filter_using_join_on_common_independent() -> Result<()> {
        let table_scan = test_table_scan()?;
        let left = LogicalPlanBuilder::from(table_scan).build()?;
        let right_table_scan = test_table_scan_with_name("test2")?;
        let right = LogicalPlanBuilder::from(right_table_scan)
            .project(vec![col("a")])?
            .build()?;
        let plan = LogicalPlanBuilder::from(left)
            .join_using(
                right,
                JoinType::Inner,
                vec![Column::from_name("a".to_string())],
            )?
            .filter(col("a").lt_eq(lit(1i64)))?
            .build()?;

        // not part of the test, just good to know:
        assert_snapshot!(plan,
        @r"
        Filter: test.a <= Int64(1)
          Inner Join: Using test.a = test2.a
            TableScan: test
            Projection: test2.a
              TableScan: test2
        ",
        );
        // filter sent to side before the join
        assert_optimized_plan_equal!(
            plan,
            @r"
        Inner Join: Using test.a = test2.a
          TableScan: test, full_filters=[test.a <= Int64(1)]
          Projection: test2.a
            TableScan: test2, full_filters=[test2.a <= Int64(1)]
        "
        )
    }

    /// post-join predicates with columns from both sides are converted to join filters
    #[test]
    fn filter_join_on_common_dependent() -> Result<()> {
        let table_scan = test_table_scan()?;
        let left = LogicalPlanBuilder::from(table_scan)
            .project(vec![col("a"), col("c")])?
            .build()?;
        let right_table_scan = test_table_scan_with_name("test2")?;
        let right = LogicalPlanBuilder::from(right_table_scan)
            .project(vec![col("a"), col("b")])?
            .build()?;
        let plan = LogicalPlanBuilder::from(left)
            .join(
                right,
                JoinType::Inner,
                (vec![Column::from_name("a")], vec![Column::from_name("a")]),
                None,
            )?
            .filter(col("c").lt_eq(col("b")))?
            .build()?;

        // not part of the test, just good to know:
        assert_snapshot!(plan,
        @r"
        Filter: test.c <= test2.b
          Inner Join: test.a = test2.a
            Projection: test.a, test.c
              TableScan: test
            Projection: test2.a, test2.b
              TableScan: test2
        ",
        );
        // Filter is converted to Join Filter
        assert_optimized_plan_equal!(
            plan,
            @r"
        Inner Join: test.a = test2.a Filter: test.c <= test2.b
          Projection: test.a, test.c
            TableScan: test
          Projection: test2.a, test2.b
            TableScan: test2
        "
        )
    }

    /// post-join predicates with columns from one side of a join are pushed only to that side
    #[test]
    fn filter_join_on_one_side() -> Result<()> {
        let table_scan = test_table_scan()?;
        let left = LogicalPlanBuilder::from(table_scan)
            .project(vec![col("a"), col("b")])?
            .build()?;
        let table_scan_right = test_table_scan_with_name("test2")?;
        let right = LogicalPlanBuilder::from(table_scan_right)
            .project(vec![col("a"), col("c")])?
            .build()?;

        let plan = LogicalPlanBuilder::from(left)
            .join(
                right,
                JoinType::Inner,
                (vec![Column::from_name("a")], vec![Column::from_name("a")]),
                None,
            )?
            .filter(col("b").lt_eq(lit(1i64)))?
            .build()?;

        // not part of the test, just good to know:
        assert_snapshot!(plan,
        @r"
        Filter: test.b <= Int64(1)
          Inner Join: test.a = test2.a
            Projection: test.a, test.b
              TableScan: test
            Projection: test2.a, test2.c
              TableScan: test2
        ",
        );
        assert_optimized_plan_equal!(
            plan,
            @r"
        Inner Join: test.a = test2.a
          Projection: test.a, test.b
            TableScan: test, full_filters=[test.b <= Int64(1)]
          Projection: test2.a, test2.c
            TableScan: test2
        "
        )
    }

    /// post-join predicates on the right side of a left join are not duplicated
    /// TODO: In this case we can sometimes convert the join to an INNER join
    #[test]
    fn filter_using_left_join() -> Result<()> {
        let table_scan = test_table_scan()?;
        let left = LogicalPlanBuilder::from(table_scan).build()?;
        let right_table_scan = test_table_scan_with_name("test2")?;
        let right = LogicalPlanBuilder::from(right_table_scan)
            .project(vec![col("a")])?
            .build()?;
        let plan = LogicalPlanBuilder::from(left)
            .join_using(
                right,
                JoinType::Left,
                vec![Column::from_name("a".to_string())],
            )?
            .filter(col("test2.a").lt_eq(lit(1i64)))?
            .build()?;

        // not part of the test, just good to know:
        assert_snapshot!(plan,
        @r"
        Filter: test2.a <= Int64(1)
          Left Join: Using test.a = test2.a
            TableScan: test
            Projection: test2.a
              TableScan: test2
        ",
        );
        // filter not duplicated nor pushed down - i.e. noop
        assert_optimized_plan_equal!(
            plan,
            @r"
        Filter: test2.a <= Int64(1)
          Left Join: Using test.a = test2.a
            TableScan: test, full_filters=[test.a <= Int64(1)]
            Projection: test2.a
              TableScan: test2
        "
        )
    }

    /// post-join predicates on the left side of a right join are not duplicated
    #[test]
    fn filter_using_right_join() -> Result<()> {
        let table_scan = test_table_scan()?;
        let left = LogicalPlanBuilder::from(table_scan).build()?;
        let right_table_scan = test_table_scan_with_name("test2")?;
        let right = LogicalPlanBuilder::from(right_table_scan)
            .project(vec![col("a")])?
            .build()?;
        let plan = LogicalPlanBuilder::from(left)
            .join_using(
                right,
                JoinType::Right,
                vec![Column::from_name("a".to_string())],
            )?
            .filter(col("test.a").lt_eq(lit(1i64)))?
            .build()?;

        // not part of the test, just good to know:
        assert_snapshot!(plan,
        @r"
        Filter: test.a <= Int64(1)
          Right Join: Using test.a = test2.a
            TableScan: test
            Projection: test2.a
              TableScan: test2
        ",
        );
        // filter not duplicated nor pushed down - i.e. noop
        assert_optimized_plan_equal!(
            plan,
            @r"
        Filter: test.a <= Int64(1)
          Right Join: Using test.a = test2.a
            TableScan: test
            Projection: test2.a
              TableScan: test2, full_filters=[test2.a <= Int64(1)]
        "
        )
    }

    /// post-left-join predicate on a column common to both sides is pushed to both sides
    #[test]
    fn filter_using_left_join_on_common() -> Result<()> {
        let table_scan = test_table_scan()?;
        let left = LogicalPlanBuilder::from(table_scan).build()?;
        let right_table_scan = test_table_scan_with_name("test2")?;
        let right = LogicalPlanBuilder::from(right_table_scan)
            .project(vec![col("a")])?
            .build()?;
        let plan = LogicalPlanBuilder::from(left)
            .join_using(
                right,
                JoinType::Left,
                vec![Column::from_name("a".to_string())],
            )?
            .filter(col("a").lt_eq(lit(1i64)))?
            .build()?;

        // not part of the test, just good to know:
        assert_snapshot!(plan,
        @r"
        Filter: test.a <= Int64(1)
          Left Join: Using test.a = test2.a
            TableScan: test
            Projection: test2.a
              TableScan: test2
        ",
        );
        // filter sent to left side of the join and to the right
        assert_optimized_plan_equal!(
            plan,
            @r"
        Left Join: Using test.a = test2.a
          TableScan: test, full_filters=[test.a <= Int64(1)]
          Projection: test2.a
            TableScan: test2, full_filters=[test2.a <= Int64(1)]
        "
        )
    }

    /// post-right-join predicate on a column common to both sides is pushed to both sides
    #[test]
    fn filter_using_right_join_on_common() -> Result<()> {
        let table_scan = test_table_scan()?;
        let left = LogicalPlanBuilder::from(table_scan).build()?;
        let right_table_scan = test_table_scan_with_name("test2")?;
        let right = LogicalPlanBuilder::from(right_table_scan)
            .project(vec![col("a")])?
            .build()?;
        let plan = LogicalPlanBuilder::from(left)
            .join_using(
                right,
                JoinType::Right,
                vec![Column::from_name("a".to_string())],
            )?
            .filter(col("test2.a").lt_eq(lit(1i64)))?
            .build()?;

        // not part of the test, just good to know:
        assert_snapshot!(plan,
        @r"
        Filter: test2.a <= Int64(1)
          Right Join: Using test.a = test2.a
            TableScan: test
            Projection: test2.a
              TableScan: test2
        ",
        );
        // filter sent to right side of join, sent to the left as well
        assert_optimized_plan_equal!(
            plan,
            @r"
        Right Join: Using test.a = test2.a
          TableScan: test, full_filters=[test.a <= Int64(1)]
          Projection: test2.a
            TableScan: test2, full_filters=[test2.a <= Int64(1)]
        "
        )
    }

    #[test]
    fn join_condition_guard_rejects_nested_exists() -> Result<()> {
        let comparison = col("test.a").eq(col("test2.a"));
        assert!(can_evaluate_as_join_condition(&comparison)?);

        let subquery = Arc::new(test_table_scan_with_name("sq")?);
        // `push_down_join` splits top-level AND before invoking the guard, so
        // use OR to exercise traversal into a compound predicate rather than
        // rejection of a standalone EXISTS.
        assert!(!can_evaluate_as_join_condition(
            &comparison.or(exists(subquery))
        )?);
        Ok(())
    }

    #[test]
    fn join_condition_guard_keeps_or_exists_above_join() -> Result<()> {
        let left = LogicalPlanBuilder::from(test_table_scan()?).build()?;
        let right =
            LogicalPlanBuilder::from(test_table_scan_with_name("test2")?).build()?;
        let subquery = Arc::new(test_table_scan_with_name("sq")?);
        let predicate = col("test.a").eq(col("test2.a")).or(exists(subquery));
        let plan = LogicalPlanBuilder::from(left)
            .join(
                right,
                JoinType::Inner,
                (vec![Column::from_name("a")], vec![Column::from_name("a")]),
                None,
            )?
            .filter(predicate.clone())?
            .build()?;

        // Run `PushDownFilter` alone so earlier decorrelation cannot mask a
        // caller bypassing the join-condition guard.
        let optimized = PushDownFilter::new().rewrite(plan, &OptimizerContext::new())?;

        let LogicalPlan::Filter(filter) = &optimized.data else {
            panic!("expected Filter above Join, got: {}", optimized.data);
        };
        assert_eq!(filter.predicate, predicate);
        let LogicalPlan::Join(join) = filter.input.as_ref() else {
            panic!("expected Join below Filter, got: {}", filter.input);
        };
        assert!(join.filter.is_none());
        Ok(())
    }

    /// single table predicate parts of ON condition should be pushed to both inputs
    #[test]
    fn join_on_with_filter() -> Result<()> {
        let table_scan = test_table_scan()?;
        let left = LogicalPlanBuilder::from(table_scan)
            .project(vec![col("a"), col("b"), col("c")])?
            .build()?;
        let right_table_scan = test_table_scan_with_name("test2")?;
        let right = LogicalPlanBuilder::from(right_table_scan)
            .project(vec![col("a"), col("b"), col("c")])?
            .build()?;
        let filter = col("test.c")
            .gt(lit(1u32))
            .and(col("test.b").lt(col("test2.b")))
            .and(col("test2.c").gt(lit(4u32)));
        let plan = LogicalPlanBuilder::from(left)
            .join(
                right,
                JoinType::Inner,
                (vec![Column::from_name("a")], vec![Column::from_name("a")]),
                Some(filter),
            )?
            .build()?;

        // not part of the test, just good to know:
        assert_snapshot!(plan,
        @r"
        Inner Join: test.a = test2.a Filter: test.c > UInt32(1) AND test.b < test2.b AND test2.c > UInt32(4)
          Projection: test.a, test.b, test.c
            TableScan: test
          Projection: test2.a, test2.b, test2.c
            TableScan: test2
        ",
        );
        assert_optimized_plan_equal!(
            plan,
            @r"
        Inner Join: test.a = test2.a Filter: test.b < test2.b
          Projection: test.a, test.b, test.c
            TableScan: test, full_filters=[test.c > UInt32(1)]
          Projection: test2.a, test2.b, test2.c
            TableScan: test2, full_filters=[test2.c > UInt32(4)]
        "
        )
    }

    /// join filter should be completely removed after pushdown
    #[test]
    fn join_filter_removed() -> Result<()> {
        let table_scan = test_table_scan()?;
        let left = LogicalPlanBuilder::from(table_scan)
            .project(vec![col("a"), col("b"), col("c")])?
            .build()?;
        let right_table_scan = test_table_scan_with_name("test2")?;
        let right = LogicalPlanBuilder::from(right_table_scan)
            .project(vec![col("a"), col("b"), col("c")])?
            .build()?;
        let filter = col("test.b")
            .gt(lit(1u32))
            .and(col("test2.c").gt(lit(4u32)));
        let plan = LogicalPlanBuilder::from(left)
            .join(
                right,
                JoinType::Inner,
                (vec![Column::from_name("a")], vec![Column::from_name("a")]),
                Some(filter),
            )?
            .build()?;

        // not part of the test, just good to know:
        assert_snapshot!(plan,
        @r"
        Inner Join: test.a = test2.a Filter: test.b > UInt32(1) AND test2.c > UInt32(4)
          Projection: test.a, test.b, test.c
            TableScan: test
          Projection: test2.a, test2.b, test2.c
            TableScan: test2
        ",
        );
        assert_optimized_plan_equal!(
            plan,
            @r"
        Inner Join: test.a = test2.a
          Projection: test.a, test.b, test.c
            TableScan: test, full_filters=[test.b > UInt32(1)]
          Projection: test2.a, test2.b, test2.c
            TableScan: test2, full_filters=[test2.c > UInt32(4)]
        "
        )
    }

    /// predicate on join key in filter expression should be pushed down to both inputs
    #[test]
    fn join_filter_on_common() -> Result<()> {
        let table_scan = test_table_scan()?;
        let left = LogicalPlanBuilder::from(table_scan)
            .project(vec![col("a")])?
            .build()?;
        let right_table_scan = test_table_scan_with_name("test2")?;
        let right = LogicalPlanBuilder::from(right_table_scan)
            .project(vec![col("b")])?
            .build()?;
        let filter = col("test.a").gt(lit(1u32));
        let plan = LogicalPlanBuilder::from(left)
            .join(
                right,
                JoinType::Inner,
                (vec![Column::from_name("a")], vec![Column::from_name("b")]),
                Some(filter),
            )?
            .build()?;

        // not part of the test, just good to know:
        assert_snapshot!(plan,
        @r"
        Inner Join: test.a = test2.b Filter: test.a > UInt32(1)
          Projection: test.a
            TableScan: test
          Projection: test2.b
            TableScan: test2
        ",
        );
        assert_optimized_plan_equal!(
            plan,
            @r"
        Inner Join: test.a = test2.b
          Projection: test.a
            TableScan: test, full_filters=[test.a > UInt32(1)]
          Projection: test2.b
            TableScan: test2, full_filters=[test2.b > UInt32(1)]
        "
        )
    }

    /// single table predicate parts of ON condition should be pushed to right input
    #[test]
    fn left_join_on_with_filter() -> Result<()> {
        let table_scan = test_table_scan()?;
        let left = LogicalPlanBuilder::from(table_scan)
            .project(vec![col("a"), col("b"), col("c")])?
            .build()?;
        let right_table_scan = test_table_scan_with_name("test2")?;
        let right = LogicalPlanBuilder::from(right_table_scan)
            .project(vec![col("a"), col("b"), col("c")])?
            .build()?;
        let filter = col("test.a")
            .gt(lit(1u32))
            .and(col("test.b").lt(col("test2.b")))
            .and(col("test2.c").gt(lit(4u32)));
        let plan = LogicalPlanBuilder::from(left)
            .join(
                right,
                JoinType::Left,
                (vec![Column::from_name("a")], vec![Column::from_name("a")]),
                Some(filter),
            )?
            .build()?;

        // not part of the test, just good to know:
        assert_snapshot!(plan,
        @r"
        Left Join: test.a = test2.a Filter: test.a > UInt32(1) AND test.b < test2.b AND test2.c > UInt32(4)
          Projection: test.a, test.b, test.c
            TableScan: test
          Projection: test2.a, test2.b, test2.c
            TableScan: test2
        ",
        );
        assert_optimized_plan_equal!(
            plan,
            @r"
        Left Join: test.a = test2.a Filter: test.a > UInt32(1) AND test.b < test2.b
          Projection: test.a, test.b, test.c
            TableScan: test
          Projection: test2.a, test2.b, test2.c
            TableScan: test2, full_filters=[test2.a > UInt32(1), test2.c > UInt32(4)]
        "
        )
    }

    /// single table predicate parts of ON condition should be pushed to left input
    #[test]
    fn right_join_on_with_filter() -> Result<()> {
        let table_scan = test_table_scan()?;
        let left = LogicalPlanBuilder::from(table_scan)
            .project(vec![col("a"), col("b"), col("c")])?
            .build()?;
        let right_table_scan = test_table_scan_with_name("test2")?;
        let right = LogicalPlanBuilder::from(right_table_scan)
            .project(vec![col("a"), col("b"), col("c")])?
            .build()?;
        let filter = col("test.a")
            .gt(lit(1u32))
            .and(col("test.b").lt(col("test2.b")))
            .and(col("test2.c").gt(lit(4u32)));
        let plan = LogicalPlanBuilder::from(left)
            .join(
                right,
                JoinType::Right,
                (vec![Column::from_name("a")], vec![Column::from_name("a")]),
                Some(filter),
            )?
            .build()?;

        // not part of the test, just good to know:
        assert_snapshot!(plan,
        @r"
        Right Join: test.a = test2.a Filter: test.a > UInt32(1) AND test.b < test2.b AND test2.c > UInt32(4)
          Projection: test.a, test.b, test.c
            TableScan: test
          Projection: test2.a, test2.b, test2.c
            TableScan: test2
        ",
        );
        assert_optimized_plan_equal!(
            plan,
            @r"
        Right Join: test.a = test2.a Filter: test.b < test2.b AND test2.c > UInt32(4)
          Projection: test.a, test.b, test.c
            TableScan: test, full_filters=[test.a > UInt32(1)]
          Projection: test2.a, test2.b, test2.c
            TableScan: test2
        "
        )
    }

    /// single table predicate parts of ON condition should not be pushed
    #[test]
    fn full_join_on_with_filter() -> Result<()> {
        let table_scan = test_table_scan()?;
        let left = LogicalPlanBuilder::from(table_scan)
            .project(vec![col("a"), col("b"), col("c")])?
            .build()?;
        let right_table_scan = test_table_scan_with_name("test2")?;
        let right = LogicalPlanBuilder::from(right_table_scan)
            .project(vec![col("a"), col("b"), col("c")])?
            .build()?;
        let filter = col("test.a")
            .gt(lit(1u32))
            .and(col("test.b").lt(col("test2.b")))
            .and(col("test2.c").gt(lit(4u32)));
        let plan = LogicalPlanBuilder::from(left)
            .join(
                right,
                JoinType::Full,
                (vec![Column::from_name("a")], vec![Column::from_name("a")]),
                Some(filter),
            )?
            .build()?;
        assert_plan_not_transformed!(plan.clone());

        // not part of the test, just good to know:
        assert_snapshot!(plan,
        @r"
        Full Join: test.a = test2.a Filter: test.a > UInt32(1) AND test.b < test2.b AND test2.c > UInt32(4)
          Projection: test.a, test.b, test.c
            TableScan: test
          Projection: test2.a, test2.b, test2.c
            TableScan: test2
        ",
        );
        assert_optimized_plan_equal!(
            plan,
            @r"
        Full Join: test.a = test2.a Filter: test.a > UInt32(1) AND test.b < test2.b AND test2.c > UInt32(4)
          Projection: test.a, test.b, test.c
            TableScan: test
          Projection: test2.a, test2.b, test2.c
            TableScan: test2
        "
        )
    }

    struct PushDownProvider {
        pub filter_support: TableProviderFilterPushDown,
    }

    #[async_trait]
    impl TableSource for PushDownProvider {
        fn schema(&self) -> SchemaRef {
            Arc::new(Schema::new(vec![
                Field::new("a", DataType::Int32, true),
                Field::new("b", DataType::Int32, true),
            ]))
        }

        fn table_type(&self) -> TableType {
            TableType::Base
        }

        fn supports_filters_pushdown(
            &self,
            filters: &[&Expr],
        ) -> Result<Vec<TableProviderFilterPushDown>> {
            Ok((0..filters.len())
                .map(|_| self.filter_support.clone())
                .collect())
        }
    }

    fn table_scan_with_pushdown_provider_builder(
        filter_support: TableProviderFilterPushDown,
        filters: Vec<Expr>,
        projection: Option<Vec<usize>>,
    ) -> Result<LogicalPlanBuilder> {
        let test_provider = PushDownProvider { filter_support };

        let table_scan = LogicalPlan::TableScan(TableScan {
            table_name: "test".into(),
            filters,
            projected_schema: Arc::new(DFSchema::try_from(test_provider.schema())?),
            projection,
            source: Arc::new(test_provider),
            fetch: None,
            skip: None,
            statistics_requests: Box::default(),
        });

        Ok(LogicalPlanBuilder::from(table_scan))
    }

    fn table_scan_with_pushdown_provider(
        filter_support: TableProviderFilterPushDown,
    ) -> Result<LogicalPlan> {
        table_scan_with_pushdown_provider_builder(filter_support, vec![], None)?
            .filter(col("a").eq(lit(1i64)))?
            .build()
    }

    #[test]
    fn filter_with_table_provider_exact() -> Result<()> {
        let plan = table_scan_with_pushdown_provider(TableProviderFilterPushDown::Exact)?;

        assert_optimized_plan_equal!(
            plan,
            @"TableScan: test, full_filters=[a = Int64(1)]"
        )
    }

    /// Answers per predicate by the literal it compares with: `1` is exact,
    /// `2` is inexact, and any other value is unsupported.
    #[derive(Debug)]
    struct PerPredicatePushDownProvider;

    impl TableSource for PerPredicatePushDownProvider {
        fn schema(&self) -> SchemaRef {
            Arc::new(Schema::new(vec![
                Field::new("a", DataType::Int32, true),
                Field::new("b", DataType::Int32, true),
            ]))
        }

        fn table_type(&self) -> TableType {
            TableType::Base
        }

        fn supports_filters_pushdown(
            &self,
            filters: &[&Expr],
        ) -> Result<Vec<TableProviderFilterPushDown>> {
            Ok(filters
                .iter()
                .map(|f| match f {
                    Expr::BinaryExpr(BinaryExpr { right, .. })
                        if **right == lit(1i64) =>
                    {
                        TableProviderFilterPushDown::Exact
                    }
                    Expr::BinaryExpr(BinaryExpr { right, .. })
                        if **right == lit(2i64) =>
                    {
                        TableProviderFilterPushDown::Inexact
                    }
                    _ => TableProviderFilterPushDown::Unsupported,
                })
                .collect())
        }
    }

    /// A second rewrite of a filter over a scan that records an inexact
    /// predicate and rejects another one changes nothing.
    #[test]
    fn direct_scan_pushdown_with_inexact_and_unsupported_is_a_fixed_point() -> Result<()>
    {
        let plan = || -> Result<LogicalPlan> {
            let source = PerPredicatePushDownProvider;
            LogicalPlanBuilder::from(LogicalPlan::TableScan(TableScan {
                table_name: "test".into(),
                filters: vec![],
                projected_schema: Arc::new(DFSchema::try_from(source.schema())?),
                projection: None,
                source: Arc::new(source),
                fetch: None,
                skip: None,
                statistics_requests: Box::default(),
            }))
            .filter(col("a").gt(lit(2i64)).and(col("b").is_not_null()))?
            .build()
        };
        assert_optimized_plan_equal!(plan()?, @"
        Filter: a > Int64(2) AND b IS NOT NULL
          TableScan: test, partial_filters=[a > Int64(2)]
        ")?;

        let rule = PushDownFilter::new();
        let config = OptimizerContext::new();
        let once = rule.rewrite(plan()?, &config)?;
        assert!(once.transformed);
        let twice = rule.rewrite(once.data.clone(), &config)?;
        assert!(!twice.transformed);
        assert_eq!(twice.data, once.data);
        Ok(())
    }

    /// A rewrite that pushes nothing down returns the filter as it is, with
    /// the association of its conjuncts.
    #[test]
    fn direct_scan_without_pushdown_keeps_right_associated_predicate() -> Result<()> {
        let plan = table_scan_with_pushdown_provider_builder(
            TableProviderFilterPushDown::Unsupported,
            vec![],
            None,
        )?
        .filter(
            col("a")
                .eq(lit(1i64))
                .and(col("b").eq(lit(2i64)).and(col("a").is_not_null())),
        )?
        .build()?;

        let rewritten =
            PushDownFilter::new().rewrite(plan.clone(), &OptimizerContext::new())?;
        assert!(!rewritten.transformed);
        assert_eq!(rewritten.data, plan);
        Ok(())
    }

    /// A source that accepts no predicate leaves the scan as it is, with the
    /// filters it already records.
    #[test]
    fn direct_scan_without_pushdown_keeps_scan_filters() -> Result<()> {
        let recorded = col("b").eq(lit(2i64));
        let plan = table_scan_with_pushdown_provider_builder(
            TableProviderFilterPushDown::Unsupported,
            vec![recorded.clone(), recorded],
            None,
        )?
        .filter(col("a").eq(lit(1i64)))?
        .build()?;

        let rewritten =
            PushDownFilter::new().rewrite(plan.clone(), &OptimizerContext::new())?;
        assert!(!rewritten.transformed);
        assert_eq!(rewritten.data, plan);
        Ok(())
    }

    #[test]
    fn filter_with_table_provider_inexact() -> Result<()> {
        let plan =
            table_scan_with_pushdown_provider(TableProviderFilterPushDown::Inexact)?;

        assert_optimized_plan_equal!(
            plan,
            @r"
        Filter: a = Int64(1)
          TableScan: test, partial_filters=[a = Int64(1)]
        "
        )
    }

    #[test]
    fn filter_with_table_provider_multiple_invocations() -> Result<()> {
        let plan =
            table_scan_with_pushdown_provider(TableProviderFilterPushDown::Inexact)?;

        let optimized = PushDownFilter::new()
            .rewrite(plan, &OptimizerContext::new())
            .expect("failed to optimize plan");
        assert!(optimized.transformed);
        assert_plan_not_transformed!(optimized.data.clone());

        // Optimizing the same plan multiple times should produce the same plan
        // each time.
        assert_optimized_plan_equal!(
            optimized.data,
            @r"
        Filter: a = Int64(1)
          TableScan: test, partial_filters=[a = Int64(1)]
        "
        )
    }

    #[test]
    fn filter_with_table_provider_unsupported() -> Result<()> {
        let plan =
            table_scan_with_pushdown_provider(TableProviderFilterPushDown::Unsupported)?;
        assert_plan_not_transformed!(plan.clone());

        assert_optimized_plan_equal!(
            plan,
            @r"
        Filter: a = Int64(1)
          TableScan: test
        "
        )
    }

    #[test]
    fn multi_combined_filter() -> Result<()> {
        let plan = table_scan_with_pushdown_provider_builder(
            TableProviderFilterPushDown::Inexact,
            vec![col("a").eq(lit(10i64)), col("b").gt(lit(11i64))],
            Some(vec![0]),
        )?
        .filter(and(col("a").eq(lit(10i64)), col("b").gt(lit(11i64))))?
        .project(vec![col("a"), col("b")])?
        .build()?;

        assert_optimized_plan_equal!(
            plan,
            @r"
        Projection: a, b
          Filter: a = Int64(10) AND b > Int64(11)
            TableScan: test projection=[a], partial_filters=[a = Int64(10), b > Int64(11)]
        "
        )
    }

    #[test]
    fn multi_combined_two_filters() -> Result<()> {
        let plan = table_scan_with_pushdown_provider_builder(
            TableProviderFilterPushDown::Inexact,
            vec![col("a").eq(lit(10i64)), col("b").gt(lit(11i64))],
            Some(vec![0]),
        )?
        .filter(col("a").eq(lit(10i64)))?
        .filter(col("b").gt(lit(11i64)))?
        .project(vec![col("a"), col("b")])?
        .build()?;

        assert_optimized_plan_equal!(
            plan,
            @r"
        Projection: a, b
          Filter: a = Int64(10) AND b > Int64(11)
            TableScan: test projection=[a], partial_filters=[a = Int64(10), b > Int64(11)]
        "
        )
    }

    #[test]
    fn multi_combined_filter_exact() -> Result<()> {
        let plan = table_scan_with_pushdown_provider_builder(
            TableProviderFilterPushDown::Exact,
            vec![],
            Some(vec![0]),
        )?
        .filter(and(col("a").eq(lit(10i64)), col("b").gt(lit(11i64))))?
        .project(vec![col("a"), col("b")])?
        .build()?;

        assert_optimized_plan_equal!(
            plan,
            @r"
        Projection: a, b
          TableScan: test projection=[a], full_filters=[a = Int64(10), b > Int64(11)]
        "
        )
    }

    #[test]
    fn multi_combined_two_filters_exact() -> Result<()> {
        let plan = table_scan_with_pushdown_provider_builder(
            TableProviderFilterPushDown::Exact,
            vec![],
            Some(vec![0]),
        )?
        .filter(col("a").eq(lit(10i64)))?
        .filter(col("b").gt(lit(11i64)))?
        .project(vec![col("a"), col("b")])?
        .build()?;

        assert_optimized_plan_equal!(
            plan,
            @r"
        Projection: a, b
          TableScan: test projection=[a], full_filters=[a = Int64(10), b > Int64(11)]
        "
        )
    }

    #[test]
    fn test_filter_with_alias() -> Result<()> {
        // in table scan the true col name is 'test.a',
        // but we rename it as 'b', and use col 'b' in filter
        // we need rewrite filter col before push down.
        let table_scan = test_table_scan()?;
        let plan = LogicalPlanBuilder::from(table_scan)
            .project(vec![col("a").alias("b"), col("c")])?
            .filter(and(col("b").gt(lit(10i64)), col("c").gt(lit(10i64))))?
            .build()?;

        // filter on col b
        assert_snapshot!(plan,
        @r"
        Filter: b > Int64(10) AND test.c > Int64(10)
          Projection: test.a AS b, test.c
            TableScan: test
        ",
        );
        // rewrite filter col b to test.a
        assert_optimized_plan_equal!(
            plan,
            @r"
        Projection: test.a AS b, test.c
          TableScan: test, full_filters=[test.a > Int64(10), test.c > Int64(10)]
        "
        )
    }

    #[test]
    fn test_filter_with_alias_2() -> Result<()> {
        // in table scan the true col name is 'test.a',
        // but we rename it as 'b', and use col 'b' in filter
        // we need rewrite filter col before push down.
        let table_scan = test_table_scan()?;
        let plan = LogicalPlanBuilder::from(table_scan)
            .project(vec![col("a").alias("b"), col("c")])?
            .project(vec![col("b"), col("c")])?
            .filter(and(col("b").gt(lit(10i64)), col("c").gt(lit(10i64))))?
            .build()?;

        // filter on col b
        assert_snapshot!(plan,
        @r"
        Filter: b > Int64(10) AND test.c > Int64(10)
          Projection: b, test.c
            Projection: test.a AS b, test.c
              TableScan: test
        ",
        );
        // rewrite filter col b to test.a
        assert_optimized_plan_equal!(
            plan,
            @r"
        Projection: b, test.c
          Projection: test.a AS b, test.c
            TableScan: test, full_filters=[test.a > Int64(10), test.c > Int64(10)]
        "
        )
    }

    #[test]
    fn test_filter_with_multi_alias() -> Result<()> {
        let table_scan = test_table_scan()?;
        let plan = LogicalPlanBuilder::from(table_scan)
            .project(vec![col("a").alias("b"), col("c").alias("d")])?
            .filter(and(col("b").gt(lit(10i64)), col("d").gt(lit(10i64))))?
            .build()?;

        // filter on col b and d
        assert_snapshot!(plan,
        @r"
        Filter: b > Int64(10) AND d > Int64(10)
          Projection: test.a AS b, test.c AS d
            TableScan: test
        ",
        );
        // rewrite filter col b to test.a, col d to test.c
        assert_optimized_plan_equal!(
            plan,
            @r"
        Projection: test.a AS b, test.c AS d
          TableScan: test, full_filters=[test.a > Int64(10), test.c > Int64(10)]
        "
        )
    }

    /// predicate on join key in filter expression should be pushed down to both inputs
    #[test]
    fn join_filter_with_alias() -> Result<()> {
        let table_scan = test_table_scan()?;
        let left = LogicalPlanBuilder::from(table_scan)
            .project(vec![col("a").alias("c")])?
            .build()?;
        let right_table_scan = test_table_scan_with_name("test2")?;
        let right = LogicalPlanBuilder::from(right_table_scan)
            .project(vec![col("b").alias("d")])?
            .build()?;
        let filter = col("c").gt(lit(1u32));
        let plan = LogicalPlanBuilder::from(left)
            .join(
                right,
                JoinType::Inner,
                (vec![Column::from_name("c")], vec![Column::from_name("d")]),
                Some(filter),
            )?
            .build()?;

        assert_snapshot!(plan,
        @r"
        Inner Join: c = d Filter: c > UInt32(1)
          Projection: test.a AS c
            TableScan: test
          Projection: test2.b AS d
            TableScan: test2
        ",
        );
        // Change filter on col `c`, 'd' to `test.a`, 'test.b'
        assert_optimized_plan_equal!(
            plan,
            @r"
        Inner Join: c = d
          Projection: test.a AS c
            TableScan: test, full_filters=[test.a > UInt32(1)]
          Projection: test2.b AS d
            TableScan: test2, full_filters=[test2.b > UInt32(1)]
        "
        )
    }

    #[test]
    fn test_in_filter_with_alias() -> Result<()> {
        // in table scan the true col name is 'test.a',
        // but we rename it as 'b', and use col 'b' in filter
        // we need rewrite filter col before push down.
        let table_scan = test_table_scan()?;
        let filter_value = vec![lit(1u32), lit(2u32), lit(3u32), lit(4u32)];
        let plan = LogicalPlanBuilder::from(table_scan)
            .project(vec![col("a").alias("b"), col("c")])?
            .filter(in_list(col("b"), filter_value, false))?
            .build()?;

        // filter on col b
        assert_snapshot!(plan,
        @r"
        Filter: b IN ([UInt32(1), UInt32(2), UInt32(3), UInt32(4)])
          Projection: test.a AS b, test.c
            TableScan: test
        ",
        );
        // rewrite filter col b to test.a
        assert_optimized_plan_equal!(
            plan,
            @r"
        Projection: test.a AS b, test.c
          TableScan: test, full_filters=[test.a IN ([UInt32(1), UInt32(2), UInt32(3), UInt32(4)])]
        "
        )
    }

    #[test]
    fn test_in_filter_with_alias_2() -> Result<()> {
        // in table scan the true col name is 'test.a',
        // but we rename it as 'b', and use col 'b' in filter
        // we need rewrite filter col before push down.
        let table_scan = test_table_scan()?;
        let filter_value = vec![lit(1u32), lit(2u32), lit(3u32), lit(4u32)];
        let plan = LogicalPlanBuilder::from(table_scan)
            .project(vec![col("a").alias("b"), col("c")])?
            .project(vec![col("b"), col("c")])?
            .filter(in_list(col("b"), filter_value, false))?
            .build()?;

        // filter on col b
        assert_snapshot!(plan,
        @r"
        Filter: b IN ([UInt32(1), UInt32(2), UInt32(3), UInt32(4)])
          Projection: b, test.c
            Projection: test.a AS b, test.c
              TableScan: test
        ",
        );
        // rewrite filter col b to test.a
        assert_optimized_plan_equal!(
            plan,
            @r"
        Projection: b, test.c
          Projection: test.a AS b, test.c
            TableScan: test, full_filters=[test.a IN ([UInt32(1), UInt32(2), UInt32(3), UInt32(4)])]
        "
        )
    }

    #[test]
    fn test_in_subquery_with_alias() -> Result<()> {
        // in table scan the true col name is 'test.a',
        // but we rename it as 'b', and use col 'b' in subquery filter
        let table_scan = test_table_scan()?;
        let table_scan_sq = test_table_scan_with_name("sq")?;
        let subplan = Arc::new(
            LogicalPlanBuilder::from(table_scan_sq)
                .project(vec![col("c")])?
                .build()?,
        );
        let plan = LogicalPlanBuilder::from(table_scan)
            .project(vec![col("a").alias("b"), col("c")])?
            .filter(in_subquery(col("b"), subplan))?
            .build()?;

        // filter on col b in subquery
        assert_snapshot!(plan,
        @r"
        Filter: b IN (<subquery>)
          Subquery:
            Projection: sq.c
              TableScan: sq
          Projection: test.a AS b, test.c
            TableScan: test
        ",
        );
        // rewrite filter col b to test.a
        assert_optimized_plan_equal!(
            plan,
            @r"
        Projection: test.a AS b, test.c
          TableScan: test, full_filters=[test.a IN (<subquery>)]
            Subquery:
              Projection: sq.c
                TableScan: sq
        "
        )
    }

    #[test]
    fn test_propagation_of_optimized_inner_filters_with_projections() -> Result<()> {
        // SELECT a FROM (SELECT 1 AS a) b WHERE b.a = 1
        let plan = LogicalPlanBuilder::empty(true)
            .project(vec![lit(0i64).alias("a")])?
            .alias("b")?
            .project(vec![col("b.a")])?
            .alias("b")?
            .filter(col("b.a").eq(lit(1i64)))?
            .project(vec![col("b.a")])?
            .build()?;

        assert_snapshot!(plan,
        @r"
        Projection: b.a
          Filter: b.a = Int64(1)
            SubqueryAlias: b
              Projection: b.a
                SubqueryAlias: b
                  Projection: Int64(0) AS a
                    EmptyRelation: rows=1
        ",
        );
        // Ensure that the predicate without any columns (0 = 1) is
        // still there.
        assert_optimized_plan_equal!(
            plan,
            @r"
        Projection: b.a
          SubqueryAlias: b
            Projection: b.a
              SubqueryAlias: b
                Projection: Int64(0) AS a
                  Filter: Int64(0) = Int64(1)
                    EmptyRelation: rows=1
        "
        )
    }

    #[test]
    fn test_crossjoin_with_or_clause() -> Result<()> {
        // select * from test,test1 where (test.a = test1.a and test.b > 1) or (test.b = test1.b and test.c < 10);
        let table_scan = test_table_scan()?;
        let left = LogicalPlanBuilder::from(table_scan)
            .project(vec![col("a"), col("b"), col("c")])?
            .build()?;
        let right_table_scan = test_table_scan_with_name("test1")?;
        let right = LogicalPlanBuilder::from(right_table_scan)
            .project(vec![col("a").alias("d"), col("a").alias("e")])?
            .build()?;
        let filter = or(
            and(col("a").eq(col("d")), col("b").gt(lit(1u32))),
            and(col("b").eq(col("e")), col("c").lt(lit(10u32))),
        );
        let plan = LogicalPlanBuilder::from(left)
            .cross_join(right)?
            .filter(filter)?
            .build()?;

        assert_optimized_plan_eq_with_rewrite_predicate!(plan.clone(), @r"
        Inner Join:  Filter: test.a = d AND test.b > UInt32(1) OR test.b = e AND test.c < UInt32(10)
          Projection: test.a, test.b, test.c
            TableScan: test, full_filters=[test.b > UInt32(1) OR test.c < UInt32(10)]
          Projection: test1.a AS d, test1.a AS e
            TableScan: test1
        ")?;

        // Originally global state which can help to avoid duplicate Filters been generated and pushed down.
        // Now the global state is removed. Need to double confirm that avoid duplicate Filters.
        let optimized_plan = PushDownFilter::new()
            .rewrite(plan, &OptimizerContext::new())
            .expect("failed to optimize plan")
            .data;
        assert_optimized_plan_equal!(
            optimized_plan,
            @r"
        Inner Join:  Filter: test.a = d AND test.b > UInt32(1) OR test.b = e AND test.c < UInt32(10)
          Projection: test.a, test.b, test.c
            TableScan: test, full_filters=[test.b > UInt32(1) OR test.c < UInt32(10)]
          Projection: test1.a AS d, test1.a AS e
            TableScan: test1
        "
        )
    }

    #[test]
    fn left_semi_join() -> Result<()> {
        let left = test_table_scan_with_name("test1")?;
        let right_table_scan = test_table_scan_with_name("test2")?;
        let right = LogicalPlanBuilder::from(right_table_scan)
            .project(vec![col("a"), col("b")])?
            .build()?;
        let plan = LogicalPlanBuilder::from(left)
            .join(
                right,
                JoinType::LeftSemi,
                (
                    vec![Column::from_qualified_name("test1.a")],
                    vec![Column::from_qualified_name("test2.a")],
                ),
                None,
            )?
            .filter(col("test2.a").lt_eq(lit(1i64)))?
            .build()?;

        // not part of the test, just good to know:
        assert_snapshot!(plan,
        @r"
        Filter: test2.a <= Int64(1)
          LeftSemi Join: test1.a = test2.a
            TableScan: test1
            Projection: test2.a, test2.b
              TableScan: test2
        ",
        );
        // Inferred the predicate `test1.a <= Int64(1)` and push it down to the left side.
        assert_optimized_plan_equal!(
            plan,
            @r"
        Filter: test2.a <= Int64(1)
          LeftSemi Join: test1.a = test2.a
            TableScan: test1, full_filters=[test1.a <= Int64(1)]
            Projection: test2.a, test2.b
              TableScan: test2
        "
        )
    }

    #[test]
    fn left_semi_join_with_filters() -> Result<()> {
        let left = test_table_scan_with_name("test1")?;
        let right_table_scan = test_table_scan_with_name("test2")?;
        let right = LogicalPlanBuilder::from(right_table_scan)
            .project(vec![col("a"), col("b")])?
            .build()?;
        let plan = LogicalPlanBuilder::from(left)
            .join(
                right,
                JoinType::LeftSemi,
                (
                    vec![Column::from_qualified_name("test1.a")],
                    vec![Column::from_qualified_name("test2.a")],
                ),
                Some(
                    col("test1.b")
                        .gt(lit(1u32))
                        .and(col("test2.b").gt(lit(2u32))),
                ),
            )?
            .build()?;

        // not part of the test, just good to know:
        assert_snapshot!(plan,
        @r"
        LeftSemi Join: test1.a = test2.a Filter: test1.b > UInt32(1) AND test2.b > UInt32(2)
          TableScan: test1
          Projection: test2.a, test2.b
            TableScan: test2
        ",
        );
        // Both side will be pushed down.
        assert_optimized_plan_equal!(
            plan,
            @r"
        LeftSemi Join: test1.a = test2.a
          TableScan: test1, full_filters=[test1.b > UInt32(1)]
          Projection: test2.a, test2.b
            TableScan: test2, full_filters=[test2.b > UInt32(2)]
        "
        )
    }

    #[test]
    fn right_semi_join() -> Result<()> {
        let left = test_table_scan_with_name("test1")?;
        let right_table_scan = test_table_scan_with_name("test2")?;
        let right = LogicalPlanBuilder::from(right_table_scan)
            .project(vec![col("a"), col("b")])?
            .build()?;
        let plan = LogicalPlanBuilder::from(left)
            .join(
                right,
                JoinType::RightSemi,
                (
                    vec![Column::from_qualified_name("test1.a")],
                    vec![Column::from_qualified_name("test2.a")],
                ),
                None,
            )?
            .filter(col("test1.a").lt_eq(lit(1i64)))?
            .build()?;

        // not part of the test, just good to know:
        assert_snapshot!(plan,
        @r"
        Filter: test1.a <= Int64(1)
          RightSemi Join: test1.a = test2.a
            TableScan: test1
            Projection: test2.a, test2.b
              TableScan: test2
        ",
        );
        // Inferred the predicate `test2.a <= Int64(1)` and push it down to the right side.
        assert_optimized_plan_equal!(
            plan,
            @r"
        Filter: test1.a <= Int64(1)
          RightSemi Join: test1.a = test2.a
            TableScan: test1
            Projection: test2.a, test2.b
              TableScan: test2, full_filters=[test2.a <= Int64(1)]
        "
        )
    }

    #[test]
    fn right_semi_join_with_filters() -> Result<()> {
        let left = test_table_scan_with_name("test1")?;
        let right_table_scan = test_table_scan_with_name("test2")?;
        let right = LogicalPlanBuilder::from(right_table_scan)
            .project(vec![col("a"), col("b")])?
            .build()?;
        let plan = LogicalPlanBuilder::from(left)
            .join(
                right,
                JoinType::RightSemi,
                (
                    vec![Column::from_qualified_name("test1.a")],
                    vec![Column::from_qualified_name("test2.a")],
                ),
                Some(
                    col("test1.b")
                        .gt(lit(1u32))
                        .and(col("test2.b").gt(lit(2u32))),
                ),
            )?
            .build()?;

        // not part of the test, just good to know:
        assert_snapshot!(plan,
        @r"
        RightSemi Join: test1.a = test2.a Filter: test1.b > UInt32(1) AND test2.b > UInt32(2)
          TableScan: test1
          Projection: test2.a, test2.b
            TableScan: test2
        ",
        );
        // Both side will be pushed down.
        assert_optimized_plan_equal!(
            plan,
            @r"
        RightSemi Join: test1.a = test2.a
          TableScan: test1, full_filters=[test1.b > UInt32(1)]
          Projection: test2.a, test2.b
            TableScan: test2, full_filters=[test2.b > UInt32(2)]
        "
        )
    }

    #[test]
    fn left_anti_join() -> Result<()> {
        let table_scan = test_table_scan_with_name("test1")?;
        let left = LogicalPlanBuilder::from(table_scan)
            .project(vec![col("a"), col("b")])?
            .build()?;
        let right_table_scan = test_table_scan_with_name("test2")?;
        let right = LogicalPlanBuilder::from(right_table_scan)
            .project(vec![col("a"), col("b")])?
            .build()?;
        let plan = LogicalPlanBuilder::from(left)
            .join(
                right,
                JoinType::LeftAnti,
                (
                    vec![Column::from_qualified_name("test1.a")],
                    vec![Column::from_qualified_name("test2.a")],
                ),
                None,
            )?
            .filter(col("test2.a").gt(lit(2u32)))?
            .build()?;

        // not part of the test, just good to know:
        assert_snapshot!(plan,
        @r"
        Filter: test2.a > UInt32(2)
          LeftAnti Join: test1.a = test2.a
            Projection: test1.a, test1.b
              TableScan: test1
            Projection: test2.a, test2.b
              TableScan: test2
        ",
        );
        // For left anti, filter of the right side filter can be pushed down.
        assert_optimized_plan_equal!(
            plan,
            @r"
        Filter: test2.a > UInt32(2)
          LeftAnti Join: test1.a = test2.a
            Projection: test1.a, test1.b
              TableScan: test1, full_filters=[test1.a > UInt32(2)]
            Projection: test2.a, test2.b
              TableScan: test2
        "
        )
    }

    /// Regression test: for a null-aware LeftAnti join (the shape produced by
    /// `NOT IN` with a nullable subquery), a right-side predicate must NOT be
    /// inferred onto the join. Inference would push a null-rejecting predicate
    /// to the subquery side, dropping its NULL rows and breaking the
    /// three-valued `NOT IN` semantics.
    #[test]
    fn null_aware_left_anti_join_no_inferred_pushdown() -> Result<()> {
        let table_scan = test_table_scan_with_name("test1")?;
        let left = LogicalPlanBuilder::from(table_scan)
            .project(vec![col("a"), col("b")])?
            .build()?;
        let right_table_scan = test_table_scan_with_name("test2")?;
        let right = LogicalPlanBuilder::from(right_table_scan)
            .project(vec![col("a"), col("b")])?
            .build()?;
        let plan = LogicalPlanBuilder::from(left)
            .join_detailed_with_options(
                right,
                JoinType::LeftAnti,
                (
                    vec![Column::from_qualified_name("test1.a")],
                    vec![Column::from_qualified_name("test2.a")],
                ),
                None,
                datafusion_common::NullEquality::NullEqualsNothing,
                true,
            )?
            .filter(col("test1.a").gt(lit(2u32)))?
            .build()?;

        // The left-side filter is pushed to the left input, but — unlike the
        // non-null-aware `left_anti_join` test — no `test2.a > 2` predicate is
        // inferred onto the right/subquery side.
        assert_optimized_plan_equal!(
            plan,
            @r"
        LeftAnti Join: test1.a = test2.a null_aware
          Projection: test1.a, test1.b
            TableScan: test1, full_filters=[test1.a > UInt32(2)]
          Projection: test2.a, test2.b
            TableScan: test2
        "
        )
    }

    /// Regression test for a null-aware LeftAnti join whose join filter only
    /// references the subquery side, the shape produced by
    /// `<constant> NOT IN (<subquery>)`. Pushing that filter into the right
    /// input would drop the subquery's NULL rows before the join can observe
    /// them, so `NOT IN` would wrongly evaluate to TRUE instead of UNKNOWN.
    #[test]
    fn null_aware_left_anti_join_keeps_right_only_join_filter() -> Result<()> {
        let table_scan = test_table_scan_with_name("test1")?;
        let left = LogicalPlanBuilder::from(table_scan)
            .project(vec![col("a"), col("b")])?
            .build()?;
        let right_table_scan = test_table_scan_with_name("test2")?;
        let right = LogicalPlanBuilder::from(right_table_scan)
            .project(vec![col("a"), col("b")])?
            .build()?;
        let plan = LogicalPlanBuilder::from(left)
            .join_detailed_with_options(
                right,
                JoinType::LeftAnti,
                (Vec::<Column>::new(), Vec::<Column>::new()),
                Some(lit(3u32).eq(col("test2.a"))),
                datafusion_common::NullEquality::NullEqualsNothing,
                true,
            )?
            .build()?;

        // `UInt32(3) = test2.a` stays on the join: it must not become a
        // `TableScan: test2, full_filters=[...]`.
        assert_optimized_plan_equal!(
            plan,
            @r"
        LeftAnti Join:  Filter: UInt32(3) = test2.a null_aware
          Projection: test1.a, test1.b
            TableScan: test1
          Projection: test2.a, test2.b
            TableScan: test2
        "
        )
    }

    #[test]
    fn left_anti_join_with_filters() -> Result<()> {
        let table_scan = test_table_scan_with_name("test1")?;
        let left = LogicalPlanBuilder::from(table_scan)
            .project(vec![col("a"), col("b")])?
            .build()?;
        let right_table_scan = test_table_scan_with_name("test2")?;
        let right = LogicalPlanBuilder::from(right_table_scan)
            .project(vec![col("a"), col("b")])?
            .build()?;
        let plan = LogicalPlanBuilder::from(left)
            .join(
                right,
                JoinType::LeftAnti,
                (
                    vec![Column::from_qualified_name("test1.a")],
                    vec![Column::from_qualified_name("test2.a")],
                ),
                Some(
                    col("test1.b")
                        .gt(lit(1u32))
                        .and(col("test2.b").gt(lit(2u32))),
                ),
            )?
            .build()?;

        // not part of the test, just good to know:
        assert_snapshot!(plan,
        @r"
        LeftAnti Join: test1.a = test2.a Filter: test1.b > UInt32(1) AND test2.b > UInt32(2)
          Projection: test1.a, test1.b
            TableScan: test1
          Projection: test2.a, test2.b
            TableScan: test2
        ",
        );
        // For left anti, filter of the right side filter can be pushed down.
        assert_optimized_plan_equal!(
            plan,
            @r"
        LeftAnti Join: test1.a = test2.a Filter: test1.b > UInt32(1)
          Projection: test1.a, test1.b
            TableScan: test1
          Projection: test2.a, test2.b
            TableScan: test2, full_filters=[test2.b > UInt32(2)]
        "
        )
    }

    #[test]
    fn right_anti_join() -> Result<()> {
        let table_scan = test_table_scan_with_name("test1")?;
        let left = LogicalPlanBuilder::from(table_scan)
            .project(vec![col("a"), col("b")])?
            .build()?;
        let right_table_scan = test_table_scan_with_name("test2")?;
        let right = LogicalPlanBuilder::from(right_table_scan)
            .project(vec![col("a"), col("b")])?
            .build()?;
        let plan = LogicalPlanBuilder::from(left)
            .join(
                right,
                JoinType::RightAnti,
                (
                    vec![Column::from_qualified_name("test1.a")],
                    vec![Column::from_qualified_name("test2.a")],
                ),
                None,
            )?
            .filter(col("test1.a").gt(lit(2u32)))?
            .build()?;

        // not part of the test, just good to know:
        assert_snapshot!(plan,
        @r"
        Filter: test1.a > UInt32(2)
          RightAnti Join: test1.a = test2.a
            Projection: test1.a, test1.b
              TableScan: test1
            Projection: test2.a, test2.b
              TableScan: test2
        ",
        );
        // For right anti, filter of the left side can be pushed down.
        assert_optimized_plan_equal!(
            plan,
            @r"
        Filter: test1.a > UInt32(2)
          RightAnti Join: test1.a = test2.a
            Projection: test1.a, test1.b
              TableScan: test1
            Projection: test2.a, test2.b
              TableScan: test2, full_filters=[test2.a > UInt32(2)]
        "
        )
    }

    #[test]
    fn right_anti_join_with_filters() -> Result<()> {
        let table_scan = test_table_scan_with_name("test1")?;
        let left = LogicalPlanBuilder::from(table_scan)
            .project(vec![col("a"), col("b")])?
            .build()?;
        let right_table_scan = test_table_scan_with_name("test2")?;
        let right = LogicalPlanBuilder::from(right_table_scan)
            .project(vec![col("a"), col("b")])?
            .build()?;
        let plan = LogicalPlanBuilder::from(left)
            .join(
                right,
                JoinType::RightAnti,
                (
                    vec![Column::from_qualified_name("test1.a")],
                    vec![Column::from_qualified_name("test2.a")],
                ),
                Some(
                    col("test1.b")
                        .gt(lit(1u32))
                        .and(col("test2.b").gt(lit(2u32))),
                ),
            )?
            .build()?;

        // not part of the test, just good to know:
        assert_snapshot!(plan,
        @r"
        RightAnti Join: test1.a = test2.a Filter: test1.b > UInt32(1) AND test2.b > UInt32(2)
          Projection: test1.a, test1.b
            TableScan: test1
          Projection: test2.a, test2.b
            TableScan: test2
        ",
        );
        // For right anti, filter of the left side can be pushed down.
        assert_optimized_plan_equal!(
            plan,
            @r"
        RightAnti Join: test1.a = test2.a Filter: test2.b > UInt32(2)
          Projection: test1.a, test1.b
            TableScan: test1, full_filters=[test1.b > UInt32(1)]
          Projection: test2.a, test2.b
            TableScan: test2
        "
        )
    }

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct TestScalarUDF {
        signature: Signature,
    }

    impl ScalarUDFImpl for TestScalarUDF {
        fn name(&self) -> &str {
            "TestScalarUDF"
        }

        fn signature(&self) -> &Signature {
            &self.signature
        }

        fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
            Ok(DataType::Int32)
        }

        fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
            Ok(ColumnarValue::Scalar(ScalarValue::from(1)))
        }
    }

    #[test]
    fn test_push_down_volatile_function_in_aggregate() -> Result<()> {
        // SELECT t.a, t.r FROM (SELECT a, sum(b),  TestScalarUDF()+1 AS r FROM test1 GROUP BY a) AS t WHERE t.a > 5 AND t.r > 0.5;
        let table_scan = test_table_scan_with_name("test1")?;
        let fun = ScalarUDF::new_from_impl(TestScalarUDF {
            signature: Signature::exact(vec![], Volatility::Volatile),
        });
        let expr = Expr::ScalarFunction(ScalarFunction::new_udf(Arc::new(fun), vec![]));

        let plan = LogicalPlanBuilder::from(table_scan)
            .aggregate(vec![col("a")], vec![sum(col("b"))])?
            .project(vec![col("a"), sum(col("b")), add(expr, lit(1)).alias("r")])?
            .alias("t")?
            .filter(col("t.a").gt(lit(5)).and(col("t.r").gt(lit(0.5))))?
            .project(vec![col("t.a"), col("t.r")])?
            .build()?;

        assert_snapshot!(plan,
        @r"
        Projection: t.a, t.r
          Filter: t.a > Int32(5) AND t.r > Float64(0.5)
            SubqueryAlias: t
              Projection: test1.a, sum(test1.b), TestScalarUDF() + Int32(1) AS r
                Aggregate: groupBy=[[test1.a]], aggr=[[sum(test1.b)]]
                  TableScan: test1
        ",
        );
        assert_optimized_plan_equal!(
            plan,
            @r"
        Projection: t.a, t.r
          SubqueryAlias: t
            Filter: r > Float64(0.5)
              Projection: test1.a, sum(test1.b), TestScalarUDF() + Int32(1) AS r
                Aggregate: groupBy=[[test1.a]], aggr=[[sum(test1.b)]]
                  TableScan: test1, full_filters=[test1.a > Int32(5)]
        "
        )
    }

    #[test]
    fn test_filter_on_volatile_group_key_not_pushed_below_aggregate() -> Result<()> {
        // SELECT r, sum(b) FROM test1 GROUP BY a, TestScalarUDF() + 1 AS r HAVING a > 5 AND r > 0.5
        let table_scan = test_table_scan_with_name("test1")?;
        let fun = ScalarUDF::new_from_impl(TestScalarUDF {
            signature: Signature::exact(vec![], Volatility::Volatile),
        });
        let expr = Expr::ScalarFunction(ScalarFunction::new_udf(Arc::new(fun), vec![]));

        let plan = LogicalPlanBuilder::from(table_scan)
            .aggregate(
                vec![col("a"), add(expr, lit(1)).alias("r")],
                vec![sum(col("b"))],
            )?
            .filter(col("a").gt(lit(5)).and(col("r").gt(lit(0.5))))?
            .build()?;

        // `a > 5` is pushed below the aggregate, `r > 0.5` must stay above it
        assert_optimized_plan_equal!(
            plan,
            @r"
        Filter: r > Float64(0.5)
          Aggregate: groupBy=[[test1.a, TestScalarUDF() + Int32(1) AS r]], aggr=[[sum(test1.b)]]
            TableScan: test1, full_filters=[test1.a > Int32(5)]
        "
        )
    }

    #[test]
    fn test_push_down_volatile_function_in_join() -> Result<()> {
        // SELECT t.a, t.r FROM (SELECT test1.a AS a, TestScalarUDF() AS r FROM test1 join test2 ON test1.a = test2.a) AS t WHERE t.r > 0.5;
        let table_scan = test_table_scan_with_name("test1")?;
        let fun = ScalarUDF::new_from_impl(TestScalarUDF {
            signature: Signature::exact(vec![], Volatility::Volatile),
        });
        let expr = Expr::ScalarFunction(ScalarFunction::new_udf(Arc::new(fun), vec![]));
        let left = LogicalPlanBuilder::from(table_scan).build()?;
        let right_table_scan = test_table_scan_with_name("test2")?;
        let right = LogicalPlanBuilder::from(right_table_scan).build()?;
        let plan = LogicalPlanBuilder::from(left)
            .join(
                right,
                JoinType::Inner,
                (
                    vec![Column::from_qualified_name("test1.a")],
                    vec![Column::from_qualified_name("test2.a")],
                ),
                None,
            )?
            .project(vec![col("test1.a").alias("a"), expr.alias("r")])?
            .alias("t")?
            .filter(col("t.r").gt(lit(0.8)))?
            .project(vec![col("t.a"), col("t.r")])?
            .build()?;

        assert_snapshot!(plan,
        @r"
        Projection: t.a, t.r
          Filter: t.r > Float64(0.8)
            SubqueryAlias: t
              Projection: test1.a AS a, TestScalarUDF() AS r
                Inner Join: test1.a = test2.a
                  TableScan: test1
                  TableScan: test2
        ",
        );
        assert_optimized_plan_equal!(
            plan,
            @r"
        Projection: t.a, t.r
          SubqueryAlias: t
            Filter: r > Float64(0.8)
              Projection: test1.a AS a, TestScalarUDF() AS r
                Inner Join: test1.a = test2.a
                  TableScan: test1
                  TableScan: test2
        "
        )
    }

    #[test]
    fn test_push_down_volatile_table_scan() -> Result<()> {
        // SELECT test.a, test.b FROM test as t WHERE TestScalarUDF() > 0.1;
        let table_scan = test_table_scan()?;
        let fun = ScalarUDF::new_from_impl(TestScalarUDF {
            signature: Signature::exact(vec![], Volatility::Volatile),
        });
        let expr = Expr::ScalarFunction(ScalarFunction::new_udf(Arc::new(fun), vec![]));
        let plan = LogicalPlanBuilder::from(table_scan)
            .project(vec![col("a"), col("b")])?
            .filter(expr.gt(lit(0.1)))?
            .build()?;

        assert_snapshot!(plan,
        @r"
        Filter: TestScalarUDF() > Float64(0.1)
          Projection: test.a, test.b
            TableScan: test
        ",
        );
        assert_optimized_plan_equal!(
            plan,
            @r"
        Projection: test.a, test.b
          Filter: TestScalarUDF() > Float64(0.1)
            TableScan: test
        "
        )
    }

    #[test]
    fn test_push_down_volatile_mixed_table_scan() -> Result<()> {
        // SELECT test.a, test.b FROM test as t WHERE TestScalarUDF() > 0.1 and test.a > 5 and test.b > 10;
        let table_scan = test_table_scan()?;
        let fun = ScalarUDF::new_from_impl(TestScalarUDF {
            signature: Signature::exact(vec![], Volatility::Volatile),
        });
        let expr = Expr::ScalarFunction(ScalarFunction::new_udf(Arc::new(fun), vec![]));
        let plan = LogicalPlanBuilder::from(table_scan)
            .project(vec![col("a"), col("b")])?
            .filter(
                expr.gt(lit(0.1))
                    .and(col("t.a").gt(lit(5)))
                    .and(col("t.b").gt(lit(10))),
            )?
            .build()?;

        assert_snapshot!(plan,
        @r"
        Filter: TestScalarUDF() > Float64(0.1) AND t.a > Int32(5) AND t.b > Int32(10)
          Projection: test.a, test.b
            TableScan: test
        ",
        );
        assert_optimized_plan_equal!(
            plan,
            @r"
        Projection: test.a, test.b
          Filter: TestScalarUDF() > Float64(0.1)
            TableScan: test, full_filters=[t.a > Int32(5), t.b > Int32(10)]
        "
        )
    }

    #[test]
    fn test_push_down_volatile_mixed_unsupported_table_scan() -> Result<()> {
        // SELECT test.a, test.b FROM test as t WHERE TestScalarUDF() > 0.1 and test.a > 5 and test.b > 10;
        let fun = ScalarUDF::new_from_impl(TestScalarUDF {
            signature: Signature::exact(vec![], Volatility::Volatile),
        });
        let expr = Expr::ScalarFunction(ScalarFunction::new_udf(Arc::new(fun), vec![]));
        let plan = table_scan_with_pushdown_provider_builder(
            TableProviderFilterPushDown::Unsupported,
            vec![],
            None,
        )?
        .project(vec![col("a"), col("b")])?
        .filter(
            expr.gt(lit(0.1))
                .and(col("t.a").gt(lit(5)))
                .and(col("t.b").gt(lit(10))),
        )?
        .build()?;

        assert_snapshot!(plan,
        @r"
        Filter: TestScalarUDF() > Float64(0.1) AND t.a > Int32(5) AND t.b > Int32(10)
          Projection: a, b
            TableScan: test
        ",
        );
        assert_optimized_plan_equal!(
            plan,
            @r"
        Projection: a, b
          Filter: TestScalarUDF() > Float64(0.1) AND t.a > Int32(5) AND t.b > Int32(10)
            TableScan: test
        "
        )
    }

    #[test]
    fn test_push_down_filter_to_user_defined_node() -> Result<()> {
        // Define a custom user-defined logical node
        #[derive(Debug, Hash, Eq, PartialEq)]
        struct TestUserNode {
            schema: DFSchemaRef,
        }

        impl PartialOrd for TestUserNode {
            fn partial_cmp(&self, _other: &Self) -> Option<Ordering> {
                None
            }
        }

        impl TestUserNode {
            fn new() -> Self {
                let schema = Arc::new(
                    DFSchema::new_with_metadata(
                        vec![(None, Field::new("a", DataType::Int64, false).into())],
                        Metadata::new(),
                    )
                    .unwrap(),
                );

                Self { schema }
            }
        }

        impl UserDefinedLogicalNodeCore for TestUserNode {
            fn name(&self) -> &str {
                "test_node"
            }

            fn inputs(&self) -> Vec<&LogicalPlan> {
                vec![]
            }

            fn schema(&self) -> &DFSchemaRef {
                &self.schema
            }

            fn expressions(&self) -> Vec<Expr> {
                vec![]
            }

            fn fmt_for_explain(&self, f: &mut Formatter) -> std::fmt::Result {
                write!(f, "TestUserNode")
            }

            fn with_exprs_and_inputs(
                &self,
                exprs: Vec<Expr>,
                inputs: Vec<LogicalPlan>,
            ) -> Result<Self> {
                assert!(exprs.is_empty());
                assert!(inputs.is_empty());
                Ok(Self {
                    schema: Arc::clone(&self.schema),
                })
            }
        }

        // Create a node and build a plan with a filter
        let node = LogicalPlan::Extension(Extension {
            node: Arc::new(TestUserNode::new()),
        });

        let plan = LogicalPlanBuilder::from(node).filter(lit(false))?.build()?;

        // Check the original plan format (not part of the test assertions)
        assert_snapshot!(plan,
        @r"
        Filter: Boolean(false)
          TestUserNode
        ",
        );
        // An impossible filter eliminates even a leaf extension before pushdown.
        assert_optimized_plan_equal!(plan, @"EmptyRelation: rows=0")
    }

    /// Test that filters are NOT pushed through MoveTowardsLeafNodes projections.
    /// These are cheap expressions (like get_field) where re-inlining into a filter
    /// has no benefit and causes optimizer instability — ExtractLeafExpressions will
    /// undo the push-down, creating an infinite loop that runs until the iteration
    /// limit is hit.
    #[test]
    fn filter_not_pushed_through_move_towards_leaves_projection() -> Result<()> {
        let table_scan = test_table_scan()?;

        // Create a projection with a MoveTowardsLeafNodes expression
        let proj = LogicalPlanBuilder::from(table_scan)
            .project(vec![
                leaf_udf_expr(col("a")).alias("val"),
                col("b"),
                col("c"),
            ])?
            .build()?;

        // Put a filter on the MoveTowardsLeafNodes column
        let plan = LogicalPlanBuilder::from(proj)
            .filter(col("val").gt(lit(150i64)))?
            .build()?;

        // Filter should NOT be pushed through — val maps to a MoveTowardsLeafNodes expr
        assert_optimized_plan_equal!(
            plan,
            @r"
        Filter: val > Int64(150)
          Projection: leaf_udf(test.a) AS val, test.b, test.c
            TableScan: test
        "
        )
    }

    /// Test mixed predicates: Column predicate pushed, MoveTowardsLeafNodes kept.
    #[test]
    fn filter_mixed_predicates_partial_push() -> Result<()> {
        let table_scan = test_table_scan()?;

        // Create a projection with both MoveTowardsLeafNodes and Column expressions
        let proj = LogicalPlanBuilder::from(table_scan)
            .project(vec![
                leaf_udf_expr(col("a")).alias("val"),
                col("b"),
                col("c"),
            ])?
            .build()?;

        // Filter with both: val > 150 (MoveTowardsLeafNodes) AND b > 5 (Column)
        let plan = LogicalPlanBuilder::from(proj)
            .filter(col("val").gt(lit(150i64)).and(col("b").gt(lit(5i64))))?
            .build()?;

        // val > 150 should be kept above, b > 5 should be pushed through
        assert_optimized_plan_equal!(
            plan,
            @r"
        Filter: val > Int64(150)
          Projection: leaf_udf(test.a) AS val, test.b, test.c
            TableScan: test, full_filters=[test.b > Int64(5)]
        "
        )
    }

    /// A predicate above a pure extraction projection that reads only
    /// pass-through columns reaches the scan, and the projection stays next to
    /// the scan.
    ///
    /// The filter node itself does not move below the projection, because
    /// `PushDownLeafProjections` would move the projection back below it on
    /// every optimizer pass. See
    /// <https://github.com/apache/datafusion/issues/14540> and the module
    /// documentation.
    #[test]
    fn filter_above_pure_extraction_projection_reaches_the_scan() -> Result<()> {
        let table_scan = test_table_scan()?;

        // The shape `ExtractLeafExpressions` produces: one extraction alias
        // plus pass-through columns.
        let proj = LogicalPlanBuilder::from(table_scan)
            .project(vec![
                leaf_udf_expr(col("a")).alias("__datafusion_extracted_1"),
                col("b"),
                col("c"),
            ])?
            .build()?;

        // The filter does not move below the projection, but `b` is a
        // pass-through column, so the predicate reaches the scan. The source
        // applies it exactly, so no filter node is left.
        let plan = LogicalPlanBuilder::from(proj)
            .filter(col("b").gt(lit(5i64)))?
            .build()?;

        assert_optimized_plan_equal!(
            plan,
            @r"
        Projection: leaf_udf(test.a) AS __datafusion_extracted_1, test.b, test.c
          TableScan: test, full_filters=[test.b > Int64(5)]
        "
        )
    }

    /// A filter above a pure extraction projection over a source that applies
    /// predicates inexactly.
    fn filter_above_extraction_projection_over_inexact_source() -> Result<LogicalPlan> {
        let proj = table_scan_with_pushdown_provider_builder(
            TableProviderFilterPushDown::Inexact,
            vec![],
            None,
        )?
        .project(vec![
            leaf_udf_expr(col("a")).alias("__datafusion_extracted_1"),
            col("b"),
        ])?
        .build()?;
        LogicalPlanBuilder::from(proj)
            .filter(
                col("b")
                    .gt(lit(5i64))
                    .and(col("__datafusion_extracted_1").eq(lit(1i64))),
            )?
            .build()
    }

    #[test]
    fn inexact_predicate_above_pure_extraction_projection_reaches_the_scan() -> Result<()>
    {
        // The scan records the pass-through predicate. Both predicates stay in
        // the filter above the projection: one because the source applies it
        // inexactly, the other because it reads an extracted alias. They keep
        // their order.
        assert_optimized_plan_equal!(
            filter_above_extraction_projection_over_inexact_source()?,
            @r"
        Filter: b > Int64(5) AND __datafusion_extracted_1 = Int64(1)
          Projection: leaf_udf(a) AS __datafusion_extracted_1, b
            TableScan: test, partial_filters=[b > Int64(5)]
        "
        )
    }

    fn filter_above_extraction_projection_over_mixed_source() -> Result<LogicalPlan> {
        let source = PerPredicatePushDownProvider;
        let scan = LogicalPlan::TableScan(TableScan {
            table_name: "test".into(),
            filters: vec![],
            projected_schema: Arc::new(DFSchema::try_from(source.schema())?),
            projection: None,
            source: Arc::new(source),
            fetch: None,
            skip: None,
            statistics_requests: Box::default(),
        });
        let proj = LogicalPlanBuilder::from(scan)
            .project(vec![
                leaf_udf_expr(col("a")).alias("__datafusion_extracted_1"),
                col("a"),
                col("b"),
            ])?
            .build()?;
        LogicalPlanBuilder::from(proj)
            .filter(
                col("b")
                    .is_not_null()
                    .and(col("__datafusion_extracted_1").eq(lit(1i64)))
                    .and(col("a").gt(lit(2i64)))
                    .and(col("b").eq(lit(1i64))),
            )?
            .build()
    }

    #[test]
    fn mixed_acceptance_above_pure_extraction_projection() -> Result<()> {
        // `b = 1` is exact and leaves the filter. `a > 2` is inexact, so the
        // scan records it and the filter keeps it. `b IS NOT NULL` is
        // unsupported and stays in the filter only. The predicate on the
        // extracted alias is never offered to the scan. The residual
        // predicates keep their order.
        let plan = filter_above_extraction_projection_over_mixed_source()?;
        assert_optimized_plan_equal!(plan, @"
        Filter: b IS NOT NULL AND __datafusion_extracted_1 = Int64(1) AND a > Int64(2)
          Projection: leaf_udf(a) AS __datafusion_extracted_1, a, b
            TableScan: test, full_filters=[b = Int64(1)], partial_filters=[a > Int64(2)]
        ")?;

        let rule = PushDownFilter::new();
        let config = OptimizerContext::new();
        let once = rule.rewrite(
            filter_above_extraction_projection_over_mixed_source()?,
            &config,
        )?;
        assert!(once.transformed);
        let twice = rule.rewrite(once.data.clone(), &config)?;
        assert!(!twice.transformed);
        assert_eq!(twice.data, once.data);
        Ok(())
    }

    #[test]
    fn pushdown_into_scan_below_extraction_projection_is_a_fixed_point() -> Result<()> {
        let rule = PushDownFilter::new();
        let config = OptimizerContext::new();
        let once = rule.rewrite(
            filter_above_extraction_projection_over_inexact_source()?,
            &config,
        )?;
        assert!(once.transformed);
        let twice = rule.rewrite(once.data.clone(), &config)?;
        assert!(!twice.transformed);
        assert_eq!(twice.data, once.data);
        Ok(())
    }

    #[test]
    fn unsupported_predicate_stays_above_pure_extraction_projection() -> Result<()> {
        let proj = table_scan_with_pushdown_provider_builder(
            TableProviderFilterPushDown::Unsupported,
            vec![],
            None,
        )?
        .project(vec![
            leaf_udf_expr(col("a")).alias("__datafusion_extracted_1"),
            col("b"),
        ])?
        .build()?;
        let plan = LogicalPlanBuilder::from(proj)
            .filter(col("b").gt(lit(5i64)))?
            .build()?;

        assert_optimized_plan_equal!(
            plan,
            @r"
        Filter: b > Int64(5)
          Projection: leaf_udf(a) AS __datafusion_extracted_1, b
            TableScan: test
        "
        )
    }

    /// Applies every predicate exactly, advertises skip pushdown, and counts
    /// the calls to `supports_filters_pushdown`.
    #[derive(Debug, Default)]
    struct CountingExactProvider {
        calls: AtomicUsize,
    }

    #[async_trait]
    impl TableSource for CountingExactProvider {
        fn schema(&self) -> SchemaRef {
            Arc::new(Schema::new(vec![
                Field::new("a", DataType::Int64, true),
                Field::new("b", DataType::Int64, true),
            ]))
        }

        fn supports_filters_pushdown(
            &self,
            filters: &[&Expr],
        ) -> Result<Vec<TableProviderFilterPushDown>> {
            self.calls.fetch_add(1, AtomicOrdering::Relaxed);
            Ok(vec![TableProviderFilterPushDown::Exact; filters.len()])
        }

        fn supports_skip_pushdown(&self) -> bool {
            true
        }
    }

    /// A filter on a pass-through column above a pure extraction projection
    /// over a scan of `source` with the given bounds.
    fn filter_above_extraction_projection_over_bounded_scan(
        source: &Arc<CountingExactProvider>,
        fetch: Option<usize>,
        skip: Option<usize>,
    ) -> Result<LogicalPlan> {
        let scan = LogicalPlan::TableScan(TableScan {
            table_name: "test".into(),
            filters: vec![],
            projected_schema: Arc::new(DFSchema::try_from(source.schema())?),
            projection: None,
            source: Arc::clone(source) as _,
            fetch,
            skip,
            statistics_requests: Box::default(),
        });
        LogicalPlanBuilder::from(scan)
            .project(vec![
                leaf_udf_expr(col("a")).alias("__datafusion_extracted_1"),
                col("b"),
            ])?
            .filter(col("b").gt(lit(5i64)))?
            .build()
    }

    /// The fetch of a scan applies after its filters, so a predicate above a
    /// pure extraction projection must not reach a scan with a fetch. The
    /// source would apply the predicate exactly, and the rule does not ask it.
    #[test]
    fn predicate_above_pure_extraction_projection_skips_scan_with_fetch() -> Result<()> {
        let source = Arc::new(CountingExactProvider::default());
        let plan = filter_above_extraction_projection_over_bounded_scan(
            &source,
            Some(10),
            None,
        )?;

        assert_optimized_plan_equal!(
            plan,
            @r"
        Filter: b > Int64(5)
          Projection: leaf_udf(a) AS __datafusion_extracted_1, b
            TableScan: test, fetch=10
        "
        )?;
        assert_eq!(source.calls.load(AtomicOrdering::Relaxed), 0);
        Ok(())
    }

    /// The skip of a scan applies after its filters, so a predicate above a
    /// pure extraction projection must not reach a scan with a skip. The
    /// source would apply the predicate exactly, and the rule does not ask it.
    #[test]
    fn predicate_above_pure_extraction_projection_skips_scan_with_skip() -> Result<()> {
        let source = Arc::new(CountingExactProvider::default());
        let plan =
            filter_above_extraction_projection_over_bounded_scan(&source, None, Some(1))?;

        assert_optimized_plan_equal!(plan, @"
        Filter: b > Int64(5)
          Projection: leaf_udf(a) AS __datafusion_extracted_1, b
            TableScan: test, skip=1
        ")?;
        assert_eq!(source.calls.load(AtomicOrdering::Relaxed), 0);
        Ok(())
    }

    /// A skip of zero drops no rows, so the predicate reaches the scan.
    #[test]
    fn predicate_above_pure_extraction_projection_reaches_scan_with_zero_skip()
    -> Result<()> {
        let source = Arc::new(CountingExactProvider::default());
        let plan =
            filter_above_extraction_projection_over_bounded_scan(&source, None, Some(0))?;

        assert_optimized_plan_equal!(plan, @"
        Projection: leaf_udf(a) AS __datafusion_extracted_1, b
          TableScan: test, full_filters=[b > Int64(5)], skip=0
        ")
    }

    /// Runs the default optimizer and returns, for each pass, the names of the
    /// rules that changed the plan in that pass.
    fn rules_that_changed_plan_per_pass(plan: LogicalPlan) -> Result<Vec<Vec<String>>> {
        let optimizer = Optimizer::new();
        let rules_per_pass = optimizer.rules.len();
        let mut previous = plan.display_indent().to_string();
        let mut calls = 0;
        let mut passes: Vec<Vec<String>> = vec![];
        optimizer.optimize(plan, &OptimizerContext::new(), |plan, rule| {
            if calls % rules_per_pass == 0 {
                passes.push(vec![]);
            }
            calls += 1;
            let current = plan.display_indent().to_string();
            if current != previous {
                passes.last_mut().unwrap().push(rule.name().to_string());
                previous = current;
            }
        })?;
        Ok(passes)
    }

    /// `PushDownFilter` and `PushDownLeafProjections` must not undo each other
    /// for a filter next to a pure extraction projection
    /// (<https://github.com/apache/datafusion/issues/14540>). The source does
    /// not absorb filters, so the `Filter` node stays in the plan. Also,
    /// `PushDownLeafProjections` must not split a projection that
    /// `OptimizeProjections` merges back. No rule may change the plan in the
    /// last optimizer pass.
    #[test]
    fn filter_and_extraction_projection_reach_fixed_point() -> Result<()> {
        let scan = || {
            table_scan_with_pushdown_provider_builder(
                TableProviderFilterPushDown::Unsupported,
                vec![],
                None,
            )
        };
        let simple = scan()?
            .filter(col("b").gt(lit(5)))?
            .project(vec![leaf_udf_expr(col("a"))])?
            .build()?;
        // Two filters, one of them on an extracted leaf.
        let two_filters = scan()?
            .filter(col("b").gt(lit(5)))?
            .filter(leaf_udf_expr(col("a")).eq(lit(1)))?
            .project(vec![leaf_udf_expr(col("a")), col("b")])?
            .build()?;

        // No filter: the extraction projection cannot move below the scan.
        let no_filter = LogicalPlanBuilder::from(test_table_scan()?)
            .project(vec![leaf_udf_expr(col("a"))])?
            .build()?;

        // Leaf expression above an Aggregate: the Aggregate blocks movement.
        let above_aggregate = LogicalPlanBuilder::from(test_table_scan_with_struct()?)
            .aggregate(vec![col("user")], vec![count(lit(1))])?
            .project(vec![
                leaf_udf_expr(col("user")).is_not_null().alias("has_name"),
                col("count(Int32(1))"),
            ])?
            .build()?;

        for plan in [simple, two_filters, no_filter, above_aggregate] {
            let passes = rules_that_changed_plan_per_pass(plan)?;
            let last = passes.last().unwrap();
            assert!(
                last.is_empty(),
                "rules changed the plan in the last pass: {passes:?}"
            );
        }
        Ok(())
    }

    /// A projection that mixes an extraction alias with a computed expression is
    /// not a pure extraction projection, so the filter still moves below it.
    #[test]
    fn filter_pushed_through_mixed_extraction_projection() -> Result<()> {
        let table_scan = test_table_scan()?;

        let proj = LogicalPlanBuilder::from(table_scan)
            .project(vec![
                leaf_udf_expr(col("a")).alias("__datafusion_extracted_1"),
                (col("b") + lit(1i64)).alias("b_plus"),
                col("c"),
            ])?
            .build()?;

        let plan = LogicalPlanBuilder::from(proj)
            .filter(col("c").gt(lit(5i64)))?
            .build()?;

        assert_optimized_plan_equal!(
            plan,
            @r"
        Projection: leaf_udf(test.a) AS __datafusion_extracted_1, test.b + Int64(1) AS b_plus, test.c
          TableScan: test, full_filters=[test.c > Int64(5)]
        "
        )
    }

    #[test]
    fn filter_not_pushed_down_through_table_scan_with_fetch() -> Result<()> {
        let scan = test_table_scan()?;
        let scan_with_fetch = match scan {
            LogicalPlan::TableScan(scan) => LogicalPlan::TableScan(TableScan {
                fetch: Some(10),
                ..scan
            }),
            _ => unreachable!(),
        };
        let plan = LogicalPlanBuilder::from(scan_with_fetch)
            .filter(col("a").gt(lit(10i64)))?
            .build()?;
        // Filter must NOT be pushed into the table scan when it has a fetch (limit)
        assert_optimized_plan_equal!(
            plan,
            @r"
        Filter: test.a > Int64(10)
          TableScan: test, fetch=10
        "
        )
    }

    #[test]
    fn filter_not_pushed_down_through_table_scan_with_skip() -> Result<()> {
        let LogicalPlan::TableScan(scan) = test_table_scan()? else {
            unreachable!()
        };
        let scan_with_skip = LogicalPlan::TableScan(TableScan {
            skip: Some(3),
            ..scan
        });
        let plan = LogicalPlanBuilder::from(scan_with_skip)
            .filter(col("a").gt(lit(10i64)))?
            .build()?;
        assert_optimized_plan_equal!(
            plan,
            @r"
        Filter: test.a > Int64(10)
          TableScan: test, skip=3
        "
        )
    }

    #[test]
    fn filter_push_down_through_sort_without_fetch() -> Result<()> {
        let table_scan = test_table_scan()?;
        let plan = LogicalPlanBuilder::from(table_scan)
            .sort(vec![col("a").sort(true, true)])?
            .filter(col("a").gt(lit(10i64)))?
            .build()?;
        // Filter should be pushed below the sort
        assert_optimized_plan_equal!(
            plan,
            @r"
        Sort: test.a ASC NULLS FIRST
          TableScan: test, full_filters=[test.a > Int64(10)]
        "
        )
    }

    #[test]
    fn filter_not_pushed_down_through_sort_with_fetch() -> Result<()> {
        let table_scan = test_table_scan()?;
        let plan = LogicalPlanBuilder::from(table_scan)
            .sort_with_limit(vec![col("a").sort(true, true)], Some(5))?
            .filter(col("a").gt(lit(10i64)))?
            .build()?;
        // Filter must NOT be pushed below the sort when it has a fetch (limit),
        // because the limit should apply before the filter.
        assert_optimized_plan_equal!(
            plan,
            @r"
        Filter: test.a > Int64(10)
          Sort: test.a ASC NULLS FIRST, fetch=5
            TableScan: test
        "
        )
    }

    fn balanced_or(mut exprs: Vec<Expr>) -> Expr {
        while exprs.len() > 1 {
            let mut next = Vec::with_capacity(exprs.len().div_ceil(2));
            let mut iter = exprs.into_iter();
            while let Some(lhs) = iter.next() {
                if let Some(rhs) = iter.next() {
                    next.push(or(lhs, rhs));
                } else {
                    next.push(lhs);
                }
            }
            exprs = next;
        }
        exprs.pop().unwrap()
    }

    fn optimize_push_down_filter(plan: LogicalPlan) -> Result<LogicalPlan> {
        let optimizer = Optimizer::with_rules(vec![Arc::new(PushDownFilter::new())]);
        optimizer.optimize(plan, &OptimizerContext::new(), |_, _| {})
    }

    fn assert_filter_over_projection_scan<'a>(
        plan: &'a LogicalPlan,
        expected_scan_filters: &[Expr],
    ) -> &'a TableScan {
        let LogicalPlan::Filter(outer_filter) = plan else {
            panic!("expected outer Filter above Projection, got:\n{plan}");
        };
        let LogicalPlan::Projection(proj) = outer_filter.input.as_ref() else {
            panic!("expected Projection under outer Filter, got:\n{plan}");
        };
        let LogicalPlan::TableScan(scan) = proj.input.as_ref() else {
            panic!("expected TableScan under Projection, got:\n{plan}");
        };
        assert_eq!(scan.filters, expected_scan_filters);
        scan
    }

    fn assert_projection_over_scan(plan: &LogicalPlan) -> &TableScan {
        let LogicalPlan::Projection(proj) = plan else {
            panic!("expected top-level Projection, got:\n{plan}");
        };
        let LogicalPlan::TableScan(scan) = proj.input.as_ref() else {
            panic!("expected TableScan under Projection, got:\n{plan}");
        };
        scan
    }

    /// The plan with the weaker predicates pushed below the projection, with and
    /// without a branch on a plain column (`b = 999`). `u` and `v` have 15
    /// nodes each, so 5 branches are over the limit.
    fn weakened_filter_plan(plain_branch: bool) -> Result<LogicalPlan> {
        let sum = |c: &str, from: i32| {
            (from..from + 4)
                .map(|k| col(c) * lit(k))
                .reduce(|acc, e| acc + e)
                .unwrap()
        };
        let branches = (0..5i32)
            .map(|i| {
                col("u")
                    .eq(lit(i))
                    .and(col("v").eq(lit(i)).or(col("v").eq(lit(i + 1))))
            })
            .collect();
        let mut predicate = balanced_or(branches);
        if plain_branch {
            predicate = col("b").eq(lit(999i32)).or(predicate);
        }
        table_scan_with_pushdown_provider_builder(
            TableProviderFilterPushDown::Unsupported,
            vec![],
            None,
        )?
        .project(vec![
            sum("a", 2).alias("u"),
            sum("b", 6).alias("v"),
            col("b"),
        ])?
        .filter(predicate)?
        .project(vec![col("u"), col("v")])?
        .build()
    }

    /// The weaker predicates pushed below the projection must not change on
    /// later optimizer passes, with and without a branch on a plain column.
    #[test]
    fn weakened_filter_reaches_fixed_point() -> Result<()> {
        let optimize = |plan: LogicalPlan| {
            Optimizer::new().optimize(plan, &OptimizerContext::new(), |_, _| {})
        };

        let plan = weakened_filter_plan(false)?;
        assert_snapshot!(optimize(plan.clone())?, @r"
        Filter: u = Int32(0) AND v IN ([Int32(0), Int32(1)]) OR u = Int32(1) AND v IN ([Int32(1), Int32(2)]) OR u = Int32(2) AND v IN ([Int32(2), Int32(3)]) OR u = Int32(3) AND v IN ([Int32(3), Int32(4)]) OR u = Int32(4) AND v IN ([Int32(4), Int32(5)])
          Projection: a * Int32(2) + a * Int32(3) + a * Int32(4) + a * Int32(5) AS u, b * Int32(6) + b * Int32(7) + b * Int32(8) + b * Int32(9) AS v
            Filter: a * Int32(2) + a * Int32(3) + a * Int32(4) + a * Int32(5) IN ([Int32(0), Int32(1), Int32(2), Int32(3), Int32(4)]) AND b * Int32(6) + b * Int32(7) + b * Int32(8) + b * Int32(9) IN ([Int32(0), Int32(1), Int32(2), Int32(3), Int32(4), Int32(5)])
              TableScan: test projection=[a, b]
        ");
        assert_reaches_fixed_point(plan)?;

        let plan = weakened_filter_plan(true)?;
        assert_snapshot!(optimize(plan.clone())?, @r"
        Projection: u, v
          Filter: b = Int32(999) OR u = Int32(0) AND v IN ([Int32(0), Int32(1)]) OR u = Int32(1) AND v IN ([Int32(1), Int32(2)]) OR u = Int32(2) AND v IN ([Int32(2), Int32(3)]) OR u = Int32(3) AND v IN ([Int32(3), Int32(4)]) OR u = Int32(4) AND v IN ([Int32(4), Int32(5)])
            Projection: a * Int32(2) + a * Int32(3) + a * Int32(4) + a * Int32(5) AS u, b * Int32(6) + b * Int32(7) + b * Int32(8) + b * Int32(9) AS v, b
              Filter: b = Int32(999) OR a * Int32(2) + a * Int32(3) + a * Int32(4) + a * Int32(5) IN ([Int32(0), Int32(1), Int32(2), Int32(3), Int32(4)]) AND b * Int32(6) + b * Int32(7) + b * Int32(8) + b * Int32(9) IN ([Int32(0), Int32(1), Int32(2), Int32(3), Int32(4), Int32(5)])
                TableScan: test projection=[a, b]
        ");
        assert_reaches_fixed_point(plan)
    }

    /// The weaker filter also carries the comparisons of plain columns with
    /// literals, so a scan can prune on them. `SimplifyExpressions` turns
    /// `x = 1 OR x = 2` into `x IN (1, 2)` and short `IN` lists back into `OR`s,
    /// so later passes must recognize it below in either form, whatever the
    /// number of values.
    #[test]
    fn weakened_filter_includes_plain_column_part() -> Result<()> {
        for distinct in [1, 2, 3, 4, 10] {
            // u = a + 1 (3 nodes): 60 uses add 59 * 2 = 118 nodes, over the limit.
            let branches = (0..60i32)
                .map(|i| col("b").eq(lit(i % distinct)).and(col("u").eq(lit(i))))
                .collect();
            let plan = table_scan_with_pushdown_provider_builder(
                TableProviderFilterPushDown::Unsupported,
                vec![],
                None,
            )?
            .project(vec![(col("a") + lit(1i32)).alias("u"), col("b")])?
            .filter(balanced_or(branches))?
            .build()?;

            let optimized = optimize_push_down_filter(plan.clone())?;
            let plain_part = if distinct == 1 {
                col("b").eq(lit(0))
            } else {
                col("b").in_list((0..distinct).map(lit).collect(), false)
            };
            let pushed = optimized
                .inputs()
                .first()
                .and_then(|projection| projection.inputs().first().copied())
                .and_then(|below| match below {
                    LogicalPlan::Filter(filter) => {
                        Some(split_conjunction(&filter.predicate))
                    }
                    _ => None,
                });
            assert!(
                pushed.is_some_and(|conjuncts| conjuncts.contains(&&plain_part)),
                "expected {plain_part} below the projection, got:\n{optimized}"
            );

            let passes = rules_that_changed_plan_per_pass(plan)?;
            assert!(
                passes.last().is_some_and(|p| p.is_empty()),
                "expected a fixed point with {distinct} distinct values, passes: {passes:?}"
            );
        }
        Ok(())
    }

    /// A volatile expression must not be copied into the weaker filter: it would
    /// run there and again in the original filter, with different results.
    #[test]
    fn weakened_filter_skips_volatile_expressions() -> Result<()> {
        let volatile = Arc::new(ScalarUDF::new_from_impl(TestScalarUDF {
            signature: Signature::exact(vec![], Volatility::Volatile),
        }));
        // 15 nodes each: 5 branches are over the limit, but a weaker filter on
        // one column is not.
        let sum = |c: &str| {
            (2..6u32)
                .map(|k| col(c) * lit(k))
                .reduce(|acc, e| acc + e)
                .unwrap()
        };
        // A different comparison in each branch, so it is not factored out of
        // the `OR`.
        let branches = (0..5u32)
            .map(|i| {
                let random = Expr::ScalarFunction(ScalarFunction::new_udf(
                    Arc::clone(&volatile),
                    vec![],
                ));
                col("u")
                    .eq(lit(i))
                    .and(random.gt(lit(i as i32)))
                    .and(col("v").eq(lit(i)))
            })
            .collect();
        let plan = LogicalPlanBuilder::from(test_table_scan()?)
            .project(vec![sum("a").alias("u"), sum("b").alias("v")])?
            .filter(balanced_or(branches))?
            .build()?;
        let optimized = optimize_push_down_filter(plan)?
            .display_indent()
            .to_string();
        // Once per branch, only in the original filter.
        assert_eq!(
            optimized.matches("TestScalarUDF()").count(),
            5,
            "{optimized}"
        );
        Ok(())
    }

    /// Running `PushDownFilter` again must find the weaker filter below and not
    /// push it again.
    fn assert_push_down_filter_alone_reaches_fixed_point(
        plan: LogicalPlan,
    ) -> Result<()> {
        let once = optimize_push_down_filter(plan)?;
        let twice = optimize_push_down_filter(once.clone())?;
        assert_eq!(
            twice.display_indent().to_string(),
            once.display_indent().to_string()
        );
        Ok(())
    }

    fn assert_reaches_fixed_point(plan: LogicalPlan) -> Result<()> {
        let passes = rules_that_changed_plan_per_pass(plan)?;
        assert!(
            passes.last().is_some_and(|p| p.is_empty()),
            "expected a fixed point, passes: {passes:?}"
        );
        Ok(())
    }

    /// The weaker filter becomes part of the join. The full optimizer does not
    /// reach a fixed point here even without a weaker filter
    /// (`eliminate_cross_join` and `PushDownFilter` undo each other), so only
    /// `PushDownFilter` is checked.
    #[test]
    fn weakened_filter_in_join_is_not_pushed_again() -> Result<()> {
        let scan = |name| {
            table_scan_with_pushdown_provider_builder(
                TableProviderFilterPushDown::Unsupported,
                vec![],
                None,
            )?
            .alias(name)
        };
        let plan = scan("t1")?
            .join_on(
                scan("t2")?.build()?,
                JoinType::Inner,
                vec![col("t1.b").eq(col("t2.b"))],
            )?
            .project(vec![
                (col("t1.a") + col("t2.a")).alias("u"),
                (col("t1.b") + col("t2.a")).alias("v"),
            ])?
            .filter(balanced_or(
                (0..60)
                    .map(|i| col("u").eq(lit(i)).and(col("v").eq(lit(i + 1))))
                    .collect(),
            ))?
            .build()?;
        assert_push_down_filter_alone_reaches_fixed_point(plan)
    }

    /// `SimplifyExpressions` unwraps `CAST(a AS Int64) IN (..)` into `a IN (..)`.
    #[test]
    fn weakened_filter_with_unwrapped_cast_reaches_fixed_point() -> Result<()> {
        let plan = table_scan_with_pushdown_provider_builder(
            TableProviderFilterPushDown::Unsupported,
            vec![],
            None,
        )?
        .alias("t")?
        .project(vec![
            datafusion_expr::cast(col("t.a"), DataType::Int64).alias("u"),
            datafusion_expr::cast(col("t.b"), DataType::Int64).alias("v"),
        ])?
        .filter(balanced_or(
            (0..120i64)
                .map(|i| col("u").eq(lit(i)).and(col("v").eq(lit(i + 1))))
                .collect(),
        ))?
        .build()?;
        assert_push_down_filter_alone_reaches_fixed_point(plan.clone())?;
        assert_reaches_fixed_point(plan)
    }

    /// The weaker filter must be found again below an `Aggregate` that groups by
    /// an expression, a `Union` whose input computes the column, a `Window`, and
    /// in the filters of a `TableScan` that applies them exactly, so later passes
    /// do not push a second copy.
    #[test]
    fn weakened_filter_below_aggregate_and_union_is_pushed_once() -> Result<()> {
        let sum = |c: Expr, from: i32| {
            (from..from + 4)
                .map(|k| c.clone() * lit(k))
                .reduce(|acc, e| acc + e)
                .unwrap()
        };
        // Columns after the first two are passed through, so the node that
        // computes them is not removed.
        let filter_over = |input: LogicalPlanBuilder| -> Result<LogicalPlan> {
            let columns = input.schema().columns();
            let (g, b) = (
                Expr::Column(columns[0].clone()),
                Expr::Column(columns[1].clone()),
            );
            let branches = (0..10i32)
                .map(|i| col("u").eq(lit(i)).and(col("v").eq(lit(i))))
                .collect();
            let passed = columns[2..].iter().cloned().map(Expr::Column);
            input
                .project(
                    [sum(g, 2).alias("u"), sum(b, 6).alias("v")]
                        .into_iter()
                        .chain(passed),
                )?
                .filter(balanced_or(branches))?
                .build()
        };
        let scan_with = |pushdown: TableProviderFilterPushDown, name: &str| {
            table_scan_with_pushdown_provider_builder(pushdown, vec![], None)?.alias(name)
        };
        let scan = |name: &str| scan_with(TableProviderFilterPushDown::Unsupported, name);
        let optimize = |plan: LogicalPlan| {
            Optimizer::new().optimize(plan, &OptimizerContext::new(), |_, _| {})
        };

        let aggregate = scan("t")?
            .aggregate(vec![col("a") % lit(10i32), col("b")], Vec::<Expr>::new())?;
        assert_snapshot!(optimize(filter_over(aggregate)?)?, @r"
        Filter: u = Int32(0) AND v = Int32(0) OR u = Int32(1) AND v = Int32(1) OR u = Int32(2) AND v = Int32(2) OR u = Int32(3) AND v = Int32(3) OR u = Int32(4) AND v = Int32(4) OR u = Int32(5) AND v = Int32(5) OR u = Int32(6) AND v = Int32(6) OR u = Int32(7) AND v = Int32(7) OR u = Int32(8) AND v = Int32(8) OR u = Int32(9) AND v = Int32(9)
          Projection: t.a % Int32(10) * Int32(2) + t.a % Int32(10) * Int32(3) + t.a % Int32(10) * Int32(4) + t.a % Int32(10) * Int32(5) AS u, t.b * Int32(6) + t.b * Int32(7) + t.b * Int32(8) + t.b * Int32(9) AS v
            Aggregate: groupBy=[[t.a % Int32(10), t.b]], aggr=[[]]
              SubqueryAlias: t
                Projection: test.a AS a, test.b AS b
                  Filter: __common_expr_3 * Int32(2) + __common_expr_3 * Int32(3) + __common_expr_3 * Int32(4) + __common_expr_3 * Int32(5) IN ([Int32(0), Int32(1), Int32(2), Int32(3), Int32(4), Int32(5), Int32(6), Int32(7), Int32(8), Int32(9)]) AND b * Int32(6) + b * Int32(7) + b * Int32(8) + b * Int32(9) IN ([Int32(0), Int32(1), Int32(2), Int32(3), Int32(4), Int32(5), Int32(6), Int32(7), Int32(8), Int32(9)])
                    Projection: a % Int32(10) AS __common_expr_3, test.a, test.b
                      TableScan: test projection=[a, b]
        ");

        let union = scan("t")?
            .project(vec![(col("a") + lit(1i32)).alias("a"), col("b")])?
            .union(scan("t2")?.build()?)?;
        assert_snapshot!(optimize(filter_over(union)?)?, @r"
        Filter: u = Int32(0) AND v = Int32(0) OR u = Int32(1) AND v = Int32(1) OR u = Int32(2) AND v = Int32(2) OR u = Int32(3) AND v = Int32(3) OR u = Int32(4) AND v = Int32(4) OR u = Int32(5) AND v = Int32(5) OR u = Int32(6) AND v = Int32(6) OR u = Int32(7) AND v = Int32(7) OR u = Int32(8) AND v = Int32(8) OR u = Int32(9) AND v = Int32(9)
          Projection: a * Int32(2) + a * Int32(3) + a * Int32(4) + a * Int32(5) AS u, b * Int32(6) + b * Int32(7) + b * Int32(8) + b * Int32(9) AS v
            Union
              Projection: t.a + Int32(1) AS a, t.b
                SubqueryAlias: t
                  Projection: test.a AS a, test.b AS b
                    Filter: __common_expr_3 * Int32(2) + __common_expr_3 * Int32(3) + __common_expr_3 * Int32(4) + __common_expr_3 * Int32(5) IN ([Int32(0), Int32(1), Int32(2), Int32(3), Int32(4), Int32(5), Int32(6), Int32(7), Int32(8), Int32(9)]) AND b * Int32(6) + b * Int32(7) + b * Int32(8) + b * Int32(9) IN ([Int32(0), Int32(1), Int32(2), Int32(3), Int32(4), Int32(5), Int32(6), Int32(7), Int32(8), Int32(9)])
                      Projection: a + Int32(1) AS __common_expr_3, test.a, test.b
                        TableScan: test projection=[a, b]
              SubqueryAlias: t2
                Filter: a * Int32(2) + a * Int32(3) + a * Int32(4) + a * Int32(5) IN ([Int32(0), Int32(1), Int32(2), Int32(3), Int32(4), Int32(5), Int32(6), Int32(7), Int32(8), Int32(9)]) AND b * Int32(6) + b * Int32(7) + b * Int32(8) + b * Int32(9) IN ([Int32(0), Int32(1), Int32(2), Int32(3), Int32(4), Int32(5), Int32(6), Int32(7), Int32(8), Int32(9)])
                  TableScan: test projection=[a, b]
        ");

        let rank = Expr::from(WindowFunction::new(
            WindowFunctionDefinition::WindowUDF(
                datafusion_functions_window::rank::rank_udwf(),
            ),
            vec![],
        ))
        .partition_by(vec![col("a"), col("b")])
        .build()?;
        let window = scan("t")?
            .project(vec![(col("a") + lit(1i32)).alias("a"), col("b")])?
            .window(vec![rank])?;
        assert_snapshot!(optimize(filter_over(window)?)?, @r"
        Filter: u = Int32(0) AND v = Int32(0) OR u = Int32(1) AND v = Int32(1) OR u = Int32(2) AND v = Int32(2) OR u = Int32(3) AND v = Int32(3) OR u = Int32(4) AND v = Int32(4) OR u = Int32(5) AND v = Int32(5) OR u = Int32(6) AND v = Int32(6) OR u = Int32(7) AND v = Int32(7) OR u = Int32(8) AND v = Int32(8) OR u = Int32(9) AND v = Int32(9)
          Projection: a * Int32(2) + a * Int32(3) + a * Int32(4) + a * Int32(5) AS u, t.b * Int32(6) + t.b * Int32(7) + t.b * Int32(8) + t.b * Int32(9) AS v, rank() PARTITION BY [a, t.b] ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
            WindowAggr: windowExpr=[[rank() PARTITION BY [a, t.b] ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING]]
              Projection: t.a + Int32(1) AS a, t.b
                SubqueryAlias: t
                  Projection: test.a AS a, test.b AS b
                    Filter: __common_expr_3 * Int32(2) + __common_expr_3 * Int32(3) + __common_expr_3 * Int32(4) + __common_expr_3 * Int32(5) IN ([Int32(0), Int32(1), Int32(2), Int32(3), Int32(4), Int32(5), Int32(6), Int32(7), Int32(8), Int32(9)]) AND b * Int32(6) + b * Int32(7) + b * Int32(8) + b * Int32(9) IN ([Int32(0), Int32(1), Int32(2), Int32(3), Int32(4), Int32(5), Int32(6), Int32(7), Int32(8), Int32(9)])
                      Projection: a + Int32(1) AS __common_expr_3, test.a, test.b
                        TableScan: test projection=[a, b]
        ");
        let exact = scan_with(TableProviderFilterPushDown::Exact, "t")?
            .project(vec![(col("a") + lit(1i32)).alias("a"), col("b")])?;
        assert_snapshot!(optimize(filter_over(exact)?)?, @r"
        Filter: u = Int32(0) AND v = Int32(0) OR u = Int32(1) AND v = Int32(1) OR u = Int32(2) AND v = Int32(2) OR u = Int32(3) AND v = Int32(3) OR u = Int32(4) AND v = Int32(4) OR u = Int32(5) AND v = Int32(5) OR u = Int32(6) AND v = Int32(6) OR u = Int32(7) AND v = Int32(7) OR u = Int32(8) AND v = Int32(8) OR u = Int32(9) AND v = Int32(9)
          Projection: a * Int32(2) + a * Int32(3) + a * Int32(4) + a * Int32(5) AS u, t.b * Int32(6) + t.b * Int32(7) + t.b * Int32(8) + t.b * Int32(9) AS v
            Projection: t.a + Int32(1) AS a, t.b
              SubqueryAlias: t
                TableScan: test projection=[a, b], full_filters=[(a + Int32(1)) * Int32(2) + (a + Int32(1)) * Int32(3) + (a + Int32(1)) * Int32(4) + (a + Int32(1)) * Int32(5) IN ([Int32(0), Int32(1), Int32(2), Int32(3), Int32(4), Int32(5), Int32(6), Int32(7), Int32(8), Int32(9)]), b * Int32(6) + b * Int32(7) + b * Int32(8) + b * Int32(9) IN ([Int32(0), Int32(1), Int32(2), Int32(3), Int32(4), Int32(5), Int32(6), Int32(7), Int32(8), Int32(9)])]
        ");
        Ok(())
    }

    /// A weaker filter uses each computed column once, so it is pushed even when
    /// that column's expression alone is larger than the bloat limit.
    #[test]
    fn weakened_filter_with_large_expression() -> Result<()> {
        // u = a + 1 + 1 + ... (60 additions => 121 nodes), v = b + 1 (3 nodes).
        let large = (0..60u32).fold(col("a"), |acc, _| acc + lit(1u32));
        let branches = (0..5u32)
            .map(|i| col("u").eq(lit(i)).and(col("v").eq(lit(i))))
            .collect();
        let plan = LogicalPlanBuilder::from(test_table_scan()?)
            .project(vec![large.alias("u"), (col("b") + lit(1u32)).alias("v")])?
            .filter(balanced_or(branches))?
            .build()?;

        let large_in_scan = (0..60u32).fold(col("test.a"), |acc, _| acc + lit(1u32));
        let values = (0..5u32).map(lit).collect::<Vec<_>>();
        let optimized = optimize_push_down_filter(plan)?;
        assert_filter_over_projection_scan(
            &optimized,
            &[
                large_in_scan.in_list(values.clone(), false),
                (col("test.b") + lit(1u32)).in_list(values, false),
            ],
        );
        Ok(())
    }

    #[test]
    fn filter_pushed_past_projection_when_bloat_within_limit() -> Result<()> {
        let table_scan = test_table_scan()?;
        let predicate = (0..2u32)
            .map(|i| col("u").eq(lit(i)).and(col("v").eq(lit(i))))
            .reduce(or)
            .unwrap();
        let plan = LogicalPlanBuilder::from(table_scan)
            .project(vec![
                (col("a") + lit(1u32)).alias("u"),
                (col("b") + lit(1u32)).alias("v"),
            ])?
            .filter(predicate)?
            .build()?;

        assert_optimized_plan_equal!(
            plan,
            @r"
        Projection: test.a + UInt32(1) AS u, test.b + UInt32(1) AS v
          TableScan: test, full_filters=[test.a + UInt32(1) = UInt32(0) AND test.b + UInt32(1) = UInt32(0) OR test.a + UInt32(1) = UInt32(1) AND test.b + UInt32(1) = UInt32(1)]
        "
        )
    }

    #[test]
    fn filter_mixed_bloated_and_pushable_conjuncts() -> Result<()> {
        let table_scan = test_table_scan()?;
        let bloated_or = balanced_or(
            (0..30u32)
                .map(|i| col("u").eq(lit(i)).and(col("v").eq(lit(i))))
                .collect(),
        );
        let plan = LogicalPlanBuilder::from(table_scan)
            .project(vec![
                (col("a") + lit(1u32)).alias("u"),
                (col("b") + lit(1u32)).alias("v"),
                col("c"),
            ])?
            .filter(bloated_or.and(col("c").eq(lit(5u32))))?
            .build()?;

        let values = (0..30u32).map(lit).collect::<Vec<_>>();
        let optimized = optimize_push_down_filter(plan)?;
        assert_filter_over_projection_scan(
            &optimized,
            &[
                col("test.c").eq(lit(5u32)),
                (col("test.a") + lit(1u32)).in_list(values.clone(), false),
                (col("test.b") + lit(1u32)).in_list(values, false),
            ],
        );
        Ok(())
    }

    #[test]
    fn filter_plain_columns_and_literals_never_cause_bloat() -> Result<()> {
        let table_scan = test_table_scan()?;
        // 60 OR branches referencing both u and k (120 total column references):
        // if u/k were non-trivial expressions, bloat would exceed the limit, but
        // plain columns and literals have size 1 and contribute 0 bloat.
        let predicate = balanced_or(
            (0..60u32)
                .map(|i| col("u").eq(lit(i)).and(col("k").eq(lit(1u32))))
                .collect(),
        );
        let plan = LogicalPlanBuilder::from(table_scan)
            .project(vec![col("a").alias("u"), lit(1u32).alias("k")])?
            .filter(predicate)?
            .build()?;

        let optimized = optimize_push_down_filter(plan)?;
        let scan = assert_projection_over_scan(&optimized);
        assert_eq!(scan.filters.len(), 1);
        Ok(())
    }

    #[test]
    fn filter_single_reference_large_expr_pushed_but_duplicated_kept() -> Result<()> {
        // Build an expression with > MAX_PROJECTION_INLINING_BLOAT AST nodes:
        // a + 1 + 1 + ... (60 additions => 121 nodes).
        let large_expr = (0..60u32).fold(col("a"), |acc, _| acc + lit(1u32));
        assert!(expr_node_count(&large_expr) > MAX_PROJECTION_INLINING_BLOAT);

        // Single reference: bloat is 0, so the filter is pushed down.
        let single_ref_plan = LogicalPlanBuilder::from(test_table_scan()?)
            .project(vec![large_expr.clone().alias("u")])?
            .filter(col("u").gt(lit(0u32)))?
            .build()?;
        let single_opt = optimize_push_down_filter(single_ref_plan)?;
        let scan = assert_projection_over_scan(&single_opt);
        assert_eq!(scan.filters.len(), 1);

        // Two references: bloat = (2 - 1) * (121 - 1) = 120 > 100, so filter stays above.
        let dup_ref_plan = LogicalPlanBuilder::from(test_table_scan()?)
            .project(vec![large_expr.alias("u")])?
            .filter(col("u").gt(lit(0u32)).or(col("u").lt(lit(10u32))))?
            .build()?;
        let dup_opt = optimize_push_down_filter(dup_ref_plan)?;
        assert_filter_over_projection_scan(&dup_opt, &[]);
        Ok(())
    }

    #[test]
    fn filter_bloat_rejects_only_bloated_columns() -> Result<()> {
        let table_scan = test_table_scan()?;
        // u = a + 1 (3 nodes) referenced 60 times => bloat 118 > 100.
        // v = b + 1 (3 nodes) referenced 2 times => bloat 2 <= 100.
        let u_conjuncts = (0..60u32)
            .map(|i| col("u").not_eq(lit(i)))
            .reduce(and)
            .unwrap();
        let v_conjuncts = col("v").gt(lit(0u32)).and(col("v").lt(lit(10u32)));
        let plan = LogicalPlanBuilder::from(table_scan)
            .project(vec![
                (col("a") + lit(1u32)).alias("u"),
                (col("b") + lit(1u32)).alias("v"),
            ])?
            .filter(u_conjuncts.and(v_conjuncts))?
            .build()?;

        // `v` is not used by the filter that stays above, so the projection splits.
        let optimized = optimize_push_down_filter(plan.clone())?;
        let LogicalPlan::Projection(upper) = &optimized else {
            panic!("expected a split projection, got:\n{optimized}");
        };
        assert_filter_over_projection_scan(
            &upper.input,
            &[
                (col("test.b") + lit(1u32)).gt(lit(0u32)),
                (col("test.b") + lit(1u32)).lt(lit(10u32)),
            ],
        );

        let passes = rules_that_changed_plan_per_pass(plan)?;
        assert!(
            passes.last().is_some_and(|p| p.is_empty()),
            "expected optimizer to reach a fixed point, passes: {passes:?}"
        );
        Ok(())
    }

    /// Partitions `candidate AND v != 0 AND v != 1 AND ...` over `u = a + 1` and
    /// `v = b + 1`, with `kept` already above the projection, and returns how many
    /// conjuncts can move below it.
    fn pushable_with_v_conjuncts(
        candidate: Option<Expr>,
        kept: &[Expr],
        v_conjuncts: u32,
    ) -> usize {
        let (u, v) = (col("a") + lit(1u32), col("b") + lit(1u32));
        let pushable_map =
            HashMap::from([(Column::from_name("u"), &u), (Column::from_name("v"), &v)]);
        let predicates = candidate
            .into_iter()
            .chain((0..v_conjuncts).map(|i| col("v").not_eq(lit(i))))
            .collect();
        partition_bloated_predicates(predicates, &pushable_map, kept)
            .0
            .len()
    }

    #[test]
    fn filter_bloat_counts_columns_of_non_pushable_predicates() {
        // `r > v` stays above, for example because `r` is volatile, so the
        // projection still evaluates `v` (3 nodes) and every pushed reference
        // adds 2 nodes.
        let kept = [col("r").gt(col("v"))];
        assert_eq!(pushable_with_v_conjuncts(None, &kept, 50), 50);
        assert_eq!(pushable_with_v_conjuncts(None, &kept, 51), 0);
    }

    #[test]
    fn filter_bloat_counts_columns_of_bloated_predicates() {
        // The `OR` is over the limit and stays above, so the projection still
        // evaluates `v` (3 nodes) and every pushed reference adds 2 nodes.
        let bloated = || {
            balanced_or((0..60u32).map(|i| col("u").eq(lit(i))).collect())
                .or(col("u").gt(col("v")))
        };
        assert_eq!(pushable_with_v_conjuncts(Some(bloated()), &[], 50), 50);
        assert_eq!(pushable_with_v_conjuncts(Some(bloated()), &[], 51), 0);
    }

    #[test]
    fn filter_bloat_ignores_uses_of_bloated_predicates() -> Result<()> {
        // u = a + 1 + ... (7 additions => 15 nodes). The `OR` uses `u` 10 times
        // and stays above, while `u > 5` copies `u` one time and is pushed.
        let u = || (0..7u32).fold(col("a"), |acc, _| acc + lit(1u32));
        let branches = (10..20u32)
            .map(|i| col("u").eq(lit(i)).and(col("v").eq(lit(i))))
            .collect();
        let plan = LogicalPlanBuilder::from(test_table_scan()?)
            .project(vec![u().alias("u"), (col("b") + lit(1u32)).alias("v")])?
            .filter(col("u").gt(lit(5u32)).and(balanced_or(branches)))?
            .build()?;

        let u_in_scan = || (0..7u32).fold(col("test.a"), |acc, _| acc + lit(1u32));
        let values = (10..20u32).map(lit).collect::<Vec<_>>();
        let optimized = optimize_push_down_filter(plan)?;
        assert_filter_over_projection_scan(
            &optimized,
            &[
                u_in_scan().gt(lit(5u32)),
                u_in_scan().in_list(values.clone(), false),
                (col("test.b") + lit(1u32)).in_list(values, false),
            ],
        );
        Ok(())
    }

    #[test]
    fn split_projection_on_bloated_or_chain() -> Result<()> {
        // #27631 shape: a computed expression referenced many times in an OR
        // chain exceeds MAX_PROJECTION_INLINING_BLOAT. PushDownFilter splits
        // the projection so the filter column is computed once below the filter
        // while the unreferenced expensive column stays above the filter.
        let table_scan = test_table_scan()?;
        let computed = (0..10).fold(col("a"), |acc, i| acc + lit(i as u32));
        let unreferenced_expensive = col("b") * lit(2u32) + col("c");

        let or_chain = (0..10)
            .map(|i| col("x").eq(lit(i as u32)))
            .reduce(or)
            .unwrap();

        let plan = LogicalPlanBuilder::from(table_scan)
            .project(vec![computed.alias("x"), unreferenced_expensive.alias("y")])?
            .filter(or_chain)?
            .build()?;

        let optimizer = Optimizer::with_rules(vec![Arc::new(PushDownFilter::new())]);
        let optimized = optimizer.optimize(plan, &OptimizerContext::new(), observe)?;
        let display = optimized.display_indent().to_string();

        // Expected structure:
        //   Projection: x, test.b * UInt32(2) + test.c AS y
        //     Filter: x = UInt32(0) OR ...
        //       Projection: test.a + ... AS x, test.b, test.c
        //         TableScan: test
        let lines: Vec<&str> = display.lines().collect();
        assert_eq!(lines.len(), 4, "unexpected plan:\n{display}");
        assert!(
            lines[0].starts_with("Projection: x, test.b * UInt32(2) + test.c AS y"),
            "upper projection should keep unreferenced expr above filter:\n{display}"
        );
        assert!(
            lines[1].trim_start().starts_with("Filter: x = UInt32(0)"),
            "filter should reference x without inlining:\n{display}"
        );
        assert!(
            lines[2].trim_start().starts_with("Projection: ")
                && lines[2].contains("AS x")
                && lines[2].contains("test.b")
                && lines[2].contains("test.c")
                && !lines[2].contains("AS y"),
            "lower projection should compute x once and pass through b, c:\n{display}"
        );
        assert!(
            lines[3].trim_start().starts_with("TableScan: test"),
            "scan should be at the bottom:\n{display}"
        );
        Ok(())
    }

    #[test]
    fn deep_projection_chain_does_not_blow_up_ast() -> Result<()> {
        // #28035 shape: 15 stacked projections where each layer duplicates its
        // input expression (x_i = x_{i-1} + x_{i-1}). Without the bloat cap,
        // inlining through all 15 layers creates 2^15+ AST nodes.
        let mut builder = LogicalPlanBuilder::from(test_table_scan()?)
            .project(vec![col("a").alias("x0"), col("b")])?;
        for i in 1..=15 {
            let prev = format!("x{}", i - 1);
            let cur = format!("x{i}");
            builder =
                builder.project(vec![(col(&prev) + col(&prev)).alias(&cur), col("b")])?;
        }
        let plan = builder.filter(col("x15").gt(lit(0u32)))?.build()?;

        let start = Instant::now();
        let optimizer = Optimizer::with_rules(vec![Arc::new(PushDownFilter::new())]);
        let optimized = optimizer.optimize(plan, &OptimizerContext::new(), observe)?;
        let elapsed = start.elapsed();

        assert!(
            elapsed.as_secs() < 2,
            "deep projection chain took too long: {elapsed:?}"
        );

        let mut max_filter_nodes = 0usize;
        optimized.apply(|node| {
            if let LogicalPlan::Filter(f) = node {
                max_filter_nodes = max_filter_nodes.max(expr_node_count(&f.predicate));
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        assert!(
            max_filter_nodes <= MAX_PROJECTION_INLINING_BLOAT * 4,
            "filter AST blew up to {max_filter_nodes} nodes"
        );
        Ok(())
    }

    #[test]
    fn small_single_use_projection_expr_still_pushes_to_scan() -> Result<()> {
        let table_scan = test_table_scan()?;
        let plan = LogicalPlanBuilder::from(table_scan)
            .project(vec![
                (col("a") + lit(1u32)).alias("a_plus_1"),
                datafusion_expr::cast(col("b"), DataType::Int64).alias("b_i64"),
                col("c"),
            ])?
            .filter(
                col("a_plus_1")
                    .gt(lit(10u32))
                    .and(col("b_i64").eq(lit(5i64))),
            )?
            .build()?;

        assert_optimized_plan_equal!(
            plan,
            @r"
        Projection: test.a + UInt32(1) AS a_plus_1, CAST(test.b AS Int64) AS b_i64, test.c
          TableScan: test, full_filters=[test.a + UInt32(1) > UInt32(10), CAST(test.b AS Int64) = Int64(5)]
        "
        )
    }

    #[test]
    fn large_single_use_projection_expr_still_pushes_to_scan() -> Result<()> {
        // `x` has 121 nodes, but the filter uses it one time. So the push down
        // makes no extra copy.
        let large = (0..60u32).fold(col("a"), |acc, i| acc + lit(i));
        let plan = LogicalPlanBuilder::from(test_table_scan()?)
            .project(vec![large.clone().alias("x")])?
            .filter(col("x").gt(lit(10u32)))?
            .build()?;

        let optimizer = Optimizer::with_rules(vec![Arc::new(PushDownFilter::new())]);
        let optimized = optimizer.optimize(plan, &OptimizerContext::new(), observe)?;
        let LogicalPlan::Projection(projection) = &optimized else {
            panic!("expected a Projection at the top:\n{optimized}");
        };
        let LogicalPlan::TableScan(scan) = projection.input.as_ref() else {
            panic!("expected a TableScan below the Projection:\n{optimized}");
        };
        // The test table qualifies `a` as `test.a`.
        assert_eq!(scan.filters.len(), 1);
        assert_eq!(expr_node_count(&scan.filters[0]), 123);
        Ok(())
    }

    #[test]
    fn split_projection_skips_when_all_outputs_referenced() -> Result<()> {
        let computed = (0..10).fold(col("a"), |acc, i| acc + lit(i as u32));
        let or_chain = (0..10)
            .map(|i| col("x").eq(lit(i as u32)))
            .reduce(or)
            .unwrap();
        let plan = LogicalPlanBuilder::from(test_table_scan()?)
            .project(vec![computed.alias("x")])?
            .filter(or_chain)?
            .build()?;

        let optimizer = Optimizer::with_rules(vec![Arc::new(PushDownFilter::new())]);
        let optimized = optimizer.optimize(plan, &OptimizerContext::new(), observe)?;
        let display = optimized.display_indent().to_string();
        let lines: Vec<&str> = display.lines().collect();
        // No unreferenced output -> no split; Filter stays directly above Projection.
        assert_eq!(lines.len(), 3, "unexpected split:\n{display}");
        assert!(lines[0].starts_with("Filter: x = UInt32(0)"));
        assert!(lines[1].trim_start().starts_with("Projection: "));
        Ok(())
    }

    #[test]
    fn split_projection_skips_when_unreferenced_outputs_are_bare_columns() -> Result<()> {
        let computed = (0..10).fold(col("a"), |acc, i| acc + lit(i as u32));
        let or_chain = (0..10)
            .map(|i| col("x").eq(lit(i as u32)))
            .reduce(or)
            .unwrap();
        let plan = LogicalPlanBuilder::from(test_table_scan()?)
            .project(vec![computed.alias("x"), col("b"), col("c")])?
            .filter(or_chain)?
            .build()?;

        let optimizer = Optimizer::with_rules(vec![Arc::new(PushDownFilter::new())]);
        let optimized = optimizer.optimize(plan, &OptimizerContext::new(), observe)?;
        let display = optimized.display_indent().to_string();
        let lines: Vec<&str> = display.lines().collect();
        // Unreferenced outputs are bare columns -> fixed-point guard skips splitting.
        assert_eq!(lines.len(), 3, "unexpected split:\n{display}");
        assert!(lines[0].starts_with("Filter: x = UInt32(0)"));
        Ok(())
    }

    #[test]
    fn split_projection_skips_on_unqualified_name_shadowing() -> Result<()> {
        // Lower projection computes an expression aliased as `b`, which shadows
        // the input column `test.b` needed by the unreferenced expression `b + c`.
        let computed = (0..10).fold(col("a"), |acc, i| acc + lit(i as u32));
        let or_chain = (0..10)
            .map(|i| col("b").eq(lit(i as u32)))
            .reduce(or)
            .unwrap();
        let plan = LogicalPlanBuilder::from(test_table_scan()?)
            .project(vec![computed.alias("b"), (col("b") + col("c")).alias("y")])?
            .filter(or_chain)?
            .build()?;

        let optimizer = Optimizer::with_rules(vec![Arc::new(PushDownFilter::new())]);
        let optimized = optimizer.optimize(plan, &OptimizerContext::new(), observe)?;
        let display = optimized.display_indent().to_string();
        let lines: Vec<&str> = display.lines().collect();
        // Name shadowing guard falls back safely to keeping Filter above Projection.
        assert_eq!(lines.len(), 3, "unexpected split:\n{display}");
        assert!(lines[0].starts_with("Filter: b = UInt32(0)"));
        Ok(())
    }

    #[test]
    fn split_projection_mixes_pushable_bloated_and_volatile_conjuncts() -> Result<()> {
        use datafusion_expr::{
            ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
            Volatility,
        };

        #[derive(Debug, PartialEq, Eq, Hash)]
        struct VolatileUdf {
            sig: Signature,
        }
        impl ScalarUDFImpl for VolatileUdf {
            fn name(&self) -> &str {
                "vol_udf"
            }
            fn signature(&self) -> &Signature {
                &self.sig
            }
            fn return_type(&self, _: &[DataType]) -> Result<DataType> {
                Ok(DataType::UInt32)
            }
            fn invoke_with_args(&self, _: ScalarFunctionArgs) -> Result<ColumnarValue> {
                unreachable!()
            }
        }
        let vol = ScalarUDF::new_from_impl(VolatileUdf {
            sig: Signature::exact(vec![DataType::UInt32], Volatility::Volatile),
        });

        let computed = (0..10).fold(col("a"), |acc, i| acc + lit(i as u32));
        let or_chain = (0..10)
            .map(|i| col("x").eq(lit(i as u32)))
            .reduce(or)
            .unwrap();
        let predicate = col("c")
            .gt(lit(5u32))
            .and(or_chain)
            .and(col("v").gt(lit(0u32)));

        let plan = LogicalPlanBuilder::from(test_table_scan()?)
            .project(vec![
                computed.alias("x"),
                (col("b") * lit(2u32)).alias("y"),
                col("c"),
                vol.call(vec![col("a")]).alias("v"),
            ])?
            .filter(predicate)?
            .build()?;

        let optimizer = Optimizer::with_rules(vec![Arc::new(PushDownFilter::new())]);
        let optimized = optimizer.optimize(plan, &OptimizerContext::new(), observe)?;
        let display = optimized.display_indent().to_string();
        // Volatile conjunct stays above upper Projection; bloated OR-chain splits
        // between upper and lower Projection; small `c > 5` and the weaker filter
        // `x IN (..)` push down to TableScan.
        assert!(
            display.contains("Filter: v > UInt32(0)"),
            "volatile conjunct must remain above upper projection:\n{display}"
        );
        assert!(
            display.contains("Filter: x = UInt32(0)"),
            "bloated OR-chain must sit between split projections:\n{display}"
        );
        assert!(
            display.contains("full_filters=[test.c > UInt32(5), test.a + UInt32(0)")
                && display.contains("UInt32(9) IN ([UInt32(0), UInt32(1)"),
            "small pushable conjunct and the weaker filter must reach TableScan:\n{display}"
        );
        Ok(())
    }
}
