// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! This file implements the `ProjectionPushdown` physical optimization rule.
//! The function [`remove_unnecessary_projections`] tries to push down all
//! projections one by one if the operator below is amenable to this. If a
//! projection reaches a source, it can even disappear from the plan entirely.

use crate::PhysicalOptimizerRule;
use crate::topk_repartition::TopKRepartition;
use arrow::datatypes::{Fields, Schema, SchemaRef};
use datafusion_common::alias::AliasGenerator;
use std::collections::HashSet;
use std::sync::Arc;

use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{
    Transformed, TransformedResult, TreeNode, TreeNodeIterator, TreeNodeRecursion,
};
use datafusion_common::{JoinSide, JoinType, Result, internal_datafusion_err};
use datafusion_expr::ExpressionPlacement;
use datafusion_physical_expr::expressions::{Column, LambdaExpr, LambdaVariable};
use datafusion_physical_expr::projection::{ProjectionExpr, ProjectionExprs};
use datafusion_physical_expr::utils::collect_columns;
use datafusion_physical_expr::{LexOrdering, conjunction, split_conjunction};
use datafusion_physical_expr_common::physical_expr::{PhysicalExpr, is_volatile};
use datafusion_physical_plan::filter::{FilterExec, FilterExecBuilder};
use datafusion_physical_plan::joins::NestedLoopJoinExec;
use datafusion_physical_plan::joins::utils::{ColumnIndex, JoinFilter};
use datafusion_physical_plan::projection::{
    ProjectionExec, remove_unnecessary_projections,
};
use datafusion_physical_plan::repartition::RepartitionExec;
use datafusion_physical_plan::sorts::sort::SortExec;
use datafusion_physical_plan::{
    ChildrenPropertiesMode, ExecutionPlan, ExecutionPlanProperties, LimitBehavior,
    Partitioning, ReplaceChildrenOptions,
};

/// This rule inspects `ProjectionExec`'s in the given physical plan and tries to
/// remove or swap with its child.
///
/// Furthermore, tries to push down projections from nested loop join filters that only depend on
/// one side of the join. By pushing these projections down, functions that only depend on one side
/// of the join must be evaluated for the cartesian product of the two sides.
#[derive(Default, Debug)]
pub struct ProjectionPushdown {}

impl ProjectionPushdown {
    #[expect(missing_docs)]
    pub fn new() -> Self {
        Self {}
    }
}

impl PhysicalOptimizerRule for ProjectionPushdown {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let alias_generator = AliasGenerator::new();
        let plan = plan
            .transform_up(|plan| match plan.downcast_ref::<NestedLoopJoinExec>() {
                None => Ok(Transformed::no(plan)),
                Some(hash_join) => try_push_down_join_filter(
                    Arc::clone(&plan),
                    hash_join,
                    &alias_generator,
                ),
            })
            .map(|t| t.data)?;

        // Push what can already descend, then split the projections that are
        // stuck above a `RepartitionExec`.
        let plan = plan.transform_down(remove_unnecessary_projections).data()?;
        // `OutputRequirementExec` declares the ordering of the query. In a plan
        // without one, an operator that needs a global ordering, such as a sort or a
        // merge, declares it, because the round robin repartition loses it.
        split_projections(plan, config, SplitRequirements::default())
    }

    fn name(&self) -> &str {
        "ProjectionPushdown"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Tries to push down parts of the filter.
///
/// See [JoinFilterRewriter] for details.
fn try_push_down_join_filter(
    original_plan: Arc<dyn ExecutionPlan>,
    join: &NestedLoopJoinExec,
    alias_generator: &AliasGenerator,
) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    // Mark joins are currently not supported.
    if matches!(join.join_type(), JoinType::LeftMark | JoinType::RightMark) {
        return Ok(Transformed::no(original_plan));
    }

    let projections = join.projection();
    let Some(filter) = join.filter() else {
        return Ok(Transformed::no(original_plan));
    };

    let original_lhs_length = join.left().schema().fields().len();
    let original_rhs_length = join.right().schema().fields().len();

    let lhs_rewrite = try_push_down_projection(
        Arc::clone(&join.right().schema()),
        Arc::clone(join.left()),
        JoinSide::Left,
        filter.clone(),
        alias_generator,
    )?;
    let rhs_rewrite = try_push_down_projection(
        Arc::clone(&lhs_rewrite.data.0.schema()),
        Arc::clone(join.right()),
        JoinSide::Right,
        lhs_rewrite.data.1,
        alias_generator,
    )?;
    if !lhs_rewrite.transformed && !rhs_rewrite.transformed {
        return Ok(Transformed::no(original_plan));
    }

    let join_filter = minimize_join_filter(
        Arc::clone(rhs_rewrite.data.1.expression()),
        rhs_rewrite.data.1.column_indices(),
        lhs_rewrite.data.0.schema().as_ref(),
        rhs_rewrite.data.0.schema().as_ref(),
    )?;

    let new_lhs_length = lhs_rewrite.data.0.schema().fields.len();
    let projections = match projections.as_ref() {
        None => match join.join_type() {
            JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full => {
                // Build projections that ignore the newly projected columns.
                let mut projections =
                    Vec::with_capacity(original_lhs_length + original_rhs_length);
                projections.extend(0..original_lhs_length);
                projections.extend(new_lhs_length..new_lhs_length + original_rhs_length);
                projections
            }
            JoinType::LeftSemi | JoinType::LeftAnti => {
                // Only return original left columns
                let mut projections = Vec::new();
                projections.extend(0..original_lhs_length);
                projections
            }
            JoinType::RightSemi | JoinType::RightAnti => {
                // Only return original right columns
                let mut projections = Vec::new();
                projections.extend(0..original_rhs_length);
                projections
            }
            _ => unreachable!("Unsupported join type"),
        },
        Some(projections) => {
            let rhs_offset = new_lhs_length - original_lhs_length;
            projections
                .iter()
                .map(|idx| {
                    if *idx >= original_lhs_length {
                        idx + rhs_offset
                    } else {
                        *idx
                    }
                })
                .collect()
        }
    };

    Ok(Transformed::yes(Arc::new(NestedLoopJoinExec::try_new(
        lhs_rewrite.data.0,
        rhs_rewrite.data.0,
        Some(join_filter),
        join.join_type(),
        Some(projections),
    )?)))
}

/// Tries to push down parts of `expr` into the `join_side`.
fn try_push_down_projection(
    other_schema: SchemaRef,
    plan: Arc<dyn ExecutionPlan>,
    join_side: JoinSide,
    join_filter: JoinFilter,
    alias_generator: &AliasGenerator,
) -> Result<Transformed<(Arc<dyn ExecutionPlan>, JoinFilter)>> {
    let original_plan_schema = plan.schema();
    let mut rewriter = JoinFilterRewriter::new(
        join_side,
        original_plan_schema.as_ref(),
        join_filter.column_indices().to_vec(),
        alias_generator,
    );
    // The conjuncts of the filter carry no evaluation order: the logical optimizer splits the
    // filter into conjuncts, reorders them and may push single-side ones below the join. Each
    // one is rewritten on its own, so only an `AND` nested below them short-circuits.
    let new_expr = split_conjunction(join_filter.expression())
        .into_iter()
        .map(Arc::clone)
        .map_until_stop_and_collect(|conjunct| rewriter.rewrite(conjunct))?
        .update_data(conjunction);

    if new_expr.transformed {
        let new_join_side =
            ProjectionExec::try_new(rewriter.join_side_projections, plan)?;
        let new_schema = Arc::clone(&new_join_side.schema());

        let (lhs_schema, rhs_schema) = match join_side {
            JoinSide::Left => (new_schema, other_schema),
            JoinSide::Right => (other_schema, new_schema),
            JoinSide::None => unreachable!("Mark join not supported"),
        };
        let intermediate_schema = rewriter
            .intermediate_column_indices
            .iter()
            .map(|ci| match ci.side {
                JoinSide::Left => Arc::clone(&lhs_schema.fields[ci.index]),
                JoinSide::Right => Arc::clone(&rhs_schema.fields[ci.index]),
                JoinSide::None => unreachable!("Mark join not supported"),
            })
            .collect::<Fields>();

        let expression = remap_filter_expr(
            new_expr.data,
            join_filter.schema().fields().len(),
            rewriter.intermediate_column_indices.len(),
            |column| Ok(column.clone()),
        )?;
        let join_filter = JoinFilter::new(
            expression,
            rewriter.intermediate_column_indices,
            Arc::new(Schema::new(intermediate_schema)),
        );
        Ok(Transformed::yes((Arc::new(new_join_side), join_filter)))
    } else {
        Ok(Transformed::no((plan, join_filter)))
    }
}

/// Creates a new [JoinFilter] and tries to minimize the internal schema.
///
/// This could eliminate some columns that were only part of a computation that has been pushed
/// down. As this computation is now materialized on one side of the join, the original input
/// columns are not needed anymore.
fn minimize_join_filter(
    expr: Arc<dyn PhysicalExpr>,
    old_column_indices: &[ColumnIndex],
    lhs_schema: &Schema,
    rhs_schema: &Schema,
) -> Result<JoinFilter> {
    let mut used_columns = HashSet::with_capacity(old_column_indices.len());
    expr.apply(|expr| {
        if let Some(col) = expr.downcast_ref::<Column>() {
            used_columns.insert(col.index());
        }
        Ok(TreeNodeRecursion::Continue)
    })?;

    let new_column_indices = old_column_indices
        .iter()
        .enumerate()
        .filter(|(idx, _)| used_columns.contains(idx))
        .map(|(_, ci)| ci.clone())
        .collect::<Vec<_>>();
    let fields = new_column_indices
        .iter()
        .map(|ci| match ci.side {
            JoinSide::Left => lhs_schema.field(ci.index).clone(),
            JoinSide::Right => rhs_schema.field(ci.index).clone(),
            JoinSide::None => unreachable!("Mark join not supported"),
        })
        .collect::<Fields>();

    let final_expr = remap_filter_expr(
        expr,
        old_column_indices.len(),
        new_column_indices.len(),
        |column| {
            let new_idx = used_columns
                .iter()
                .filter(|idx| **idx < column.index())
                .count();
            Ok(Column::new(column.name(), new_idx))
        },
    )?;

    Ok(JoinFilter::new(
        final_expr,
        new_column_indices,
        Arc::new(Schema::new(fields)),
    ))
}

/// Implements the push-down machinery.
///
/// The rewriter starts at the top of the filter expression and traverses the expression tree. For
/// each (sub-)expression, the rewriter checks whether it only refers to one side of the join. If
/// this is never the case, no subexpressions of the filter can be pushed down. If there is a
/// subexpression that can be computed using only one side of the join, the entire subexpression is
/// pushed down to the join side.
///
/// The rewriter does not descend into an expression that [short-circuits], because a projection
/// below the join evaluates what it holds for every row of that side. For example, the cast in
/// `CASE WHEN r.v > 100 THEN CAST(l.s AS INT) ELSE 0 END > 1` stays in the filter, where it is
/// only evaluated for the rows with `r.v > 100`.
///
/// [short-circuits]: PhysicalExpr::short_circuits
struct JoinFilterRewriter<'a> {
    join_side: JoinSide,
    join_side_schema: &'a Schema,
    join_side_projections: Vec<(Arc<dyn PhysicalExpr>, String)>,
    intermediate_column_indices: Vec<ColumnIndex>,
    original_filter_column_count: usize,
    alias_generator: &'a AliasGenerator,
}

impl<'a> JoinFilterRewriter<'a> {
    /// Creates a new [JoinFilterRewriter].
    fn new(
        join_side: JoinSide,
        join_side_schema: &'a Schema,
        column_indices: Vec<ColumnIndex>,
        alias_generator: &'a AliasGenerator,
    ) -> Self {
        let projections = join_side_schema
            .fields()
            .iter()
            .enumerate()
            .map(|(idx, field)| {
                (
                    Arc::new(Column::new(field.name(), idx)) as Arc<dyn PhysicalExpr>,
                    field.name().to_string(),
                )
            })
            .collect();

        Self {
            join_side,
            join_side_schema,
            join_side_projections: projections,
            original_filter_column_count: column_indices.len(),
            intermediate_column_indices: column_indices,
            alias_generator,
        }
    }

    /// Executes the push-down machinery on `expr`.
    ///
    /// See the [JoinFilterRewriter] for further information.
    fn rewrite(
        &mut self,
        expr: Arc<dyn PhysicalExpr>,
    ) -> Result<Transformed<Arc<dyn PhysicalExpr>>> {
        // A lambda is evaluated by its enclosing high-order function. Keep its
        // body in that scope; a complete high-order function may still be moved.
        if expr.is::<LambdaExpr>() {
            return Ok(Transformed::no(expr));
        }
        let depends_on_this_side = self.depends_on_join_side(&expr, self.join_side)?;
        // We don't push down things that do not depend on this side (other side or no side).
        if !depends_on_this_side {
            return Ok(Transformed::no(expr));
        }

        // Recurse if there is a dependency to both sides or if the entire expression is volatile.
        let depends_on_other_side =
            self.depends_on_join_side(&expr, self.join_side.negate())?;
        if depends_on_other_side || is_volatile(&expr) {
            if expr.short_circuits() {
                return Ok(Transformed::no(expr));
            }
            return expr.map_children(|expr| self.rewrite(expr));
        }

        // There is only a dependency on this side.

        // If this expression has no children, we do not push down, as it should already be a column
        // reference.
        if expr.children().is_empty() {
            return Ok(Transformed::no(expr));
        }

        // Otherwise, we push down a projection.
        let alias = self.alias_generator.next("join_proj_push_down");
        let idx = self.create_new_column(alias.clone(), expr)?;

        Ok(Transformed::yes(
            Arc::new(Column::new(&alias, idx)) as Arc<dyn PhysicalExpr>
        ))
    }

    /// Creates a new column in the current join side.
    fn create_new_column(
        &mut self,
        name: String,
        expr: Arc<dyn PhysicalExpr>,
    ) -> Result<usize> {
        // First, add a new projection. The expression must be rewritten, as it is no longer
        // executed against the filter schema.
        let new_idx = self.join_side_projections.len();
        let rewritten_expr = remap_filter_expr(
            expr,
            self.original_filter_column_count,
            self.join_side_schema.fields().len(),
            |column| {
                let intermediate_column =
                    &self.intermediate_column_indices[column.index()];
                assert_eq!(intermediate_column.side, self.join_side);

                let join_side_index = intermediate_column.index;
                let field = self.join_side_schema.field(join_side_index);
                Ok(Column::new(field.name(), join_side_index))
            },
        )?;
        self.join_side_projections.push((rewritten_expr, name));

        // Then, update the column indices
        let new_intermediate_idx = self.intermediate_column_indices.len();
        let idx = ColumnIndex {
            index: new_idx,
            side: self.join_side,
        };
        self.intermediate_column_indices.push(idx);

        Ok(new_intermediate_idx)
    }

    /// Checks whether the expression references any columns from `join_side`.
    fn depends_on_join_side(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        join_side: JoinSide,
    ) -> Result<bool> {
        expr.exists(|expr| {
            Ok(expr.downcast_ref::<Column>().is_some_and(|c| {
                self.intermediate_column_indices[c.index()].side == join_side
            }))
        })
    }
}

/// Remaps captured columns and rebases lambda parameters when the input changes.
/// Parameters are appended after the input columns, including at nested lambda
/// scopes. Moving a complete high-order expression preserves their relative
/// offsets, so every parameter shifts by the change in the root input width.
fn remap_filter_expr(
    expr: Arc<dyn PhysicalExpr>,
    old_input_len: usize,
    new_input_len: usize,
    map_column: impl Fn(&Column) -> Result<Column>,
) -> Result<Arc<dyn PhysicalExpr>> {
    expr.transform_up(|expr| {
        if let Some(column) = expr.downcast_ref::<Column>() {
            let new_column = map_column(column)?;
            if new_column != *column {
                return Ok(Transformed::yes(Arc::new(new_column) as _));
            }
        } else if let Some(variable) = expr.downcast_ref::<LambdaVariable>()
            && old_input_len != new_input_len
        {
            let rebased = rebase_lambda_variable(variable, old_input_len, new_input_len)?;
            return Ok(Transformed::yes(rebased));
        }
        Ok(Transformed::no(expr))
    })
    .data()
}

/// Shifts a lambda parameter by the change in input width, for the reason
/// [`remap_filter_expr`] documents.
fn rebase_lambda_variable(
    variable: &LambdaVariable,
    old_input_len: usize,
    new_input_len: usize,
) -> Result<Arc<dyn PhysicalExpr>> {
    let offset = variable.index().checked_sub(old_input_len).ok_or_else(|| {
        internal_datafusion_err!(
            "Lambda parameter {variable} precedes the {old_input_len} input columns"
        )
    })?;
    Ok(Arc::new(LambdaVariable::new(
        new_input_len + offset,
        Arc::clone(variable.field()),
    )))
}

/// Prefix for the columns this rule adds when it splits a projection.
const LEAF_COLUMN_PREFIX: &str = "__datafusion_leaf";

/// Name of the column the split adds for the leaf expression at `index`.
///
/// Single source of truth: the lower projection's alias and the reference the
/// outer projection is rewritten to must agree, or the rewrite silently points
/// at nothing.
fn leaf_column_name(index: usize) -> String {
    format!("{LEAF_COLUMN_PREFIX}_{index}")
}

#[derive(Default)]
struct SplitRequirements<'a> {
    order_matters: bool,
    limit_above: bool,
    sort: Option<&'a LexOrdering>,
    repartition_sort: Option<&'a LexOrdering>,
}

/// Splits standalone and embedded projections from the root down.
///
/// The split can drop a column that gives the output its ordering. If an ancestor
/// relies on that ordering, the query would fail to plan, so this function tracks
/// whether the order matters.
#[cfg_attr(feature = "recursive_protection", recursive::recursive)]
fn split_projections(
    plan: Arc<dyn ExecutionPlan>,
    config: &ConfigOptions,
    requirements: SplitRequirements<'_>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let order_matters = requirements.order_matters;
    let split = if let Some(filter) = plan.downcast_ref::<FilterExec>() {
        try_prune_filter_input(filter)?
    } else {
        try_split_projection(&plan, &requirements)?
    };
    // An operator that absorbs a projection recomputes its own properties.
    let plan = match split {
        Some(split)
            if keeps_equivalences(&plan, &split)?
                && requirements.keeps_order(&plan, &split)? =>
        {
            split
        }
        _ => plan,
    };

    let required = plan.required_input_ordering();
    let maintains = plan.maintains_input_order();
    // LimitPushPastWindows and LimitPushdown can turn a sort into Top-K after
    // this pass. Keep its prefix even before the fetch reaches the sort.
    let may_fetch = requirements.limit_above || plan.fetch().is_some();
    let sort = plan.downcast_ref::<SortExec>();
    let topk = sort.filter(|_| may_fetch);
    let uses_sort_prefix = topk.is_some_and(SortExec::has_sort_prefix);
    // TopKRepartition can insert a second sort below an order-breaking shuffle.
    let repartition_sort = topk
        .filter(|sort| {
            config.optimizer.enable_topk_repartition
                && TopKRepartition::pushdown_target(sort).is_some()
        })
        .map(SortExec::expr);
    // A merge needs the projection itself to prove the order. Only a local
    // sort can be removed on the strength of its input's ordering alone.
    let pushed_sort = sort
        .filter(|_| !order_matters)
        .map(SortExec::expr)
        .or(requirements.repartition_sort)
        .filter(|_| config.optimizer.enable_sort_pushdown);
    let limit_below = may_fetch
        && !matches!(
            plan.limit_behavior(),
            LimitBehavior::Stops | LimitBehavior::Window(None)
        );
    let mut changed = false;
    let mut children = vec![];
    for ((child, required), maintains) in
        plan.children().into_iter().zip(required).zip(maintains)
    {
        let order_matters = required.is_some()
            || uses_sort_prefix
            || requirements.repartition_sort.is_some()
            || (order_matters
                && (maintains || child_satisfies_output_ordering(&plan, child)?));
        let new_child = split_projections(
            Arc::clone(child),
            config,
            SplitRequirements {
                order_matters,
                limit_above: limit_below,
                sort: pushed_sort,
                repartition_sort,
            },
        )?;
        changed |= !Arc::ptr_eq(child, &new_child);
        children.push(new_child);
    }
    if !changed {
        return Ok(plan);
    }
    plan.replace_children(
        children,
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
    )
}

impl SplitRequirements<'_> {
    fn keeps_order(
        &self,
        plan: &Arc<dyn ExecutionPlan>,
        split: &Arc<dyn ExecutionPlan>,
    ) -> Result<bool> {
        if self.order_matters && !keeps_orderings(plan, split)? {
            return Ok(false);
        }
        if let Some(sort) = self.sort
            && input_satisfies_sort(plan, sort)?
        {
            return input_satisfies_sort(split, sort);
        }
        Ok(true)
    }
}

// PushdownSort can eliminate a local sort even when the projection hides
// the column proving the order (e.g. a = CAST(c), ordered by c).
fn input_satisfies_sort(
    plan: &Arc<dyn ExecutionPlan>,
    sort: &LexOrdering,
) -> Result<bool> {
    let (input, projection) = if let Some(exec) = plan.downcast_ref::<ProjectionExec>() {
        (exec.input(), exec.projection_expr().clone())
    } else if let Some(filter) = plan.downcast_ref::<FilterExec>()
        && let Some(indices) = filter.projection()
    {
        (
            filter.input(),
            ProjectionExprs::from_indices(indices, &filter.input().schema()),
        )
    } else {
        return Ok(false);
    };
    if input.output_ordering().is_none() {
        return Ok(false);
    }
    let order = sort
        .iter()
        .cloned()
        .map(|mut key| {
            key.expr = projection.unproject_expr(&key.expr)?;
            Ok(key)
        })
        .collect::<Result<Vec<_>>>()?;
    input.equivalence_properties().ordering_satisfy(order)
}

/// Returns true if `child` has as many columns as `plan` and already satisfies
/// the output ordering of `plan`, read with the column indices of `plan`.
///
/// `UnionExec` does not claim to maintain the order of an input that is sorted
/// by more columns than the union, because `EnforceSorting` relies on that to
/// remove the finer sort. A split must still keep the ordering the union has.
///
/// The check is not exact for an operator that permutes its columns. A false
/// positive only keeps the ordering of the child, so it can miss a split but
/// cannot produce a wrong plan.
fn child_satisfies_output_ordering(
    plan: &Arc<dyn ExecutionPlan>,
    child: &Arc<dyn ExecutionPlan>,
) -> Result<bool> {
    let Some(ordering) = plan.output_ordering() else {
        return Ok(false);
    };
    if child.schema().fields().len() != plan.schema().fields().len() {
        return Ok(false);
    }
    child
        .equivalence_properties()
        .ordering_satisfy(ordering.clone())
}

// Hash and range partitioning would also need their keys remapped.
fn round_robin_input(input: &Arc<dyn ExecutionPlan>) -> Option<&Arc<dyn ExecutionPlan>> {
    let repartition = input.downcast_ref::<RepartitionExec>()?;
    matches!(repartition.partitioning(), Partitioning::RoundRobinBatch(_))
        .then(|| repartition.input())
}

/// After partial filter pushdown, the residual filter can own the projection.
/// Its predicate and output indices both refer to the original, wider input.
fn try_prune_filter_input(filter: &FilterExec) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let Some(output) = filter.projection() else {
        return Ok(None);
    };
    let Some(child) = round_robin_input(filter.input()) else {
        return Ok(None);
    };
    let width = child.schema().fields().len();
    let mut indices = output.to_vec();
    indices.extend(
        collect_columns(filter.predicate())
            .iter()
            .map(Column::index),
    );
    indices.sort_unstable();
    indices.dedup();
    if indices.len() == width {
        return Ok(None);
    }

    let predicate =
        rewrite_outer_expr(Arc::clone(filter.predicate()), &[], &indices, width)?.data;
    let projection = output
        .iter()
        .map(|i| remap_index(&indices, *i))
        .collect::<Result<Vec<_>>>()?;
    let new_child = prune_columns(child, &indices)?;
    let input = Arc::clone(filter.input()).replace_children(
        vec![new_child],
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
    )?;
    let filter = FilterExecBuilder::from(filter)
        .with_input(input)
        .with_predicate(predicate)
        // Clear the old indices: apply_projection otherwise composes them.
        .apply_projection(None)?
        .apply_projection(Some(projection))?
        .build()?;
    Ok(Some(Arc::new(filter)))
}

fn prune_columns(
    child: &Arc<dyn ExecutionPlan>,
    indices: &[usize],
) -> Result<Arc<dyn ExecutionPlan>> {
    if let Some(projected) = Arc::clone(child).try_project_columns(indices)? {
        return Ok(projected);
    }
    // A sort or window may need its key, but the repartition need not
    // carry it. A column-only projection can stay above that operator.
    let lower: Arc<dyn ExecutionPlan> = Arc::new(lower_projection(child, &[], indices)?);
    lower
        .transform_down(|plan| {
            let mut result = remove_unnecessary_projections(plan)?;
            // The first pass already visited the subtree below a stationary projection.
            if !result.transformed {
                result.tnr = TreeNodeRecursion::Jump;
            }
            Ok(result)
        })
        .data()
}

/// Splits a projection to extract leaf expressions or drop unused columns
/// before a round robin repartition. For example, after filter pushdown the
/// scan may still emit columns that only its predicate reads.
///
/// Only applies to a `ProjectionExec` directly above a round robin
/// `RepartitionExec` (see example below).
///
/// `benefits_from_input_partitioning` is true as soon as any expression is
/// `KeepInPlace`, which both inserts a `RepartitionExec` below the projection
/// and stops that projection descending past it, so a `MoveTowardsLeafNodes`
/// expression sharing it never reaches the source. Splitting leaves the
/// computation above the repartition, still parallelised.
///
/// # Example 1: Basic Split
///
/// The following plan's `ProjectionExec` mixes a leaf expression (`s['value']`)
/// that should be pushed to the scan with one that should not be pushed (`id +
/// 1`). Moving `s['value']` into the scan avoids reading other unnecessary
/// values.
///
/// ```text
/// ProjectionExec: expr=[s@1['value'] as v, id@0 + 1 as w]
///   RepartitionExec
///     DataSourceExec: projection=[id, s]
/// ```
///
/// Splitting first divides the projection in two:
/// 1. The lower projection computes the leaf expression.
/// 2. The upper projection is rewritten to refer to the output expression in
///    the lower projection (`__datafusion_leaf_0` in this example).
///
/// ```text
/// ProjectionExec: expr=[__datafusion_leaf_0@1 as v, id@0 + 1 as w]    <-- upper projection
///   RepartitionExec
///     ProjectionExec: expr=[id@0 as id, s@1['value'] as __datafusion_leaf_0]    <-- lower projection
///       DataSourceExec: projection=[id, s]
/// ```
///
/// The scan then absorbs the lower projection, and so reads only `s['value']`.
/// If it cannot, the plan is left unsplit.
///
/// ```text
/// ProjectionExec: expr=[__datafusion_leaf_0@1 as v, id@0 + 1 as w]
///   RepartitionExec
///     DataSourceExec: projection=[id, s@1['value'] as __datafusion_leaf_0]
/// ```
///
/// # Example 2: Sorted Properties
///
/// Table `t` has columns `(c, a, b, s)` and is sorted by `c`. `c` is an `INT`, `a`
/// and `b` are `BIGINT`, so the filter `c = a + b` compares `CAST(c AS BIGINT)`.
///
/// In the input plan, the projection reads `a` and `b` outside the leaf
/// `s['v']`, and nothing reads `c`. However, the scan is sorted on `c`, so also on
/// `CAST(c)`, and the predicate says that this is `a + b`, which is `k`. The merge
/// relies on that order.
///
/// ```text
/// SortPreservingMergeExec: [k@1 ASC]                         <-- needs the input sorted on k
///   ProjectionExec: expr=[s@3['v'] + 1 as l, a@1 + b@2 as k] <-- k comes from a and b
///     RepartitionExec
///       DataSourceExec: projection=[c, a, b, s], output_ordering=[c@0 ASC], predicate=CAST(c@0) = a@1 + b@2    <-- sorted on c
/// ```
///
/// The split must therefore pass `c` through as well as `a` and `b`. `a + b` equals
/// `CAST(c)`, not `c`, so without `c` in its output the scan has no expression to
/// report its order with, `k` is no longer known to be sorted, and the merge is
/// invalid. With `c` as a `BIGINT`, `a + b` would replace `c` and the split would
/// not need it. Instead, the split keeps `c`:
///
/// ```text
/// SortPreservingMergeExec: [k@1 ASC]
///   ProjectionExec: expr=[__datafusion_leaf_0@3 + 1 as l, a@1 + b@2 as k]
///     RepartitionExec
///       DataSourceExec: projection=[c, a, b, s@3['v'] as __datafusion_leaf_0], output_ordering=[c@0 ASC], predicate=CAST(c@0) = a@1 + b@2    <-- retains c, still sorted on c
/// ```
fn try_split_projection(
    plan: &Arc<dyn ExecutionPlan>,
    requirements: &SplitRequirements<'_>,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let Some(projection) = plan.downcast_ref::<ProjectionExec>() else {
        return Ok(None);
    };
    let Some(child) = round_robin_input(projection.input()) else {
        return Ok(None);
    };

    let leaves = collect_leaf_exprs(projection.expr())?;
    let passthrough_indices =
        choose_passthrough(plan, projection, child, &leaves, requirements)?;
    let new_child = if leaves.is_empty() {
        if passthrough_indices.len() == child.schema().fields().len() {
            return Ok(None);
        }
        prune_columns(child, &passthrough_indices)?
    } else {
        // A standalone projection would evaluate the leaves before parallelism.
        let lower = lower_projection(child, &leaves, &passthrough_indices)?;
        let Some(absorbed) = child.try_swapping_with_projection(&lower)? else {
            return Ok(None);
        };
        absorbed
    };

    rebuild_split(plan, projection, &leaves, &passthrough_indices, new_child).map(Some)
}

/// Returns the sorted indices of the `child` columns that a split passes through.
///
/// These are the columns that the upper projection (see
/// [`try_split_projection`]) reads outside of a leaf, plus any column that
/// an output property (like sortedness) relies on.
fn choose_passthrough(
    plan: &Arc<dyn ExecutionPlan>,
    projection: &ProjectionExec,
    child: &Arc<dyn ExecutionPlan>,
    leaves: &[Arc<dyn PhysicalExpr>],
    requirements: &SplitRequirements<'_>,
) -> Result<Vec<usize>> {
    // Pass through only the child columns the outer expressions still need. A
    // column used *only* inside an extracted leaf must be dropped, otherwise the
    // source keeps reading it: for `s['a'] + 1` that would read the whole struct
    // alongside the extracted field, which is worse than not splitting at all.
    let mut indices = collect_outer_columns(projection.expr(), leaves)?;
    let width = child.schema().fields().len();
    if leaves.is_empty() && indices.len() == width {
        return Ok(indices);
    }
    let properties = plan.equivalence_properties();
    let has_ordering = (requirements.order_matters && !properties.oeq_class().is_empty())
        || (requirements.sort.is_some()
            && projection.input().output_ordering().is_some());
    if !has_ordering && properties.eq_group().is_empty() {
        return Ok(indices);
    }
    let child_properties = child.equivalence_properties();
    // CAST(c) = a + b cannot carry the order of c through a column-only
    // projection. Fall back for output constants (already ordered) and for
    // column equalities (a retained column could stand in for the key).
    if leaves.is_empty()
        && indices.len() + 1 == width
        && requirements.order_matters
        && properties.eq_group().is_empty()
        && !properties.oeq_class().is_empty()
        && let [ordering] = child_properties.oeq_class().as_ref()
        && let [sort] = ordering.as_ref()
        && let Some(key) = sort.expr.downcast_ref::<Column>()
        && let Err(position) = indices.binary_search(&key.index())
        && let [class] = child_properties.eq_group().as_ref()
        && class.iter().all(|expr| !expr.is::<Column>())
    {
        indices.insert(position, key.index());
        return Ok(indices);
    }
    let lower_projection = Arc::new(lower_projection(child, leaves, &indices)?);
    let split = rebuild_split(plan, projection, leaves, &indices, lower_projection)?;

    // A property of the output can depend on a column that no expression reads.
    // With `CAST(c) = a + b`, input sorted by `c` sorts `a + b`, but the order cannot
    // be expressed without `c`. An ancestor may rely on it, so also pass through the
    // columns that the lost property can come from.
    let mut add_columns = |expr: &Arc<dyn PhysicalExpr>| {
        indices.extend(collect_columns(expr).iter().map(|column| column.index()));
    };
    if !keeps_equivalences(plan, &split)? {
        for class in child_properties.eq_group().iter() {
            for expr in class.iter() {
                if !holds_leaf(expr)? {
                    add_columns(expr);
                }
            }
        }
    }
    if !requirements.keeps_order(plan, &split)? {
        for ordering in child_properties.oeq_class().iter() {
            for sort_expr in ordering.iter() {
                add_columns(&sort_expr.expr);
            }
        }
    }
    indices.sort_unstable();
    indices.dedup();
    Ok(indices)
}

/// Returns the lower part of a split, which outputs the `child` columns at
/// `passthrough_indices` and then `leaves`.
fn lower_projection(
    child: &Arc<dyn ExecutionPlan>,
    leaves: &[Arc<dyn PhysicalExpr>],
    passthrough_indices: &[usize],
) -> Result<ProjectionExec> {
    let child_schema = child.schema();
    let mut lower_exprs = passthrough_indices
        .iter()
        .map(|&idx| {
            let field = child_schema.field(idx);
            ProjectionExpr {
                expr: Arc::new(Column::new(field.name(), idx)),
                alias: field.name().to_string(),
            }
        })
        .collect::<Vec<_>>();
    for (index, leaf) in leaves.iter().enumerate() {
        lower_exprs.push(ProjectionExpr {
            expr: Arc::clone(leaf),
            alias: leaf_column_name(index),
        });
    }
    ProjectionExec::try_new(lower_exprs, Arc::clone(child))
}

/// Returns `projection` over its repartition of `new_child`.
fn rebuild_split(
    plan: &Arc<dyn ExecutionPlan>,
    projection: &ProjectionExec,
    leaves: &[Arc<dyn PhysicalExpr>],
    passthrough_indices: &[usize],
    new_child: Arc<dyn ExecutionPlan>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let input_schema = projection.input().schema();
    let new_exprs = projection
        .expr()
        .iter()
        .map(|p| Arc::clone(&p.expr))
        .map_until_stop_and_collect(|expr| {
            rewrite_outer_expr(
                expr,
                leaves,
                passthrough_indices,
                input_schema.fields().len(),
            )
        })?;

    let recompute = ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute);
    let new_repartition =
        Arc::clone(projection.input()).replace_children(vec![new_child], recompute)?;
    // Dropping trailing fields can leave the projector valid, but not its plan properties.
    if !new_exprs.transformed
        && input_schema
            .fields()
            .starts_with(new_repartition.schema().fields())
    {
        return Arc::clone(plan).replace_children(vec![new_repartition], recompute);
    }

    let new_exprs = new_exprs
        .data
        .into_iter()
        .zip(projection.expr())
        .map(|(expr, p)| ProjectionExpr::new(expr, p.alias.clone()));
    // `try_new` would derive the output schema from the expressions alone and
    // drop the metadata the planner set, which `schema_check` then rejects.
    Ok(Arc::new(ProjectionExec::try_new_with_schema_metadata(
        new_exprs,
        new_repartition,
        projection.schema().as_ref(),
    )?))
}

/// Returns true if every constant and every equality that `old_plan` knows about
/// its output also holds for `new_plan`.
///
/// Sorts and repartitions keep both, so an ancestor can rely on them even across
/// an operator that destroys the ordering. Expressions that hold a leaf are not
/// compared: `s['v'] + 1 AS v, s` equates `v` with `s['v'] + 1`, and no split that
/// extracts `s['v']` can keep that.
fn keeps_equivalences(
    old_plan: &Arc<dyn ExecutionPlan>,
    new_plan: &Arc<dyn ExecutionPlan>,
) -> Result<bool> {
    let old_group = old_plan.equivalence_properties().eq_group();
    let new_group = new_plan.equivalence_properties().eq_group();
    for class in old_group.iter() {
        let mut first = None;
        for expr in class.iter() {
            if holds_leaf(expr)? {
                continue;
            }
            let first = first.get_or_insert(expr);
            let constant = old_group.is_expr_constant(expr);
            if !new_group.exprs_equal(first, expr)
                || (constant.is_some() && new_group.is_expr_constant(expr) != constant)
            {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

fn holds_leaf(expr: &Arc<dyn PhysicalExpr>) -> Result<bool> {
    expr.exists(|node| Ok(node.placement() == ExpressionPlacement::MoveTowardsLeafNodes))
}

/// Returns true if `new_plan` satisfies every output ordering of `old_plan`.
///
/// `RepartitionExec::preserve_order` is not enough to decide this, because a
/// repartition of a single input partition keeps the order without it.
fn keeps_orderings(
    old_plan: &Arc<dyn ExecutionPlan>,
    new_plan: &Arc<dyn ExecutionPlan>,
) -> Result<bool> {
    let new_properties = new_plan.equivalence_properties();
    for ordering in old_plan.equivalence_properties().oeq_class().iter() {
        if !new_properties.ordering_satisfy(ordering.iter().cloned())? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Collects the distinct outermost [`ExpressionPlacement::MoveTowardsLeafNodes`]
/// sub-expressions of `exprs`.
///
/// Recursion stops at a leaf, so one nested inside another is not collected too:
/// that would add a column no expression reads, and read more of the struct than
/// the outer leaf needs. Plain SQL does not reach it, because the logical
/// optimizer folds nested field access into a single call.
fn collect_leaf_exprs(exprs: &[ProjectionExpr]) -> Result<Vec<Arc<dyn PhysicalExpr>>> {
    let mut leaves: Vec<Arc<dyn PhysicalExpr>> = vec![];
    for proj_expr in exprs {
        proj_expr.expr.apply(|node| {
            if node.placement() == ExpressionPlacement::MoveTowardsLeafNodes {
                if !leaves.iter().any(|leaf| leaf == node) {
                    leaves.push(Arc::clone(node));
                }
                return Ok(TreeNodeRecursion::Jump);
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
    }
    Ok(leaves)
}

/// Collects the child column indices that `exprs` still reference *outside* the
/// extracted leaf sub-expressions, sorted and deduplicated.
///
/// Recursion stops at a leaf: columns used only inside one are supplied by the
/// lower projection itself and must not be passed through.
fn collect_outer_columns(
    exprs: &[ProjectionExpr],
    leaves: &[Arc<dyn PhysicalExpr>],
) -> Result<Vec<usize>> {
    let mut indices: Vec<usize> = vec![];
    for proj_expr in exprs {
        proj_expr.expr.apply(|node| {
            if leaves.iter().any(|leaf| leaf == node) {
                return Ok(TreeNodeRecursion::Jump);
            }
            if let Some(column) = node.downcast_ref::<Column>() {
                indices.push(column.index());
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
    }
    indices.sort_unstable();
    indices.dedup();
    Ok(indices)
}

/// The passthrough indices are sorted and distinct, even for repeated outputs.
fn remap_index(indices: &[usize], index: usize) -> Result<usize> {
    indices.binary_search(&index).map_err(|_| {
        internal_datafusion_err!(
            "projection split dropped column {index} that is still referenced"
        )
    })
}

/// Rewrites an outer expression against the split child schema:
/// every leaf sub-expression becomes a reference to the column the split added
/// for it, and every surviving column or lambda parameter is remapped to its
/// new index. `old_input_len` is the child's width before the split.
fn rewrite_outer_expr(
    expr: Arc<dyn PhysicalExpr>,
    leaves: &[Arc<dyn PhysicalExpr>],
    passthrough_indices: &[usize],
    old_input_len: usize,
) -> Result<Transformed<Arc<dyn PhysicalExpr>>> {
    // The leaf columns were appended after the passthrough ones.
    let first_leaf = passthrough_indices.len();
    let new_input_len = first_leaf + leaves.len();
    expr.transform_down(|node| {
        if let Some(pos) = leaves.iter().position(|leaf| leaf == &node) {
            let column = Column::new(&leaf_column_name(pos), first_leaf + pos);
            return Ok(Transformed::new(
                Arc::new(column) as Arc<dyn PhysicalExpr>,
                true,
                TreeNodeRecursion::Jump,
            ));
        }
        if let Some(column) = node.downcast_ref::<Column>() {
            let new_index = remap_index(passthrough_indices, column.index())?;
            if new_index != column.index() {
                let remapped = Column::new(column.name(), new_index);
                return Ok(Transformed::yes(Arc::new(remapped) as Arc<dyn PhysicalExpr>));
            }
        }
        // The split changes the input width, which moves the lambda parameters indexed
        // after it; see `remap_filter_expr`.
        if let Some(variable) = node.downcast_ref::<LambdaVariable>()
            && old_input_len != new_input_len
        {
            let rebased = rebase_lambda_variable(variable, old_input_len, new_input_len)?;
            return Ok(Transformed::yes(rebased));
        }
        Ok(Transformed::no(node))
    })
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::output_requirements::OutputRequirementExec;
    use arrow::datatypes::{DataType, Field, FieldRef, Schema};
    use datafusion_expr_common::operator::Operator;
    use datafusion_functions::core::get_field;
    use datafusion_functions::math::random;
    use datafusion_physical_expr::expressions::{binary, cast, lit};
    use datafusion_physical_expr::{Distribution, ScalarFunctionExpr};
    use datafusion_physical_expr_common::physical_expr::PhysicalExpr;
    use datafusion_physical_expr_common::sort_expr::PhysicalSortExpr;
    use datafusion_physical_plan::coalesce_partitions::CoalescePartitionsExec;
    use datafusion_physical_plan::displayable;
    use datafusion_physical_plan::empty::EmptyExec;
    use datafusion_physical_plan::sorts::partial_sort::PartialSortExec;
    use insta::assert_snapshot;
    use std::sync::Arc;

    // Unit tests, because no SQL is known that plans these two shapes.
    fn split_over(
        child: impl FnOnce(Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan>,
        partitioning: Partitioning,
    ) -> Result<String> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
        ]));
        let expr = binary(
            Arc::new(Column::new("b", 1)),
            Operator::Plus,
            lit(1),
            &schema,
        )?;
        let source = child(Arc::new(EmptyExec::new(schema).with_partitions(2)));
        let repartition = Arc::new(RepartitionExec::try_new(source, partitioning)?);
        let plan = Arc::new(ProjectionExec::try_new([(expr, "v".into())], repartition)?);
        let plan = ProjectionPushdown::new().optimize(plan, &ConfigOptions::default())?;
        Ok(displayable(plan.as_ref()).indent(false).to_string())
    }

    #[test]
    fn split_prunes_below_coalesce() -> Result<()> {
        let plan = split_over(
            |input| Arc::new(CoalescePartitionsExec::new(input)),
            Partitioning::RoundRobinBatch(4),
        )?;
        assert_snapshot!(plan, @r"
        ProjectionExec: expr=[b@0 + 1 as v]
          RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=1
            CoalescePartitionsExec
              ProjectionExec: expr=[b@1 as b]
                EmptyExec
        ");
        Ok(())
    }

    #[test]
    fn split_does_not_cross_hash_repartition() -> Result<()> {
        // The inner projection would absorb the pruning one.
        let plan = split_over(
            |input| {
                let columns =
                    [("b", 1, "a"), ("a", 0, "b")].map(|(name, index, alias)| {
                        let expr: Arc<dyn PhysicalExpr> =
                            Arc::new(Column::new(name, index));
                        (expr, alias.to_string())
                    });
                Arc::new(ProjectionExec::try_new(columns, input).unwrap())
            },
            Partitioning::Hash(vec![Arc::new(Column::new("a", 0))], 4),
        )?;
        assert_snapshot!(plan, @r"
        ProjectionExec: expr=[b@1 + 1 as v]
          RepartitionExec: partitioning=Hash([a@0], 4), input_partitions=2
            ProjectionExec: expr=[b@1 as a, a@0 as b]
              EmptyExec
        ");
        Ok(())
    }

    /// `PartialSortExec` requires that its input is sorted by the common prefix.
    #[test]
    fn split_keeps_partial_sort_prefix() -> Result<()> {
        let v = Field::new("v", DataType::Int32, false);
        let schema = Arc::new(Schema::new(vec![
            Field::new("c", DataType::Int32, false),
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
            Field::new_struct("s", vec![v], false),
        ]));
        let column = |name: &str, index| -> Arc<dyn PhysicalExpr> {
            Arc::new(Column::new(name, index))
        };
        let sum = binary(column("a", 1), Operator::Plus, column("b", 2), &schema)?;
        let get_v = Arc::new(ScalarFunctionExpr::try_new(
            get_field(),
            vec![column("s", 3), lit("v")],
            &schema,
            Arc::new(ConfigOptions::default()),
        )?);
        let leaf = binary(get_v, Operator::Plus, lit(1), &schema)?;

        // `w` leaves `CAST(c) = a + b` behind, so only `c` shows that `a + b` is sorted.
        let wide_c = cast(column("c", 0), &schema, DataType::Int64)?;
        let exprs = [
            (column("c", 0), "c"),
            (column("a", 1), "a"),
            (column("b", 2), "b"),
            (column("s", 3), "s"),
            (wide_c, "w"),
        ]
        .map(|(expr, alias)| (expr, alias.to_string()));
        let plan = ProjectionExec::try_new(exprs, Arc::new(EmptyExec::new(schema)))?;
        let sort_c = [PhysicalSortExpr::new_default(column("c", 0))].into();
        let plan = Arc::new(SortExec::new(sort_c, Arc::new(plan)));
        let predicate = binary(
            column("w", 4),
            Operator::Eq,
            Arc::clone(&sum),
            &plan.schema(),
        )?;
        let plan = Arc::new(FilterExec::try_new(predicate, plan)?);
        // Absorbs the lower part of the split. The rename keeps it from being removed.
        let exprs = [("c", "c2"), ("a", "a"), ("b", "b"), ("s", "s")]
            .into_iter()
            .enumerate()
            .map(|(index, (name, alias))| (column(name, index), alias.to_string()));
        let plan = Arc::new(ProjectionExec::try_new(exprs, plan)?);
        let partitioning = Partitioning::RoundRobinBatch(4);
        let plan = Arc::new(RepartitionExec::try_new(plan, partitioning)?);
        let exprs = [(sum, "k"), (column("a", 1), "a"), (leaf, "v")]
            .map(|(expr, alias)| (expr, alias.to_string()));
        let plan = Arc::new(ProjectionExec::try_new(exprs, plan)?);
        let sort_k = [("k", 0), ("a", 1)]
            .map(|(name, index)| PhysicalSortExpr::new_default(column(name, index)));
        let plan =
            PartialSortExec::new(sort_k.into(), plan, 1).with_preserve_partitioning(true);

        // The query needs no ordering, so only the `PartialSortExec` can protect it.
        let plan = OutputRequirementExec::new(
            Arc::new(plan),
            None,
            Distribution::UnspecifiedDistribution,
            None,
        );
        let plan = ProjectionPushdown::new()
            .optimize(Arc::new(plan), &ConfigOptions::default())?;
        assert_snapshot!(displayable(plan.as_ref()).indent(false), @"
        OutputRequirementExec: order_by=[], dist_by=Unspecified
          PartialSortExec: expr=[k@0 ASC, a@1 ASC], common_prefix_length=[1]
            ProjectionExec: expr=[a@1 + b@2 as k, a@1 as a, __datafusion_leaf_0@3 + 1 as v]
              RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=1, maintains_sort_order=true
                ProjectionExec: expr=[c@0 as c2, a@1 as a, b@2 as b, get_field(s@3, v) as __datafusion_leaf_0]
                  FilterExec: w@4 = a@1 + b@2, projection=[c@0, a@1, b@2, s@3]
                    SortExec: expr=[c@0 ASC], preserve_partitioning=[false]
                      ProjectionExec: expr=[c@0 as c, a@1 as a, b@2 as b, s@3 as s, CAST(c@0 AS Int64) as w]
                        EmptyExec
        ");
        Ok(())
    }

    #[tokio::test]
    async fn no_computation_does_not_project() -> Result<()> {
        let (left_schema, right_schema) = create_simple_schemas();
        let optimized_plan = run_test(
            left_schema,
            right_schema,
            a_x(),
            None,
            a_greater_than_x,
            JoinType::Inner,
        )?;

        assert_snapshot!(optimized_plan, @r"
        NestedLoopJoinExec: join_type=Inner, filter=a@0 > x@1
          EmptyExec
          EmptyExec
        ");
        Ok(())
    }

    #[tokio::test]
    async fn simple_push_down() -> Result<()> {
        let (left_schema, right_schema) = create_simple_schemas();
        let optimized_plan = run_test(
            left_schema,
            right_schema,
            a_x(),
            None,
            a_plus_one_greater_than_x_plus_one,
            JoinType::Inner,
        )?;

        assert_snapshot!(optimized_plan, @r"
        NestedLoopJoinExec: join_type=Inner, filter=join_proj_push_down_1@0 > join_proj_push_down_2@1, projection=[a@0, x@2]
          ProjectionExec: expr=[a@0 as a, a@0 + 1 as join_proj_push_down_1]
            EmptyExec
          ProjectionExec: expr=[x@0 as x, x@0 + 1 as join_proj_push_down_2]
            EmptyExec
        ");
        Ok(())
    }

    #[tokio::test]
    async fn pushes_down_all_top_level_conjuncts() -> Result<()> {
        let (left_schema, right_schema) = create_simple_schemas();
        let optimized_plan = run_test(
            left_schema,
            right_schema,
            a_x(),
            None,
            |schema| {
                binary(
                    lit(false),
                    Operator::And,
                    a_plus_one_greater_than_x_plus_one(schema)?,
                    schema,
                )
            },
            JoinType::Inner,
        )?;

        assert_snapshot!(optimized_plan, @r"
        NestedLoopJoinExec: join_type=Inner, filter=false AND join_proj_push_down_1@0 > join_proj_push_down_2@1, projection=[a@0, x@2]
          ProjectionExec: expr=[a@0 as a, a@0 + 1 as join_proj_push_down_1]
            EmptyExec
          ProjectionExec: expr=[x@0 as x, x@0 + 1 as join_proj_push_down_2]
            EmptyExec
        ");
        Ok(())
    }

    #[tokio::test]
    async fn does_not_push_down_volatile_functions() -> Result<()> {
        let (left_schema, right_schema) = create_simple_schemas();
        let optimized_plan = run_test(
            left_schema,
            right_schema,
            a_x(),
            None,
            a_plus_rand_greater_than_x,
            JoinType::Inner,
        )?;

        assert_snapshot!(optimized_plan, @r"
        NestedLoopJoinExec: join_type=Inner, filter=a@0 + rand() > x@1
          EmptyExec
          EmptyExec
        ");
        Ok(())
    }

    #[tokio::test]
    async fn complex_schema_push_down() -> Result<()> {
        let (left_schema, right_schema) = create_complex_schemas();

        let optimized_plan = run_test(
            left_schema,
            right_schema,
            a_b_x_z(),
            None,
            a_plus_b_greater_than_x_plus_z,
            JoinType::Inner,
        )?;

        assert_snapshot!(optimized_plan, @r"
        NestedLoopJoinExec: join_type=Inner, filter=join_proj_push_down_1@0 > join_proj_push_down_2@1, projection=[a@0, b@1, c@2, x@4, y@5, z@6]
          ProjectionExec: expr=[a@0 as a, b@1 as b, c@2 as c, a@0 + b@1 as join_proj_push_down_1]
            EmptyExec
          ProjectionExec: expr=[x@0 as x, y@1 as y, z@2 as z, x@0 + z@2 as join_proj_push_down_2]
            EmptyExec
        ");
        Ok(())
    }

    #[tokio::test]
    async fn push_down_with_existing_projections() -> Result<()> {
        let (left_schema, right_schema) = create_complex_schemas();

        let optimized_plan = run_test(
            left_schema,
            right_schema,
            a_b_x_z(),
            Some(vec![1, 3, 5]), // ("b", "x", "z")
            a_plus_b_greater_than_x_plus_z,
            JoinType::Inner,
        )?;

        assert_snapshot!(optimized_plan, @r"
        NestedLoopJoinExec: join_type=Inner, filter=join_proj_push_down_1@0 > join_proj_push_down_2@1, projection=[b@1, x@4, z@6]
          ProjectionExec: expr=[a@0 as a, b@1 as b, c@2 as c, a@0 + b@1 as join_proj_push_down_1]
            EmptyExec
          ProjectionExec: expr=[x@0 as x, y@1 as y, z@2 as z, x@0 + z@2 as join_proj_push_down_2]
            EmptyExec
        ");
        Ok(())
    }

    #[tokio::test]
    async fn left_semi_join_projection() -> Result<()> {
        let (left_schema, right_schema) = create_simple_schemas();

        let left_semi_join_plan = run_test(
            left_schema.clone(),
            right_schema.clone(),
            a_x(),
            None,
            a_plus_one_greater_than_x_plus_one,
            JoinType::LeftSemi,
        )?;

        assert_snapshot!(left_semi_join_plan, @r"
        NestedLoopJoinExec: join_type=LeftSemi, filter=join_proj_push_down_1@0 > join_proj_push_down_2@1, projection=[a@0]
          ProjectionExec: expr=[a@0 as a, a@0 + 1 as join_proj_push_down_1]
            EmptyExec
          ProjectionExec: expr=[x@0 as x, x@0 + 1 as join_proj_push_down_2]
            EmptyExec
        ");
        Ok(())
    }

    #[tokio::test]
    async fn right_semi_join_projection() -> Result<()> {
        let (left_schema, right_schema) = create_simple_schemas();
        let right_semi_join_plan = run_test(
            left_schema,
            right_schema,
            a_x(),
            None,
            a_plus_one_greater_than_x_plus_one,
            JoinType::RightSemi,
        )?;
        assert_snapshot!(right_semi_join_plan, @r"
        NestedLoopJoinExec: join_type=RightSemi, filter=join_proj_push_down_1@0 > join_proj_push_down_2@1, projection=[x@0]
          ProjectionExec: expr=[a@0 as a, a@0 + 1 as join_proj_push_down_1]
            EmptyExec
          ProjectionExec: expr=[x@0 as x, x@0 + 1 as join_proj_push_down_2]
            EmptyExec
        ");
        Ok(())
    }

    fn run_test(
        left_schema: Schema,
        right_schema: Schema,
        column_indices: Vec<ColumnIndex>,
        existing_projections: Option<Vec<usize>>,
        filter_expr_builder: impl FnOnce(&Schema) -> Result<Arc<dyn PhysicalExpr>>,
        join_type: JoinType,
    ) -> Result<String> {
        let left = Arc::new(EmptyExec::new(Arc::new(left_schema.clone())));
        let right = Arc::new(EmptyExec::new(Arc::new(right_schema.clone())));

        let join_fields: Vec<_> = column_indices
            .iter()
            .map(|ci| match ci.side {
                JoinSide::Left => left_schema.field(ci.index).clone(),
                JoinSide::Right => right_schema.field(ci.index).clone(),
                JoinSide::None => unreachable!(),
            })
            .collect();
        let join_schema = Arc::new(Schema::new(join_fields));

        let filter_expr = filter_expr_builder(join_schema.as_ref())?;

        let join_filter = JoinFilter::new(filter_expr, column_indices, join_schema);

        let join = NestedLoopJoinExec::try_new(
            left,
            right,
            Some(join_filter),
            &join_type,
            existing_projections,
        )?;

        let optimizer = ProjectionPushdown::new();
        let optimized_plan = optimizer.optimize(Arc::new(join), &Default::default())?;

        let displayable_plan = displayable(optimized_plan.as_ref()).indent(false);
        Ok(displayable_plan.to_string())
    }

    fn create_simple_schemas() -> (Schema, Schema) {
        let left_schema = Schema::new(vec![Field::new("a", DataType::Int32, false)]);
        let right_schema = Schema::new(vec![Field::new("x", DataType::Int32, false)]);

        (left_schema, right_schema)
    }

    fn create_complex_schemas() -> (Schema, Schema) {
        let left_schema = Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
            Field::new("c", DataType::Int32, false),
        ]);

        let right_schema = Schema::new(vec![
            Field::new("x", DataType::Int32, false),
            Field::new("y", DataType::Int32, false),
            Field::new("z", DataType::Int32, false),
        ]);

        (left_schema, right_schema)
    }

    fn a_x() -> Vec<ColumnIndex> {
        vec![
            ColumnIndex {
                index: 0,
                side: JoinSide::Left,
            },
            ColumnIndex {
                index: 0,
                side: JoinSide::Right,
            },
        ]
    }

    fn a_b_x_z() -> Vec<ColumnIndex> {
        vec![
            ColumnIndex {
                index: 0,
                side: JoinSide::Left,
            },
            ColumnIndex {
                index: 1,
                side: JoinSide::Left,
            },
            ColumnIndex {
                index: 0,
                side: JoinSide::Right,
            },
            ColumnIndex {
                index: 2,
                side: JoinSide::Right,
            },
        ]
    }

    fn a_plus_one_greater_than_x_plus_one(
        join_schema: &Schema,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        let left_expr = binary(
            Arc::new(Column::new("a", 0)),
            Operator::Plus,
            lit(1),
            join_schema,
        )?;
        let right_expr = binary(
            Arc::new(Column::new("x", 1)),
            Operator::Plus,
            lit(1),
            join_schema,
        )?;
        binary(left_expr, Operator::Gt, right_expr, join_schema)
    }

    fn a_plus_rand_greater_than_x(join_schema: &Schema) -> Result<Arc<dyn PhysicalExpr>> {
        let left_expr = binary(
            Arc::new(Column::new("a", 0)),
            Operator::Plus,
            Arc::new(ScalarFunctionExpr::new(
                "rand",
                random(),
                vec![],
                FieldRef::new(Field::new("out", DataType::Float64, false)),
                Arc::new(ConfigOptions::default()),
            )),
            join_schema,
        )?;
        let right_expr = Arc::new(Column::new("x", 1));
        binary(left_expr, Operator::Gt, right_expr, join_schema)
    }

    fn a_greater_than_x(join_schema: &Schema) -> Result<Arc<dyn PhysicalExpr>> {
        binary(
            Arc::new(Column::new("a", 0)),
            Operator::Gt,
            Arc::new(Column::new("x", 1)),
            join_schema,
        )
    }

    fn a_plus_b_greater_than_x_plus_z(
        join_schema: &Schema,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        let lhs = binary(
            Arc::new(Column::new("a", 0)),
            Operator::Plus,
            Arc::new(Column::new("b", 1)),
            join_schema,
        )?;
        let rhs = binary(
            Arc::new(Column::new("x", 2)),
            Operator::Plus,
            Arc::new(Column::new("z", 3)),
            join_schema,
        )?;
        binary(lhs, Operator::Gt, rhs, join_schema)
    }
}
