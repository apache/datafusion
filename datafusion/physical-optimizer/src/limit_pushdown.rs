// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! [`LimitPushdown`] pushes `LIMIT` down through `ExecutionPlan`s to reduce
//! data transfer as much as possible.
//!
//! # Plan Limit Absorption
//! In addition to pushing down `GlobalLimitExec` and `LocalLimitExec` nodes in
//! the plan, some operators can "absorb" a limit and stop early during
//! execution.
//!
//! ## Background: vectorized volcano execution model
//! DataFusion uses a batched volcano model. For most operators, output is
//! produced in batches of `datafusion.execution.batch_size` (default 8192), so
//! the batch sizes typically look like:
//! ```text
//! 8192, 8192, ..., 8192, 100 (the final batch may be partial)
//! ```
//!
//! ## Example
//! For a join with an expensive, selective predicate:
//! ```text
//! GlobalLimitExec: skip=0, fetch=10
//! -- NestedLoopJoinExec(on=expr_expensive_and_selective)
//! --- DataSourceExec()
//! --- DataSourceExec()
//! ```
//!
//! Under this model, `NestedLoopJoinExec` would keep working until it can emit
//! a full batch (8192 rows), even though the query only needs 10. If the limit
//! cannot be pushed below the join, we can still embed it inside the join so it
//! stops once the limit is satisfied. The transformed plan looks like:
//!
//! ```text
//! NestedLoopJoinExec(on=expr_expensive_and_selective, fetch=10)
//! --- DataSourceExec()
//! --- DataSourceExec()
//! ```
//!
//! ## Implementation
//! The current optimizer rule optionally pushes `fetch` requirements into
//! operators via [`ExecutionPlan::with_fetch`].
//!
//! To support early termination in operators, [`LimitedBatchCoalescer`](https://docs.rs/datafusion/latest/datafusion/physical_plan/coalesce/struct.LimitedBatchCoalescer.html)
//! can help manage the output buffer.
//!
//! Reference implementation in Hash Join: <https://github.com/apache/datafusion/pull/20228>

use std::any::Any;
use std::fmt::Debug;
use std::sync::Arc;

use crate::PhysicalOptimizerRule;
use crate::optimizer::{
    ConfigOnlyContext, PhysicalOptimizerContext, with_statistics_context,
};
use crate::row_bound::{RowBound, limit_node, place};

use datafusion_common::config::ConfigOptions;
use datafusion_common::error::Result;
use datafusion_common::stats::Precision;
use datafusion_common::tree_node::{Transformed, TreeNodeRecursion};
use datafusion_physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion_physical_plan::empty::EmptyExec;
use datafusion_physical_plan::execution_plan::replace_children_if_necessary;
use datafusion_physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion_physical_plan::placeholder_row::PlaceholderRowExec;
use datafusion_physical_plan::projection::ProjectionExec;
use datafusion_physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion_physical_plan::statistics::{StatisticsArgs, StatisticsContext};
use datafusion_physical_plan::{ExecutionPlan, ExecutionPlanProperties, LimitBehavior};
/// This rule inspects [`ExecutionPlan`]'s and pushes down the fetch limit from
/// the parent to the child if applicable.
#[derive(Default, Debug)]
pub struct LimitPushdown {}

impl LimitPushdown {
    #[expect(missing_docs)]
    pub fn new() -> Self {
        Self {}
    }
}

impl PhysicalOptimizerRule for LimitPushdown {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.optimize_with_context(plan, &ConfigOnlyContext::new(config))
    }

    fn optimize_with_context(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        context: &dyn PhysicalOptimizerContext,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        with_statistics_context(context, |stats_ctx| {
            push_limits(plan, Above::Nothing, stats_ctx)
        })
    }

    fn name(&self) -> &str {
        "LimitPushdown"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// The row bound a node receives from its ancestors.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Above {
    /// No bound.
    Nothing,
    /// `OFFSET skip LIMIT fetch` that no ancestor enforces yet: it must be
    /// placed at or above the first node it can't pass.
    Open(RowBound, LimitScope),
    /// A bound an ancestor already enforces, with its `skip` applied. A node
    /// below may stop after `fetch` rows; nothing else is required of it. A
    /// limit node further down is still folded in and placed again.
    Enforced(Option<usize>),
}

/// What a row bound counts: the rows of one partition, or of all of them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LimitScope {
    /// The combined output of all partitions, as `GlobalLimitExec` enforces.
    /// Only a node with a single output partition can enforce it: a fetch on a
    /// node with several partitions limits each of them.
    Global,
    /// Each output partition on its own, as `LocalLimitExec` enforces.
    Local,
}

impl LimitScope {
    /// The scope that holds when both do: `Global` dominates, since a global
    /// bound must be discharged even when an outer per-partition bound is
    /// still open, and the single-partition output that satisfies it is then
    /// subject to the outer bound as a whole too.
    fn join(self, other: Self) -> Self {
        if self == Self::Global || other == Self::Global {
            Self::Global
        } else {
            Self::Local
        }
    }
}

impl Above {
    fn open(bound: RowBound, scope: LimitScope) -> Self {
        // A per-partition bound never skips rows: an `OFFSET` counts rows
        // across partitions.
        debug_assert!(scope == LimitScope::Global || bound.skip == 0);
        if bound == RowBound::default() {
            Above::Nothing
        } else {
            Above::Open(bound, scope)
        }
    }

    fn bound(self) -> RowBound {
        match self {
            Above::Nothing => RowBound::default(),
            Above::Open(bound, _) => bound,
            Above::Enforced(fetch) => RowBound::fetch(fetch),
        }
    }

    /// `self` above a node that enforces its own `fetch` (a TopK, a scan with
    /// a row limit, ...). The node enforces the combined bound unless rows
    /// still have to be skipped above it, or its fetch is looser than the
    /// bound requires.
    fn above_fetching_node(self, fetch: usize) -> Self {
        let combined = self.bound().over(RowBound::fetch(Some(fetch)));
        match self {
            Above::Open(bound, scope) => {
                let absorbed = bound.skip == 0
                    && bound.fetch.is_none_or(|required| fetch <= required);
                if absorbed {
                    Above::Enforced(Some(fetch))
                } else {
                    Above::Open(combined, scope)
                }
            }
            Above::Nothing | Above::Enforced(_) => Above::Enforced(combined.fetch),
        }
    }
}

/// What a node does with a bound from its parent.
#[derive(Clone, Copy)]
enum Step {
    /// A limit node: its bound is folded in and the node removed.
    Limit { bound: RowBound, scope: LimitScope },
    /// Passes the bound to every child, and drops it here. Below a node with
    /// several output partitions the bound applies to each partition, so this
    /// keeps the same rows only when each output partition is one input
    /// partition (`UnionExec`, `ProjectionExec`).
    Pass,
    /// Combines partitions, so it sees every row and can enforce the whole
    /// bound itself.
    Merge,
    /// The bound can't go below this node.
    Stop,
}

fn step(plan: &Arc<dyn ExecutionPlan>) -> Step {
    match plan.limit_behavior() {
        // The only nodes whose bound is known to hold for the rows of a single
        // partition. Another node reporting `Limit` may limit each of its
        // output partitions, so a bound stays above it.
        LimitBehavior::Limit { skip, fetch } => {
            // `is` follows `downcast_delegate`, so a wrapper that reports its
            // delegate's `Limit` would be folded as a limit node and leave the
            // delegate to be folded again.
            let concrete = plan.as_ref() as &dyn Any;
            let scope = if concrete.is::<GlobalLimitExec>() {
                LimitScope::Global
            } else if concrete.is::<LocalLimitExec>() {
                LimitScope::Local
            } else {
                return Step::Stop;
            };
            Step::Limit {
                bound: RowBound { skip, fetch },
                scope,
            }
        }
        // A leaf has no input to pass the bound to, e.g. a custom scan that
        // reports the deprecated `supports_limit_pushdown`. Passing it would
        // drop the limit.
        LimitBehavior::CopyToChildren | LimitBehavior::MoveToInput
            if plan.children().is_empty() =>
        {
            Step::Stop
        }
        // Below a node whose children have more partitions than it outputs,
        // the bound would apply to each of them and keep too many rows. The
        // node takes the bound like a merge: it stays above, and each child
        // gets a copy.
        LimitBehavior::CopyToChildren | LimitBehavior::MoveToInput
            if combines_partitions(plan) =>
        {
            Step::Merge
        }
        LimitBehavior::CopyToChildren | LimitBehavior::MoveToInput => Step::Pass,
        LimitBehavior::Merge => Step::Merge,
        // LimitPushPastWindows handles windows.
        LimitBehavior::Stops | LimitBehavior::Window(_) => Step::Stop,
    }
}

/// Whether the children of `plan` have more partitions in total than it
/// outputs.
fn combines_partitions(plan: &Arc<dyn ExecutionPlan>) -> bool {
    let input_partitions: usize = plan
        .children()
        .iter()
        .map(|child| child.output_partitioning().partition_count())
        .sum();
    input_partitions > plan.output_partitioning().partition_count()
}

/// Runs [`LimitPushdown`] on `plan`, for rules that add a limit node to a
/// subtree after `LimitPushdown` has run.
pub(crate) fn push_down_limits(
    plan: Arc<dyn ExecutionPlan>,
    stats_ctx: &StatisticsContext,
) -> Result<Arc<dyn ExecutionPlan>> {
    push_limits(plan, Above::Nothing, stats_ctx)
}

/// Pushes the bounds of all limit nodes in `plan` down as far as they pass,
/// and writes each one once, at the first node that can enforce it:
///
/// - a merge, which takes it as its own fetch, with a [`GlobalLimitExec`] on
///   top;
/// - a node with several output partitions, which merges them first when the
///   bound counts rows across partitions;
/// - otherwise the first node the bound can't pass, which takes it as its
///   fetch or gets a limit node on top.
///
/// Below the place a bound is enforced, nodes that can stop early are given
/// it as a fetch too. Operators can't skip rows, so a bound with an `OFFSET`
/// always keeps a [`GlobalLimitExec`] where it is enforced.
///
/// [`GlobalLimitExec`]: datafusion_physical_plan::limit::GlobalLimitExec
fn push_limits(
    mut plan: Arc<dyn ExecutionPlan>,
    mut above: Above,
    stats_ctx: &StatisticsContext,
) -> Result<Arc<dyn ExecutionPlan>> {
    let (plan, below) = loop {
        let step = step(&plan);
        // A fetch on a node with several output partitions limits each of
        // them, so a bound counted across all partitions is enforced above a
        // merge of them instead.
        if let Above::Open(bound, LimitScope::Global) = above
            && plan.output_partitioning().partition_count() > 1
        {
            let hint = Above::Enforced(bound.input_rows());
            let child = push_limits(plan, hint, stats_ctx)?;
            return Ok(place_on_merge(merge_partitions(child), above));
        }
        // A merge keeps the boundedness of its input, which may be unbounded:
        // its own fetch cannot make it bounded, so the bound is enforced above
        // it. Its input is pushed first, as the hint below the merge.
        if matches!(step, Step::Merge) {
            // A merge with several output partitions routes rows to them, so
            // its fetch counts rows per output; a fetch below it would stop
            // each input partition early and change the rows an output holds.
            let hint = if plan.output_partitioning().partition_count() > 1 {
                Above::Nothing
            } else {
                match above {
                    // A merge with a fetch lets its input stop early too.
                    Above::Nothing | Above::Enforced(None) => {
                        Above::Enforced(plan.fetch())
                    }
                    Above::Open(bound, _) => Above::Enforced(merge_fetch(&plan, bound)),
                    Above::Enforced(Some(fetch)) => {
                        Above::Enforced(merge_fetch(&plan, RowBound::fetch(Some(fetch))))
                    }
                }
            };
            let child = push_children(plan, hint, stats_ctx)?;
            return Ok(place_on_merge(child, above));
        }
        match fold_limit(&plan, step, above, stats_ctx)? {
            Some((input, folded)) => (plan, above) = (input, folded),
            None => break apply_bound(plan, step, above),
        }
    };

    push_children(plan, below, stats_ctx)
}

/// Pushes `below` into every child of `plan`.
fn push_children(
    plan: Arc<dyn ExecutionPlan>,
    below: Above,
    stats_ctx: &StatisticsContext,
) -> Result<Arc<dyn ExecutionPlan>> {
    let children = plan.children();
    let mut changed = false;
    let new_children = children
        .into_iter()
        .map(|child| {
            let new_child = push_limits(Arc::clone(child), below, stats_ctx)?;
            changed |= !Arc::ptr_eq(child, &new_child);
            Ok(new_child)
        })
        .collect::<Result<_>>()?;
    if changed {
        replace_children_if_necessary(plan, new_children)
    } else {
        Ok(plan)
    }
}

/// Writes `above` on a merge node whose output is `plan`.
fn place_on_merge(plan: Arc<dyn ExecutionPlan>, above: Above) -> Arc<dyn ExecutionPlan> {
    match above {
        Above::Nothing | Above::Enforced(None) => plan,
        // A limit on several output partitions caps each of them. A bound that
        // skips rows counts them across partitions and was merged into one
        // stream before it got here.
        Above::Open(bound, _) if plan.output_partitioning().partition_count() > 1 => {
            debug_assert_eq!(bound.skip, 0);
            limit_node(plan, bound)
        }
        Above::Open(bound, _) => enforce_on_merge(plan, bound),
        Above::Enforced(Some(fetch)) => enforce_fetch_on_merge(plan, fetch),
    }
}

/// Merges the partitions of `plan` into one stream, keeping its order when it
/// has one.
fn merge_partitions(plan: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    match plan.output_ordering() {
        Some(ordering) => Arc::new(SortPreservingMergeExec::new(ordering.clone(), plan)),
        None => Arc::new(CoalescePartitionsExec::new(plan)),
    }
}

/// Enforces `bound` on `plan`, whose output is one stream of all partitions.
///
/// The merge takes `skip + fetch` as its own fetch so it can stop early, and a
/// [`GlobalLimitExec`] applies the bound on top: a merge keeps the boundedness
/// of its input, which may be unbounded, while a global limit is always
/// bounded.
fn enforce_on_merge(
    plan: Arc<dyn ExecutionPlan>,
    bound: RowBound,
) -> Arc<dyn ExecutionPlan> {
    let merge = plan.with_fetch(merge_fetch(&plan, bound)).unwrap_or(plan);
    Arc::new(GlobalLimitExec::new(merge, bound.skip, bound.fetch))
}

/// The fetch a merge stops at while enforcing `bound`: `skip + fetch` rows,
/// but never looser than the fetch it already stops at.
fn merge_fetch(plan: &Arc<dyn ExecutionPlan>, bound: RowBound) -> Option<usize> {
    match (plan.fetch(), bound.input_rows()) {
        (Some(current), Some(required)) => Some(current.min(required)),
        (current, required) => current.or(required),
    }
}

/// If `plan` is a limit node, returns its input and `above` combined with the
/// limit's bound. Otherwise returns `None`.
fn fold_limit(
    plan: &Arc<dyn ExecutionPlan>,
    step: Step,
    above: Above,
    stats_ctx: &StatisticsContext,
) -> Result<Option<(Arc<dyn ExecutionPlan>, Above)>> {
    let Step::Limit {
        bound: limit,
        scope,
    } = step
    else {
        return Ok(None);
    };
    let input = Arc::clone(plan.children()[0]);
    let bound = above.bound().over(limit);
    let scope = match above {
        Above::Open(_, outer) => outer.join(scope),
        _ => scope,
    };
    // Exact statistics may prove the input already has few enough rows. The
    // bound is kept so a nested limit can still be combined with it.
    let above = if limit_satisfied_by_input(&input, bound, stats_ctx)? {
        Above::Enforced(bound.fetch)
    } else {
        Above::open(bound, scope)
    };
    Ok(Some((input, above)))
}

/// Applies `above` to `plan`, which is not a limit node. Returns the new plan
/// and the bound its children receive.
fn apply_bound(
    plan: Arc<dyn ExecutionPlan>,
    step: Step,
    above: Above,
) -> (Arc<dyn ExecutionPlan>, Above) {
    if matches!(step, Step::Merge) {
        // A bound counted across partitions goes above the merge, on one
        // stream when it has several. A per-partition one caps each of them
        // where it is, and a merge that outputs several cannot be merged
        // again without changing which rows each of them holds.
        let merges = matches!(above, Above::Open(_, LimitScope::Global))
            && plan.output_partitioning().partition_count() > 1;
        let plan = if merges { merge_partitions(plan) } else { plan };
        // A merge with several outputs routes rows to them, so a fetch below
        // would change which rows each output holds.
        let below = if plan.output_partitioning().partition_count() > 1 {
            Above::Nothing
        } else {
            match above {
                Above::Open(bound, _) => Above::Enforced(merge_fetch(&plan, bound)),
                above => above,
            }
        };
        return (place_on_merge(plan, above), below);
    }
    let above = match plan.fetch() {
        Some(fetch) => above.above_fetching_node(fetch),
        None => above,
    };
    match (step, above) {
        (_, Above::Nothing | Above::Enforced(None)) => (plan, Above::Nothing),
        // Only an OFFSET: it is placed here, operators can't skip.
        (_, Above::Open(bound, _)) if bound.fetch.is_none() => {
            (limit_node(plan, bound), Above::Nothing)
        }
        (Step::Limit { .. } | Step::Merge, _) => {
            unreachable!("limit nodes are folded and merges placed before apply_bound")
        }
        (Step::Pass, above) => (plan, above),
        (Step::Stop, Above::Open(bound, _)) => (place(plan, bound), Above::Nothing),
        (Step::Stop, Above::Enforced(fetch)) => {
            (plan.with_fetch(fetch).unwrap_or(plan), Above::Nothing)
        }
    }
}

/// Enforces `fetch` on a merge. A merge over an unbounded input stays
/// unbounded however small its fetch is, while a global limit is always
/// bounded, so the bound needs a [`GlobalLimitExec`] there.
fn enforce_fetch_on_merge(
    plan: Arc<dyn ExecutionPlan>,
    fetch: usize,
) -> Arc<dyn ExecutionPlan> {
    let unbounded = plan.output_partitioning().partition_count() == 1
        && plan.properties().boundedness.is_unbounded();
    let merge = plan
        .with_fetch(merge_fetch(&plan, RowBound::fetch(Some(fetch))))
        .unwrap_or(plan);
    if unbounded {
        Arc::new(GlobalLimitExec::new(merge, 0, Some(fetch)))
    } else {
        merge
    }
}

/// The state [`pushdown_limit_helper`] carries from one node to the next.
#[deprecated(
    since = "56.0.0",
    note = "LimitPushdown no longer works one node at a time; run the `LimitPushdown` rule"
)]
#[derive(Clone, Debug)]
pub struct GlobalRequirements {
    fetch: Option<usize>,
    skip: usize,
    satisfied: bool,
    scope: LimitScope,
}

#[expect(deprecated)]
impl Default for GlobalRequirements {
    fn default() -> Self {
        Self {
            fetch: None,
            skip: 0,
            satisfied: false,
            scope: LimitScope::Global,
        }
    }
}

#[expect(deprecated)]
impl From<GlobalRequirements> for Above {
    fn from(state: GlobalRequirements) -> Self {
        let bound = RowBound {
            skip: state.skip,
            fetch: state.fetch,
        };
        if state.satisfied && bound.skip == 0 {
            Above::Enforced(bound.fetch)
        } else {
            Above::open(bound, state.scope)
        }
    }
}

#[expect(deprecated)]
impl From<Above> for GlobalRequirements {
    fn from(above: Above) -> Self {
        match above {
            Above::Nothing => GlobalRequirements::default(),
            Above::Open(bound, scope) => GlobalRequirements {
                fetch: bound.fetch,
                skip: bound.skip,
                scope,
                ..Self::default()
            },
            Above::Enforced(fetch) => GlobalRequirements {
                fetch,
                satisfied: true,
                ..Self::default()
            },
        }
    }
}

/// Applies the [`LimitPushdown`] rule to one node. A limit node is removed and
/// [`TreeNodeRecursion::Stop`] is returned; call again on its input.
///
/// Computes statistics with a new [`StatisticsContext`] that has no statistics
/// providers.
#[deprecated(
    since = "56.0.0",
    note = "LimitPushdown no longer works one node at a time; run the `LimitPushdown` rule"
)]
#[expect(deprecated)]
pub fn pushdown_limit_helper(
    pushdown_plan: Arc<dyn ExecutionPlan>,
    global_state: GlobalRequirements,
) -> Result<(Transformed<Arc<dyn ExecutionPlan>>, GlobalRequirements)> {
    let above = Above::from(global_state);
    let step = step(&pushdown_plan);
    if let Some((input, above)) =
        fold_limit(&pushdown_plan, step, above, &StatisticsContext::new())?
    {
        return Ok((
            Transformed::new(input, true, TreeNodeRecursion::Stop),
            above.into(),
        ));
    }
    let original = Arc::clone(&pushdown_plan);
    let (plan, below) = apply_bound(pushdown_plan, step, above);
    let transformed = !Arc::ptr_eq(&original, &plan);
    Ok((
        Transformed::new_transformed(plan, transformed),
        below.into(),
    ))
}

/// Returns true if exact input statistics prove that applying the limit would
/// not remove any rows.
fn limit_satisfied_by_input(
    plan: &Arc<dyn ExecutionPlan>,
    bound: RowBound,
    stats_ctx: &StatisticsContext,
) -> Result<bool> {
    let (0, Some(fetch)) = (bound.skip, bound.fetch) else {
        return Ok(false);
    };

    if plan.output_partitioning().partition_count() != 1 {
        return Ok(false);
    }

    let Some(num_rows) = limit_eliminable_exact_num_rows(plan, stats_ctx)? else {
        return Ok(false);
    };

    Ok(num_rows <= fetch)
}

/// Returns exact row counts only from a conservative whitelist of operators
/// whose row-count guarantees are strong enough to remove a limit.
fn limit_eliminable_exact_num_rows(
    plan: &Arc<dyn ExecutionPlan>,
    stats_ctx: &StatisticsContext,
) -> Result<Option<usize>> {
    // Unwrap any wrapping ProjectionExec layers; projections preserve row count
    // but may derive statistics in ways that are not trustworthy, so we peek
    // through them to the underlying producer.
    let mut current = plan;
    while let Some(projection) = current.downcast_ref::<ProjectionExec>() {
        current = projection.input();
    }

    if current.is::<EmptyExec>() {
        return Ok(Some(0));
    }

    if current.is::<PlaceholderRowExec>() {
        return Ok(Some(1));
    }

    if matches!(
        stats_ctx
            .compute_arc(current, &StatisticsArgs::new())?
            .num_rows,
        Precision::Exact(0)
    ) {
        return Ok(Some(0));
    }

    Ok(None)
}

// See tests in datafusion/core/tests/physical_optimizer
