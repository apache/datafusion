// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Sort Pushdown Optimization
//!
//! This optimizer attempts to push sort requirements down through the execution plan
//! tree to data sources that can natively handle them (e.g., by scanning files in
//! reverse order).
//!
//! ## How it works
//!
//! 1. Detects `SortExec` nodes in the plan
//! 2. Calls `try_pushdown_sort()` on the input to recursively push the sort requirement
//! 3. Each node type defines its own pushdown behavior:
//!    - **Transparent nodes** (BufferExec, RepartitionExec, etc.) delegate to
//!      their children and wrap the result
//!    - **Data sources** (DataSourceExec) check if they can optimize for the ordering
//!    - **Blocking nodes** return `Unsupported` to stop pushdown
//! 4. Based on the result:
//!    - `Exact`: Remove the Sort operator (data source guarantees perfect ordering)
//!    - `Inexact`: Keep Sort and use the optimized input if it preserves useful ordering
//!    - `Unsupported`: No change
//!
//! ## Capabilities
//!
//! - **Sort elimination**: when a data source's natural ordering satisfies the
//!   request, return `Exact` and remove the `SortExec` entirely. Preserves
//!   `fetch` (LIMIT) from the eliminated `SortExec` for early termination,
//!   pushed down as far as [`LimitPushdown`] would push it.
//! - **Statistics-based file sorting**: sort files within each partition by
//!   min/max statistics. When files are non-overlapping but listed in wrong
//!   order (e.g., alphabetical order ≠ sort key order), this fixes the ordering
//!   and enables sort elimination. Works for both single-partition and
//!   multi-partition plans with multi-file groups.
//! - **Reverse scan optimization**: when required sort is the reverse of the data source's
//!   natural ordering, enable reverse scanning (reading row groups in reverse order)
//! - **Prefix matching**: if data has ordering [A DESC, B ASC] and query needs
//!   [A DESC], the existing ordering satisfies the requirement (`Exact`).
//!   If the query needs [A ASC] (reverse of the prefix), a reverse scan is
//!   used (`Inexact`, `SortExec` retained)
//!
//! Related issue: <https://github.com/apache/datafusion/issues/17348>
//!
//! [`LimitPushdown`]: crate::limit_pushdown::LimitPushdown

use crate::PhysicalOptimizerRule;
use crate::limit_pushdown::push_down_limits;
use crate::optimizer::{
    ConfigOnlyContext, PhysicalOptimizerContext, with_statistics_context,
};
use crate::projection_pushdown::keeps_orderings;
use datafusion_common::Result;
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{
    Transformed, TransformedResult, TreeNode, TreeNodeRecursion,
};
use datafusion_physical_expr::PhysicalSortExpr;
use datafusion_physical_plan::SortOrderPushdownResult;
use datafusion_physical_plan::buffer::BufferExec;
use datafusion_physical_plan::coop::CooperativeExec;
use datafusion_physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion_physical_plan::sorts::sort::SortExec;
use datafusion_physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion_physical_plan::statistics::StatisticsContext;
use datafusion_physical_plan::union::UnionExec;
use datafusion_physical_plan::{
    ExecutionPlan, ExecutionPlanProperties, replace_children_if_necessary,
};
use std::any::Any;
use std::sync::Arc;

/// A PhysicalOptimizerRule that attempts to push down sort requirements to data sources.
///
/// See module-level documentation for details.
#[derive(Debug, Clone, Default)]
pub struct PushdownSort;

impl PushdownSort {
    pub fn new() -> Self {
        Self {}
    }
}

impl PhysicalOptimizerRule for PushdownSort {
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
        let config = context.config_options();
        // Check if sort pushdown optimization is enabled
        if !config.optimizer.enable_sort_pushdown {
            return Ok(plan);
        }

        let buffer_capacity = config.execution.sort_pushdown_buffer_capacity;
        with_statistics_context(context, |stats_ctx| {
            pushdown_sorts(plan, buffer_capacity, stats_ctx)
        })
    }

    fn name(&self) -> &str {
        "PushdownSort"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

fn pushdown_sorts(
    plan: Arc<dyn ExecutionPlan>,
    buffer_capacity: usize,
    stats_ctx: &StatisticsContext,
) -> Result<Arc<dyn ExecutionPlan>> {
    // Use transform_down to find and optimize all SortExec nodes (including nested ones)
    // Also handles SPM → SortExec pattern to insert BufferExec when sort is eliminated
    plan.transform_down(|plan: Arc<dyn ExecutionPlan>| {
        // Pattern 1: SPM → SortExec(preserve_partitioning)
        // When we eliminate the SortExec, SPM loses its memory buffer and reads
        // directly from I/O-bound sources. Insert a BufferExec to compensate.
        if let Some(spm) = plan.downcast_ref::<SortPreservingMergeExec>()
            && let Some(sort_child) = spm.input().downcast_ref::<SortExec>()
            && sort_child.preserve_partitioning()
        {
            let sort_input = Arc::clone(sort_child.input());
            if input_has_fetch(&sort_input)? {
                return Ok(Transformed::no(plan));
            }
            let required_ordering = sort_child.expr();
            let input_partitions = sort_input.output_partitioning().partition_count();
            match sort_input.try_pushdown_sort(required_ordering)? {
                // The sort's fetch applies to each partition. With more
                // partitions it would keep more rows in total, which the merge
                // only trims back when its own fetch is no larger. A merge
                // cannot run over no partitions.
                SortOrderPushdownResult::Exact { inner }
                    if inner.output_partitioning().partition_count() == 0
                        || (inner.output_partitioning().partition_count()
                            != input_partitions
                            && !merge_fetch_covers(sort_child.fetch(), spm.fetch())) =>
                {
                    return Ok(Transformed::no(plan));
                }
                SortOrderPushdownResult::Exact { inner } => {
                    // Preserve fetch (LIMIT) from the eliminated SortExec.
                    // Use LocalLimitExec (not Global) since input is multi-partition.
                    let inner = if let Some(fetch) = sort_child.fetch() {
                        push_down_limits(
                            Arc::new(LocalLimitExec::new(inner, fetch)),
                            stats_ctx,
                        )?
                    } else {
                        inner
                    };
                    // Insert BufferExec to replace SortExec's buffering role.
                    // SortExec buffered all data in memory; BufferExec provides
                    // bounded buffering so SPM doesn't stall on I/O.
                    let capacity = partition_buffer_capacity(
                        buffer_capacity,
                        input_partitions,
                        &inner,
                    );
                    let buffered: Arc<dyn ExecutionPlan> =
                        Arc::new(BufferExec::new(inner, capacity));
                    let new_spm =
                        SortPreservingMergeExec::new(spm.expr().clone(), buffered)
                            .with_fetch(spm.fetch());
                    return Ok(Transformed::yes(Arc::new(new_spm)));
                }
                SortOrderPushdownResult::Inexact { inner } => {
                    let Some(inner) = select_inexact_input(sort_child, inner)? else {
                        // Do not revisit this sort as a standalone TopK.
                        return Ok(Transformed::new(
                            plan,
                            false,
                            TreeNodeRecursion::Jump,
                        ));
                    };
                    let new_sort = SortExec::new(required_ordering.clone(), inner)
                        .with_fetch(sort_child.fetch())
                        .with_preserve_partitioning(true);
                    let new_spm = SortPreservingMergeExec::new(
                        spm.expr().clone(),
                        Arc::new(new_sort),
                    )
                    .with_fetch(spm.fetch());
                    // The replacement already has the required
                    // `SortPreservingMergeExec` parent. Do not descend
                    // into its `SortExec` child and treat it as a
                    // standalone TopK.
                    return Ok(Transformed::new(
                        Arc::new(new_spm),
                        true,
                        TreeNodeRecursion::Jump,
                    ));
                }
                SortOrderPushdownResult::Unsupported => {
                    return Ok(Transformed::no(plan));
                }
            }
        }

        // Pattern 2: Standalone SortExec (no SPM parent)
        let Some(sort_exec) = plan.downcast_ref::<SortExec>() else {
            return Ok(Transformed::no(plan));
        };

        let sort_input = Arc::clone(sort_exec.input());
        if input_has_fetch(&sort_input)? {
            return Ok(Transformed::no(plan));
        }
        let required_ordering = sort_exec.expr();

        // Try to push the sort requirement down through the plan tree
        // Each node type defines its own pushdown behavior via try_pushdown_sort()
        let input_partitions = sort_input.output_partitioning().partition_count();
        match sort_input.try_pushdown_sort(required_ordering)? {
            SortOrderPushdownResult::Exact { inner }
                if inner.output_partitioning().partition_count() != input_partitions =>
            {
                // The source answered with a different number of partitions, each in
                // the requested order. A sort that needed a single partition becomes a
                // merge of them, with the fetch applied to every partition and to the
                // merge. Leave a sort that kept its partitions, since its parent relies
                // on them, and a source with no partitions, since a merge cannot run
                // over none.
                if sort_exec.preserve_partitioning()
                    || inner.output_partitioning().partition_count() == 0
                {
                    return Ok(Transformed::no(plan));
                }
                let inner = match sort_exec.fetch() {
                    Some(fetch) => push_down_limits(
                        Arc::new(LocalLimitExec::new(inner, fetch)),
                        stats_ctx,
                    )?,
                    None => inner,
                };
                // As in the merge pattern above, a buffer takes over the sort's
                // buffering so the merge does not stall on I/O.
                let capacity =
                    partition_buffer_capacity(buffer_capacity, input_partitions, &inner);
                let buffered: Arc<dyn ExecutionPlan> =
                    Arc::new(BufferExec::new(inner, capacity));
                let merge =
                    SortPreservingMergeExec::new(required_ordering.clone(), buffered)
                        .with_fetch(sort_exec.fetch());
                Ok(Transformed::yes(Arc::new(merge)))
            }
            SortOrderPushdownResult::Exact { inner } => {
                // Data source guarantees perfect ordering - remove the Sort operator.
                //
                // If the SortExec carried a fetch (LIMIT), we must preserve it.
                // Keep whether the limit applies to each partition or to the
                // entire input, then push it down as far as it goes, e.g.
                // through a projection into the source.
                if let Some(fetch) = sort_exec.fetch() {
                    let limit: Arc<dyn ExecutionPlan> =
                        if sort_exec.preserve_partitioning() {
                            Arc::new(LocalLimitExec::new(inner, fetch))
                        } else {
                            Arc::new(GlobalLimitExec::new(inner, 0, Some(fetch)))
                        };
                    Ok(Transformed::yes(push_down_limits(limit, stats_ctx)?))
                } else {
                    Ok(Transformed::yes(inner))
                }
            }
            SortOrderPushdownResult::Inexact { inner } => {
                // A standalone multi-partition TopK still needs a global merge
                // even when the input rewrite would lose useful ordering.
                let needs_global_topk = sort_exec.preserve_partitioning()
                    && sort_exec.fetch().is_some()
                    && input_partitions > 1;
                let new_sort: Arc<dyn ExecutionPlan> =
                    match select_inexact_input(sort_exec, inner)? {
                        Some(inner) => Arc::new(
                            SortExec::new(required_ordering.clone(), inner)
                                .with_fetch(sort_exec.fetch())
                                .with_preserve_partitioning(
                                    sort_exec.preserve_partitioning(),
                                ),
                        ),
                        None if needs_global_topk => Arc::clone(&plan),
                        None => return Ok(Transformed::no(plan)),
                    };
                if needs_global_topk {
                    let new_spm =
                        SortPreservingMergeExec::new(required_ordering.clone(), new_sort)
                            .with_fetch(sort_exec.fetch());
                    // Do not descend into the newly inserted
                    // `SortExec`, or this standalone branch will wrap it
                    // in another `SortPreservingMergeExec`.
                    Ok(Transformed::new(
                        Arc::new(new_spm),
                        true,
                        TreeNodeRecursion::Jump,
                    ))
                } else {
                    Ok(Transformed::yes(new_sort))
                }
            }
            SortOrderPushdownResult::Unsupported => {
                // Cannot optimize for this ordering - no change
                Ok(Transformed::no(plan))
            }
        }
    })
    .data()
}

/// A fully ordered input lets SortExec pass batches through. With a fetch,
/// even a partial prefix lets TopK stop early. Check at the sort's input
/// because intervening operators can infer ordering the scan cannot see.
fn select_inexact_input(
    sort: &SortExec,
    inner: Arc<dyn ExecutionPlan>,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let input = sort.input();
    if inner.output_partitioning().partition_count()
        != input.output_partitioning().partition_count()
    {
        return Ok(None);
    }

    let (prefix, satisfied) = input
        .equivalence_properties()
        .extract_common_sort_prefix(sort.expr().clone())?;
    if satisfied {
        // A pass-through sort can expose a longer ordering to its parent.
        let preserved = inner
            .equivalence_properties()
            .ordering_satisfy(sort.expr().clone())?
            && keeps_orderings(input, &inner)?;
        return Ok(preserved.then_some(inner));
    }
    if sort.fetch().is_none() || prefix.is_empty() {
        return Ok(Some(inner));
    }

    let preserves_prefix = |plan: &Arc<dyn ExecutionPlan>| -> Result<bool> {
        let (new_prefix, satisfied) = plan
            .equivalence_properties()
            .extract_common_sort_prefix(sort.expr().clone())?;
        Ok(satisfied || new_prefix.starts_with(&prefix))
    };
    if preserves_prefix(&inner)? {
        return Ok(Some(inner));
    }

    let mixed = preserve_union_prefix(input, &inner, &prefix)?;
    Ok((!Arc::ptr_eq(input, &mixed) && preserves_prefix(&mixed)?).then_some(mixed))
}

/// UnionExec rewrites its inputs independently, in order. Keep rewrites
/// that preserve the common prefix even if another branch loses it.
fn preserve_union_prefix(
    input: &Arc<dyn ExecutionPlan>,
    candidate: &Arc<dyn ExecutionPlan>,
    prefix: &[PhysicalSortExpr],
) -> Result<Arc<dyn ExecutionPlan>> {
    // Only pair concrete nodes. A delegating wrapper may have different children.
    let before = input.as_ref() as &dyn Any;
    let after = candidate.as_ref() as &dyn Any;
    if before.type_id() == after.type_id()
        && (before.is::<BufferExec>() || before.is::<CooperativeExec>())
    {
        let child =
            preserve_union_prefix(input.children()[0], candidate.children()[0], prefix)?;
        return replace_children_if_necessary(Arc::clone(input), vec![child]);
    }
    let (Some(old), Some(new)) = (
        before.downcast_ref::<UnionExec>(),
        after.downcast_ref::<UnionExec>(),
    ) else {
        return Ok(Arc::clone(input));
    };
    let mut inputs = old.inputs().clone();
    for (child, rewritten) in inputs.iter_mut().zip(new.inputs()) {
        if child.output_partitioning().partition_count()
            == rewritten.output_partitioning().partition_count()
            && rewritten
                .equivalence_properties()
                .ordering_satisfy(prefix.iter().cloned())?
        {
            *child = Arc::clone(rewritten);
        }
    }
    replace_children_if_necessary(Arc::clone(input), inputs)
}

/// Whether a merge with `merge_fetch` returns the same rows when the
/// per-partition `sort_fetch` below it applies to more partitions: true when
/// the sort keeps every row, or the merge keeps no more rows than one partition.
fn merge_fetch_covers(sort_fetch: Option<usize>, merge_fetch: Option<usize>) -> bool {
    match sort_fetch {
        None => true,
        Some(sort_fetch) => {
            merge_fetch.is_some_and(|merge_fetch| merge_fetch <= sort_fetch)
        }
    }
}

/// Per-partition capacity of the `BufferExec` that replaces a removed sort.
///
/// When `inner` keeps the partitions of the sort's input, each one gets
/// `buffer_capacity`, as before. When the source changed the partition count, it
/// chose the count, which can be large, and a partition whose rows sort after
/// another's keeps reading until its buffer is full, so the partitions share
/// `buffer_capacity` instead of each taking all of it. A partition still buffers
/// at least one batch.
fn partition_buffer_capacity(
    buffer_capacity: usize,
    input_partitions: usize,
    inner: &Arc<dyn ExecutionPlan>,
) -> usize {
    let partitions = inner.output_partitioning().partition_count();
    if partitions == input_partitions {
        buffer_capacity
    } else {
        (buffer_capacity / partitions.max(1)).max(1)
    }
}

/// Whether a node below this sort has a fetch. A fetch keeps the first rows in the
/// input's current order, so changing that order would change which rows it keeps.
fn input_has_fetch(input: &Arc<dyn ExecutionPlan>) -> Result<bool> {
    input.exists(|node| Ok(node.fetch().is_some()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion_expr::Operator;
    use datafusion_physical_expr::expressions::{binary, col, lit};
    use datafusion_physical_plan::filter::FilterExec;
    use datafusion_physical_plan::test::TestMemoryExec;

    #[test]
    fn inexact_pushdown_preserves_normalized_ordering() -> Result<()> {
        let names = ["a", "b", "c"];
        let schema = Arc::new(Schema::new(
            names.map(|name| Arc::new(Field::new(name, DataType::Int64, false))),
        ));
        let [a, b, c] =
            names.map(|name| PhysicalSortExpr::new_default(col(name, &schema).unwrap()));
        let scan = TestMemoryExec::try_new(&[vec![]], Arc::clone(&schema), None)?;
        let predicate = binary(Arc::clone(&a.expr), Operator::Eq, lit(1i64), &schema)?;
        let by_b: Arc<dyn ExecutionPlan> = Arc::new(
            scan.clone()
                .try_with_sort_information(vec![[b.clone()].into()])?,
        );
        let by_a: Arc<dyn ExecutionPlan> =
            Arc::new(scan.try_with_sort_information(vec![[a.clone()].into()])?);
        let input: Arc<dyn ExecutionPlan> =
            Arc::new(FilterExec::try_new(predicate, Arc::clone(&by_b))?);

        // A constant key satisfies the entire ordering with an empty prefix.
        let sort = SortExec::new([a.clone()].into(), Arc::clone(&input));
        assert!(select_inexact_input(&sort, by_b)?.is_none());
        assert!(select_inexact_input(&sort, Arc::clone(&input))?.is_some());

        // TopK can stop within ties on a using [b]. An equally long prefix
        // of [a] loses that benefit. A sort without a fetch uses neither.
        let sort = SortExec::new([a, b, c].into(), input);
        assert!(select_inexact_input(&sort, Arc::clone(&by_a))?.is_some());
        let topk = sort.with_fetch(Some(3));
        assert!(select_inexact_input(&topk, by_a)?.is_none());
        Ok(())
    }
}
