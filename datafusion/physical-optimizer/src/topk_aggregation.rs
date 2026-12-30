// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! An optimizer rule that detects aggregate operations that could use a limited bucket count

use std::sync::Arc;

use crate::PhysicalOptimizerRule;
use arrow::compute::SortOptions;
use datafusion_common::Result;
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion_physical_expr::expressions::Column;
use datafusion_physical_plan::ExecutionPlan;
use datafusion_physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion_physical_plan::execution_plan::CardinalityEffect;
use datafusion_physical_plan::materialized_cte::MaterializedCteExec;
use datafusion_physical_plan::projection::ProjectionExec;
use datafusion_physical_plan::sorts::sort::SortExec;
use datafusion_physical_plan::windows::{BoundedWindowAggExec, WindowAggExec};
use itertools::Itertools;

/// An optimizer rule that transforms Sort + Limit above a grouped Aggregate to use
/// a more efficient Grouped TopK aggregation implementation when possible.
///
/// For example, a query like
///
/// ```sql
/// SELECT trace_id, MAX(timestamp)
/// FROM traces
/// GROUP BY trace_id
/// ORDER BY MAX(timestamp) DESC
/// LIMIT 10
/// ```
///
/// is planned as a `SortExec` with a `fetch` above an `AggregateExec` (left).
/// After this rule, the `AggregateExec` uses a [`GroupedTopKAggregateStream`]
/// that retains only the best `N` groups (right).
///
/// [`GroupedTopKAggregateStream`]: mod@datafusion_physical_plan::aggregates#4-grouped-topk-aggregation
///
/// ```text
///          Before                                        After
///
/// ┌────────────────────────────┐             ┌────────────────────────────┐
/// │ SortExec: TopK(fetch=10)   │             │ SortExec: TopK(fetch=10)   │
/// │ expr=[max(timestamp) DESC] │             │ expr=[max(timestamp) DESC] │
/// └────────────────────────────┘             └────────────────────────────┘
///               ▲                                          ▲
///               │ every group                              │ at most 10 groups
///               │                                          │
/// ┌────────────────────────────┐             ┌────────────────────────────┐
/// │ AggregateExec              │             │ AggregateExec, lim=[10]    │
/// │ gby=[trace_id]             │             │ gby=[trace_id]             │
/// │ aggr=[max(timestamp)]      │  ────────▶  │ aggr=[max(timestamp)]      │
/// │                            │             │                            │
/// │ hash table holding         │             │ priority map holding only  │
/// │ every group                │             │ the 10 best groups         │
/// └────────────────────────────┘             └────────────────────────────┘
///               ▲                                          ▲
///               │                                          │
/// ┌────────────────────────────┐             ┌────────────────────────────┐
/// │ input                      │             │ input                      │
/// └────────────────────────────┘             └────────────────────────────┘
/// ```
///
/// Without this rule, the aggregate computes the aggregates for **all** groups
/// in the input, and the sort then discards all but `N` of them.
///
/// `GroupedTopKAggregateStream` keeps only the best `N` groups in a
/// priority map rather than a hash table and the `SortExec` simply
/// enforces the final ordering and row count.
///
/// See the "Grouped TopK aggregation" section of the
/// [`aggregates`](mod@datafusion_physical_plan::aggregates) module documentation
/// for more details.
///
/// This rule is enabled by default and is controlled by the
/// [`datafusion.optimizer.enable_topk_aggregation`](datafusion_common::config::OptimizerOptions::enable_topk_aggregation)
/// setting.
///
/// # Identifying the optimization in `EXPLAIN` output
///
/// When this rule applies, the `AggregateExec` lines in the physical plan show
/// a `lim=[N]` entry, for example:
///
/// ```text
///     AggregateExec: ... aggr=[max(...)], lim=[10] <-- LIM
/// ```
#[derive(Debug)]
pub struct TopKAggregation {}

impl TopKAggregation {
    /// Create a new `TopKAggregation`
    pub fn new() -> Self {
        Self {}
    }

    /// Push the bound into eligible aggregates to retain fewer groups; keep the
    /// sort to enforce the final ordering and row count.
    ///
    /// ```txt
    /// Before:
    /// Sort(fetch=K)
    ///   Aggregate
    ///     input
    ///
    /// After:
    /// Sort(fetch=K)
    ///   Aggregate(TopK(k))
    ///     input
    /// ```
    fn push_down_topk(
        plan: Arc<dyn ExecutionPlan>,
        limit: usize,
        sort_col: &Column,
        sort_options: SortOptions,
    ) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
        if let Some(aggr) = plan.downcast_ref::<AggregateExec>() {
            let mode = *aggr.mode();
            let Some(aggr) =
                aggr.clone()
                    .try_optimize_topk(limit, sort_col.name(), sort_options)
            else {
                return Ok(Transformed::no(plan));
            };
            let aggr: Arc<dyn ExecutionPlan> = Arc::new(aggr.data);
            return match mode {
                // Multi-stage aggregates need their paired Partial stage
                // optimized too; PartialReduce sits between Final and Partial.
                AggregateMode::Final
                | AggregateMode::FinalPartitioned
                | AggregateMode::PartialReduce => {
                    let mut t = aggr.map_children(|child| {
                        Self::push_down_topk(child, limit, sort_col, sort_options)
                    })?;
                    t.transformed = true;
                    Ok(t)
                }
                // Partial, Single, and SinglePartitioned finish this aggregate;
                // stop here so an inner AggregateExec does not inherit the limit.
                AggregateMode::Partial
                | AggregateMode::Single
                | AggregateMode::SinglePartitioned => Ok(Transformed::yes(aggr)),
            };
        }

        if let Some(proj) = plan.downcast_ref::<ProjectionExec>() {
            let Some(src_col) = proj
                .expr()
                .get(sort_col.index())
                .and_then(|e| e.expr.downcast_ref::<Column>())
                .cloned()
            else {
                // The sort orders by a computed expression whose order can differ
                // from the aggregate's (e.g. `-min(x)` reverses it).
                return Ok(Transformed::no(plan));
            };
            return plan.map_children(|child| {
                Self::push_down_topk(child, limit, &src_col, sort_options)
            });
        }

        if plan.downcast_ref::<MaterializedCteExec>().is_some() {
            // The first child is the shared CTE body; limiting it would drop
            // rows that other references to the CTE need.
            return Ok(Transformed::no(plan));
        }

        if plan.downcast_ref::<WindowAggExec>().is_some()
            || plan.downcast_ref::<BoundedWindowAggExec>().is_some()
        {
            // Window functions read across rows (e.g. `count(*) OVER ()`), so
            // dropping groups below a window changes its output even though the
            // window preserves row count.
            return Ok(Transformed::no(plan));
        }

        match plan.cardinality_effect() {
            CardinalityEffect::Equal | CardinalityEffect::GreaterEqual => plan
                .map_children(|child| {
                    Self::push_down_topk(child, limit, sort_col, sort_options)
                }),
            CardinalityEffect::Unknown | CardinalityEffect::LowerEqual => {
                Ok(Transformed::no(plan))
            }
        }
    }

    fn transform_sort(plan: &Arc<dyn ExecutionPlan>) -> Option<Arc<dyn ExecutionPlan>> {
        let sort = plan.downcast_ref::<SortExec>()?;

        let child = sort.children().into_iter().exactly_one().ok()?;
        let order = sort.properties().output_ordering()?;
        let order = order.iter().exactly_one().ok()?;
        let sort_col = order.expr.downcast_ref::<Column>()?;
        let limit = sort.fetch()?;

        let transformed =
            Self::push_down_topk(Arc::clone(child), limit, sort_col, order.options)
                .ok()?;
        if !transformed.transformed {
            return None;
        }
        let sort = SortExec::new(sort.expr().clone(), transformed.data)
            .with_fetch(sort.fetch())
            .with_preserve_partitioning(sort.preserve_partitioning());
        Some(Arc::new(sort))
    }
}

impl Default for TopKAggregation {
    fn default() -> Self {
        Self::new()
    }
}

impl PhysicalOptimizerRule for TopKAggregation {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if config.optimizer.enable_topk_aggregation {
            plan.transform_down(|plan| {
                Ok(if let Some(plan) = TopKAggregation::transform_sort(&plan) {
                    Transformed::yes(plan)
                } else {
                    Transformed::no(plan)
                })
            })
            .data()
        } else {
            Ok(plan)
        }
    }

    fn name(&self) -> &str {
        "LimitAggregation"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

// see `aggregates_topk.slt` for end-to-end SQL tests

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion_common::ScalarValue;
    use datafusion_common::tree_node::TreeNodeRecursion;
    use datafusion_expr::{WindowFrame, WindowFrameBound, WindowFrameUnits};
    use datafusion_functions_window::row_number::row_number_udwf;
    use datafusion_physical_expr::expressions::col;
    use datafusion_physical_expr::window::StandardWindowExpr;
    use datafusion_physical_expr::{LexOrdering, PhysicalSortExpr};
    use datafusion_physical_plan::aggregates::PhysicalGroupBy;
    use datafusion_physical_plan::placeholder_row::PlaceholderRowExec;
    use datafusion_physical_plan::repartition::RepartitionExec;
    use datafusion_physical_plan::windows::create_udwf_window_expr;
    use datafusion_physical_plan::{InputOrderMode, Partitioning};

    fn test_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]))
    }

    fn distinct_agg(
        mode: AggregateMode,
        col_name: &str,
        input: Arc<dyn ExecutionPlan>,
        input_schema: SchemaRef,
    ) -> Arc<dyn ExecutionPlan> {
        let group_expr = vec![(
            col(col_name, &input.schema()).unwrap(),
            col_name.to_string(),
        )];
        let group_by = PhysicalGroupBy::new_single(group_expr);
        Arc::new(
            AggregateExec::try_new(mode, group_by, vec![], vec![], input, input_schema)
                .unwrap(),
        )
    }

    fn sort_with_limit(
        input: Arc<dyn ExecutionPlan>,
        col_name: &str,
        limit: usize,
    ) -> Arc<dyn ExecutionPlan> {
        let sort_expr = PhysicalSortExpr::new(
            col(col_name, &input.schema()).unwrap(),
            SortOptions::default(),
        );
        Arc::new(
            SortExec::new(LexOrdering::new(vec![sort_expr]).unwrap(), input)
                .with_fetch(Some(limit)),
        )
    }

    fn optimize(plan: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        let config = ConfigOptions::new();
        TopKAggregation::new().optimize(plan, &config).unwrap()
    }

    fn collect_agg_limits(
        plan: &Arc<dyn ExecutionPlan>,
    ) -> Vec<(AggregateMode, Option<usize>)> {
        let mut limits = vec![];
        plan.apply(|node| {
            if let Some(aggr) = node.downcast_ref::<AggregateExec>() {
                limits.push((*aggr.mode(), aggr.limit_options().map(|l| l.limit())));
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        limits
    }

    fn row_number_window_expr(
        input: &Arc<dyn ExecutionPlan>,
    ) -> Arc<dyn datafusion_physical_plan::WindowExpr> {
        let schema = input.schema();
        let ordering = [PhysicalSortExpr::new(
            col("k", &schema).unwrap(),
            SortOptions::default(),
        )];
        Arc::new(StandardWindowExpr::new(
            create_udwf_window_expr(
                &row_number_udwf(),
                &[],
                &schema,
                "rn".to_string(),
                false,
            )
            .unwrap(),
            &[],
            &ordering,
            Arc::new(WindowFrame::new_bounds(
                WindowFrameUnits::Rows,
                WindowFrameBound::Preceding(ScalarValue::UInt64(None)),
                WindowFrameBound::CurrentRow,
            )),
        ))
    }

    #[test]
    fn does_not_push_limit_past_window_agg() {
        let input: Arc<dyn ExecutionPlan> =
            Arc::new(PlaceholderRowExec::new(test_schema()));
        let agg = distinct_agg(AggregateMode::Single, "k", input, test_schema());
        let window_expr = row_number_window_expr(&agg);
        let window: Arc<dyn ExecutionPlan> =
            Arc::new(WindowAggExec::try_new(vec![window_expr], agg, false).unwrap());
        let plan = sort_with_limit(window, "k", 1);

        let optimized = optimize(plan);
        assert_eq!(
            collect_agg_limits(&optimized),
            vec![(AggregateMode::Single, None)]
        );
    }

    #[test]
    fn does_not_push_limit_past_bounded_window_agg() {
        let input: Arc<dyn ExecutionPlan> =
            Arc::new(PlaceholderRowExec::new(test_schema()));
        let agg = distinct_agg(AggregateMode::Single, "k", input, test_schema());
        let window_expr = row_number_window_expr(&agg);
        let window: Arc<dyn ExecutionPlan> = Arc::new(
            BoundedWindowAggExec::try_new(
                vec![window_expr],
                agg,
                InputOrderMode::Linear,
                false,
            )
            .unwrap(),
        );
        let plan = sort_with_limit(window, "k", 1);

        let optimized = optimize(plan);
        assert_eq!(
            collect_agg_limits(&optimized),
            vec![(AggregateMode::Single, None)]
        );
    }

    #[test]
    fn does_not_push_limit_into_nested_single_aggregate() {
        let input: Arc<dyn ExecutionPlan> =
            Arc::new(PlaceholderRowExec::new(test_schema()));
        let inner = distinct_agg(AggregateMode::Single, "k", input, test_schema());
        let inner_schema = inner.schema();
        let outer = distinct_agg(AggregateMode::Single, "k", inner, inner_schema);
        let plan = sort_with_limit(outer, "k", 5);

        let optimized = optimize(plan);
        assert_eq!(
            collect_agg_limits(&optimized),
            vec![
                (AggregateMode::Single, Some(5)),
                (AggregateMode::Single, None),
            ]
        );
    }

    #[test]
    fn does_not_push_limit_into_nested_multistage_aggregate() {
        let input: Arc<dyn ExecutionPlan> =
            Arc::new(PlaceholderRowExec::new(test_schema()));
        let inner_partial =
            distinct_agg(AggregateMode::Partial, "k", input, test_schema());
        let inner_repart: Arc<dyn ExecutionPlan> = Arc::new(
            RepartitionExec::try_new(
                inner_partial,
                Partitioning::Hash(vec![col("k", &test_schema()).unwrap()], 4),
            )
            .unwrap(),
        );
        let inner_final = distinct_agg(
            AggregateMode::FinalPartitioned,
            "k",
            inner_repart,
            test_schema(),
        );
        let outer_input_schema = inner_final.schema();
        let outer_partial = distinct_agg(
            AggregateMode::Partial,
            "k",
            inner_final,
            Arc::clone(&outer_input_schema),
        );
        let outer_repart: Arc<dyn ExecutionPlan> = Arc::new(
            RepartitionExec::try_new(
                outer_partial,
                Partitioning::Hash(vec![col("k", &outer_input_schema).unwrap()], 4),
            )
            .unwrap(),
        );
        let outer_final = distinct_agg(
            AggregateMode::FinalPartitioned,
            "k",
            outer_repart,
            outer_input_schema,
        );
        let plan = sort_with_limit(outer_final, "k", 5);

        let optimized = optimize(plan);
        assert_eq!(
            collect_agg_limits(&optimized),
            vec![
                (AggregateMode::FinalPartitioned, Some(5)),
                (AggregateMode::Partial, Some(5)),
                (AggregateMode::FinalPartitioned, None),
                (AggregateMode::Partial, None),
            ]
        );
    }

    #[test]
    fn does_not_push_limit_past_ineligible_outer_aggregate() {
        let input: Arc<dyn ExecutionPlan> =
            Arc::new(PlaceholderRowExec::new(test_schema()));
        let inner = distinct_agg(AggregateMode::Single, "k", input, test_schema());
        let inner_schema = inner.schema();
        // Two group keys makes the outer aggregate ineligible for TopK.
        let group_by = PhysicalGroupBy::new_single(vec![
            (col("k", &inner_schema).unwrap(), "k".to_string()),
            (col("k", &inner_schema).unwrap(), "k2".to_string()),
        ]);
        let outer: Arc<dyn ExecutionPlan> = Arc::new(
            AggregateExec::try_new(
                AggregateMode::Single,
                group_by,
                vec![],
                vec![],
                inner,
                inner_schema,
            )
            .unwrap(),
        );
        let plan = sort_with_limit(outer, "k", 5);

        let optimized = optimize(plan);
        assert_eq!(
            collect_agg_limits(&optimized),
            vec![(AggregateMode::Single, None), (AggregateMode::Single, None),]
        );
    }
}
