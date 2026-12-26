// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::fmt;
use std::sync::Arc;

use crate::physical_optimizer::test_utils::{
    global_limit_exec, parquet_exec, schema, sort_exec, sort_exec_with_fetch, sort_expr,
};

use arrow::array::{cast::AsArray, record_batch, types::Int32Type};
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_common::Result;
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_execution::{SendableRecordBatchStream, TaskContext};
use datafusion_expr::physical_planning_context::{ScalarSubqueryResults, SubqueryIndex};
use datafusion_physical_expr::expressions::col;
use datafusion_physical_expr::{Distribution, PhysicalExpr};
use datafusion_physical_expr_common::sort_expr::{LexOrdering, OrderingRequirements};
use datafusion_physical_optimizer::PhysicalOptimizerRule;
use datafusion_physical_optimizer::limit_pushdown::LimitPushdown;
use datafusion_physical_optimizer::optimizer::PhysicalOptimizer;
use datafusion_physical_optimizer::output_requirements::{
    OutputRequirementExec, OutputRequirements,
};
use datafusion_physical_optimizer::topk_aggregation::TopKAggregation;
use datafusion_physical_plan::aggregates::{
    AggregateExec, AggregateMode, PhysicalGroupBy,
};
use datafusion_physical_plan::execution_plan::CardinalityEffect;
use datafusion_physical_plan::materialized_cte::{
    MaterializedCteBuffer, MaterializedCteExec,
};
use datafusion_physical_plan::scalar_subquery::{ScalarSubqueryExec, ScalarSubqueryLink};
use datafusion_physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion_physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, collect, displayable,
    get_plan_string,
};

/// `OutputRequirements::new_add_mode()` must be idempotent: re-applying it to
/// its own output must not stack additional `OutputRequirementExec` wrappers.
///
/// AQE (datafusion-ballista#1359) re-runs the optimizer chain after every
/// completed stage; without this guarantee, every replan adds another wrapper.
#[test]
fn add_mode_is_idempotent_on_bare_scan() {
    // Exercises the path where `require_top_ordering_helper` returns
    // `is_changed = false` and the rule adds a default (empty-requirement)
    // wrapper.
    assert_add_mode_idempotent(parquet_exec(schema()));
}

#[test]
fn add_mode_is_idempotent_on_sorted_plan() {
    // Exercises the path where the helper recognizes a top-level `SortExec`
    // and produces a wrapper carrying that ordering requirement
    // (`is_changed = true` branch).
    let s = schema();
    let ordering: LexOrdering = [sort_expr("a", &s)].into();
    let plan = sort_exec(ordering, parquet_exec(Arc::clone(&s)));
    assert_add_mode_idempotent(plan);
}

#[test]
fn add_mode_is_idempotent_on_scalar_subquery() {
    // Exercises the below-root case: the wrapper carrying the ordering lands
    // under the `ScalarSubqueryExec`, so the root guard in `require_top_ordering`
    // does not fire on the second pass. Without treating the existing wrapper as
    // already-handled, the second pass would stamp a redundant empty wrapper on
    // top of the subquery.
    let s = schema();
    let ordering: LexOrdering = [sort_expr("a", &s)].into();
    let sort = sort_exec(ordering, parquet_exec(Arc::clone(&s)));

    let subqueries = vec![ScalarSubqueryLink {
        plan: parquet_exec(Arc::clone(&s)),
        index: SubqueryIndex::new(0),
    }];
    let plan = Arc::new(ScalarSubqueryExec::new(
        sort,
        subqueries,
        ScalarSubqueryResults::new(1),
    )) as Arc<dyn ExecutionPlan>;

    assert_add_mode_idempotent(plan);
}

fn assert_add_mode_idempotent(plan: Arc<dyn ExecutionPlan>) {
    let config = ConfigOptions::new();
    let rule = OutputRequirements::new_add_mode();

    let once = rule
        .optimize(plan, &config)
        .expect("first add-mode optimize pass should succeed");
    let twice = rule
        .optimize(Arc::clone(&once), &config)
        .expect("second add-mode optimize pass should succeed");

    assert_eq!(
        get_plan_string(&once),
        get_plan_string(&twice),
        "second invocation of OutputRequirements::new_add_mode mutated the plan",
    );
}

/// For a `ScalarSubqueryExec` root, `require_top_ordering_helper` descends
/// through the main input (child 0) and wraps the global `SortExec` with an
/// `OutputRequirementExec` carrying its ordering, leaving the subquery child
/// untouched. Without this, the multi-child root is skipped and the query's
/// global ORDER BY requirement is lost.
#[test]
fn require_top_ordering_descends_through_scalar_subquery() {
    let s = schema();
    let ordering: LexOrdering = [sort_expr("a", &s)].into();
    let sort = sort_exec(ordering, parquet_exec(Arc::clone(&s)));

    // A subquery child makes `children.len() == 2`, exercising the multi-child path.
    let subqueries = vec![ScalarSubqueryLink {
        plan: parquet_exec(Arc::clone(&s)),
        index: SubqueryIndex::new(0),
    }];
    let plan = Arc::new(ScalarSubqueryExec::new(
        sort,
        subqueries,
        ScalarSubqueryResults::new(1),
    )) as Arc<dyn ExecutionPlan>;

    let optimized = OutputRequirements::new_add_mode()
        .optimize(plan, &ConfigOptions::new())
        .expect("add-mode optimize should succeed");

    insta::assert_snapshot!(
        displayable(optimized.as_ref()).indent(true).to_string(),
        @r"
    ScalarSubqueryExec: subqueries=1
      OutputRequirementExec: order_by=[(a@0, asc)], dist_by=SinglePartition
        SortExec: expr=[a@0 ASC], preserve_partitioning=[false]
          DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
      DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    ");
}

/// A `ScalarSubqueryExec` plan root must preserve its main input's global
/// ordering end to end.
///
/// The main input is a `SortPreservingMergeExec` over a two-partition ordered
/// source — the shape federated/custom planners hand to the optimizer: an
/// order-preserving merge with no `SortExec` above it. `OutputRequirements`
/// records the global ORDER BY under the multi-child subquery root, the rest of
/// the pipeline keeps the merge, and executing the optimized plan returns the
/// rows in global order regardless of how the source is partitioned.
#[tokio::test]
async fn scalar_subquery_root_preserves_global_ordering_end_to_end() {
    // Two partitions, each already sorted on `a`. Global order requires a sort-preserving merge;
    // a plain concatenation would interleave them as 1, 3, 5, 7, 2, 4, 6, 8.
    let p1 = record_batch!(("a", Int32, [1, 3, 5, 7])).expect("build partition 1 batch");
    let p2 = record_batch!(("a", Int32, [2, 4, 6, 8])).expect("build partition 2 batch");
    let schema = p1.schema();
    let ordering: LexOrdering = [sort_expr("a", &schema)].into();
    let source = DataSourceExec::from_data_source(
        MemorySourceConfig::try_new(&[vec![p1], vec![p2]], Arc::clone(&schema), None)
            .expect("build memory source config")
            .try_with_sort_information(vec![ordering.clone()])
            .expect("attach sort information to source"),
    );
    // The main plan establishes the query's global ordering via an `SortPreservingMergeExec` over the two sorted partitions.
    let main_input = Arc::new(SortPreservingMergeExec::new(ordering, source));

    // Dummy subquery that returns a single row
    let sq_batch = record_batch!(("v", Int32, [42])).expect("build subquery batch");
    let subquery = MemorySourceConfig::try_new_exec(
        &[vec![sq_batch.clone()]],
        sq_batch.schema(),
        None,
    )
    .expect("build subquery exec");

    let plan = Arc::new(ScalarSubqueryExec::new(
        main_input,
        vec![ScalarSubqueryLink {
            plan: subquery,
            index: SubqueryIndex::new(0),
        }],
        ScalarSubqueryResults::new(1),
    )) as Arc<dyn ExecutionPlan>;

    // Run the full default physical optimizer pipeline.
    let mut config = ConfigOptions::new();
    config.execution.target_partitions = 4;
    let mut optimized = plan;
    for rule in PhysicalOptimizer::new().rules {
        optimized = rule
            .optimize(optimized, &config)
            .unwrap_or_else(|e| panic!("optimizer rule {} failed: {e}", rule.name()));
    }

    // The executed rows come back in global order: the two sorted partitions
    // are merged into 1, 2, 3, 4, 5, 6, 7, 8.
    let batches = collect(optimized, SessionContext::new().task_ctx())
        .await
        .expect("execute optimized plan");
    let values: Vec<i32> = batches
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_primitive::<Int32Type>()
                .values()
                .iter()
                .copied()
        })
        .collect();
    assert_eq!(values, vec![1, 2, 3, 4, 5, 6, 7, 8]);
}

/// The fetch a marker carries is not a limit it applies, so a smaller limit
/// above it moves into the sort below instead of being dropped, and the plan
/// still runs with the marker in it.
#[tokio::test]
async fn limit_above_marker_is_kept() -> Result<()> {
    let batch = record_batch!(("a", Int32, [9, 8, 7, 6, 5, 4, 3, 2, 1, 0]))?;
    let schema = batch.schema();
    let ordering: LexOrdering = [sort_expr("a", &schema)].into();
    let source =
        MemorySourceConfig::try_new_exec(&[vec![batch]], Arc::clone(&schema), None)?;
    let sort = sort_exec_with_fetch(ordering.clone(), Some(8), source);
    let marker = Arc::new(OutputRequirementExec::new(
        sort,
        Some(OrderingRequirements::from(ordering)),
        Distribution::SinglePartition,
        Some(8),
    ));
    let plan = global_limit_exec(marker, 0, Some(3));

    let optimized = LimitPushdown::new().optimize(plan, &ConfigOptions::new())?;
    insta::assert_snapshot!(
        displayable(optimized.as_ref()).indent(true).to_string(),
        @r"
    OutputRequirementExec: order_by=[(a@0, asc)], dist_by=SinglePartition
      SortExec: TopK(fetch=3), expr=[a@0 ASC], preserve_partitioning=[false]
        DataSourceExec: partitions=1, partition_sizes=[1]
    "
    );
    let batches = collect(optimized, SessionContext::new().task_ctx()).await?;
    let values: Vec<i32> = batches
        .iter()
        .flat_map(|b| b.column(0).as_primitive::<Int32Type>().values().to_vec())
        .collect();
    assert_eq!(values, vec![0, 1, 2]);
    Ok(())
}

/// The output of a `MaterializedCteExec` is the output of its continuation
/// (child 1), so that is where the query's ORDER BY is recorded.
#[test]
fn require_top_ordering_descends_through_materialized_cte() {
    let s = schema();
    let ordering: LexOrdering = [sort_expr("a", &s)].into();
    let body = sort_exec([sort_expr("b", &s)].into(), parquet_exec(Arc::clone(&s)));
    let continuation = sort_exec(ordering, parquet_exec(Arc::clone(&s)));
    let plan = Arc::new(MaterializedCteExec::new(
        body,
        continuation,
        Arc::new(MaterializedCteBuffer::new(0, "c")),
    )) as Arc<dyn ExecutionPlan>;

    let optimized = OutputRequirements::new_add_mode()
        .optimize(plan, &ConfigOptions::new())
        .expect("add-mode optimize should succeed");

    insta::assert_snapshot!(
        displayable(optimized.as_ref()).indent(true).to_string(),
        @r"
    MaterializedCteExec: name=c
      SortExec: expr=[b@1 ASC], preserve_partitioning=[false]
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
      OutputRequirementExec: order_by=[(a@0, asc)], dist_by=SinglePartition
        SortExec: expr=[a@0 ASC], preserve_partitioning=[false]
          DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    ");
}

/// Re-planning runs the rules on a plan they already optimized. The merge that
/// the first run adds must survive the second, or the rows come back unsorted.
#[tokio::test]
async fn materialized_cte_keeps_order_by_when_rules_run_twice() -> Result<()> {
    let rules = [
        PhysicalOptimizer::new().rules,
        PhysicalOptimizer::new().rules,
    ]
    .concat();
    let state = SessionStateBuilder::new()
        .with_config(
            SessionConfig::new()
                .with_target_partitions(4)
                .set_str("datafusion.sql_parser.dialect", "PostgreSQL"),
        )
        .with_default_features()
        .with_physical_optimizer_rules(rules)
        .build();
    let plan = SessionContext::new_with_state(state)
        .sql(
            "WITH c AS MATERIALIZED (SELECT 2 a UNION ALL SELECT 1) \
             SELECT * FROM c ORDER BY a",
        )
        .await?
        .create_physical_plan()
        .await?;

    insta::assert_snapshot!(
        displayable(plan.as_ref()).indent(true).to_string(),
        @r"
    MaterializedCteExec: name=c
      UnionExec
        ProjectionExec: expr=[2 as a]
          PlaceholderRowExec
        ProjectionExec: expr=[1 as a]
          PlaceholderRowExec
      SortPreservingMergeExec: [a@0 ASC NULLS LAST]
        SortExec: expr=[a@0 ASC NULLS LAST], preserve_partitioning=[true]
          MaterializedCteScanExec: name=c
    ");
    Ok(())
}

/// A custom node, unknown to the optimizer rules, that outputs the rows of
/// `main` (child 1) unchanged. `side` (child 0) only does side work.
#[derive(Debug)]
struct SideInputExec {
    side: Arc<dyn ExecutionPlan>,
    main: Arc<dyn ExecutionPlan>,
}

impl DisplayAs for SideInputExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "SideInputExec")
    }
}

impl ExecutionPlan for SideInputExec {
    fn name(&self) -> &str {
        "SideInputExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.main.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.side, &self.main]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![false, true]
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        CardinalityEffect::Equal
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let main = children.swap_remove(1);
        let side = children.swap_remove(0);
        Ok(Arc::new(Self { side, main }))
    }

    fn execute(
        &self,
        _partition: usize,
        _context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        unimplemented!("only planned in these tests")
    }
}

/// The rule finds the ORDER BY below a custom node from the properties that
/// the node declares.
#[test]
fn require_top_ordering_descends_through_custom_node() -> Result<()> {
    let s = schema();
    let plan = Arc::new(SideInputExec {
        side: sort_exec([sort_expr("b", &s)].into(), parquet_exec(Arc::clone(&s))),
        main: sort_exec([sort_expr("a", &s)].into(), parquet_exec(Arc::clone(&s))),
    });

    let optimized =
        OutputRequirements::new_add_mode().optimize(plan, &ConfigOptions::new())?;

    insta::assert_snapshot!(
        displayable(optimized.as_ref()).indent(true).to_string(),
        @r"
    SideInputExec
      SortExec: expr=[b@1 ASC], preserve_partitioning=[false]
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
      OutputRequirementExec: order_by=[(a@0, asc)], dist_by=SinglePartition
        SortExec: expr=[a@0 ASC], preserve_partitioning=[false]
          DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    ");
    Ok(())
}

/// The limit of a sort above the node must not reach an aggregate in `side`,
/// which has to produce all of its groups.
#[test]
fn topk_aggregation_keeps_side_child_of_custom_node() -> Result<()> {
    let s = schema();
    let distinct_a = || -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(AggregateExec::try_new(
            AggregateMode::Single,
            PhysicalGroupBy::new_single(vec![(col("a", &s)?, "a".to_string())]),
            vec![],
            vec![],
            parquet_exec(Arc::clone(&s)),
            Arc::clone(&s),
        )?))
    };
    let main = distinct_a()?;
    let ordering: LexOrdering = [sort_expr("a", &main.schema())].into();
    let plan = sort_exec_with_fetch(
        ordering,
        Some(3),
        Arc::new(SideInputExec {
            side: distinct_a()?,
            main,
        }),
    );

    let optimized = TopKAggregation::new().optimize(plan, &ConfigOptions::new())?;

    insta::assert_snapshot!(
        displayable(optimized.as_ref()).indent(true).to_string(),
        @r"
    SortExec: TopK(fetch=3), expr=[a@0 ASC], preserve_partitioning=[false]
      SideInputExec
        AggregateExec: mode=Single, gby=[a@0 as a], aggr=[]
          DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
        AggregateExec: mode=Single, gby=[a@0 as a], aggr=[]
          DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=parquet
    ");
    Ok(())
}
