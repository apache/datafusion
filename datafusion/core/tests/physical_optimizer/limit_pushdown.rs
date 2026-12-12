// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::fmt;
use std::sync::Arc;

use crate::physical_optimizer::test_utils::{
    TestScan, coalesce_partitions_exec, global_limit_exec, hash_join_exec,
    local_limit_exec, sort_exec, sort_preserving_merge_exec, stream_exec, union_exec,
};

use arrow::array::Int32Array;
use arrow::compute::SortOptions;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::execution::TaskContext;
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::physical_plan::collect;
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_common::config::ConfigOptions;
use datafusion_common::error::Result;
use datafusion_common::stats::Precision;
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_expr::{JoinType, Operator};
use datafusion_physical_expr::expressions::{BinaryExpr, col, lit};
use datafusion_physical_expr::{EquivalenceProperties, Partitioning};
use datafusion_physical_expr_common::physical_expr::{PhysicalExpr, PhysicalExprRef};
use datafusion_physical_expr_common::sort_expr::{LexOrdering, PhysicalSortExpr};
use datafusion_physical_optimizer::PhysicalOptimizerRule;
use datafusion_physical_optimizer::limit_pushdown::LimitPushdown;
use datafusion_physical_plan::aggregates::AggregateExec;
use datafusion_physical_plan::empty::EmptyExec;
use datafusion_physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion_physical_plan::filter::FilterExec;
use datafusion_physical_plan::joins::NestedLoopJoinExec;
use datafusion_physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion_physical_plan::operator_statistics::{
    ClosureStatisticsProvider, StatisticsRegistry, StatisticsResult,
};
use datafusion_physical_plan::projection::ProjectionExec;
use datafusion_physical_plan::repartition::RepartitionExec;
use datafusion_physical_plan::statistics::StatisticsArgs;
use datafusion_physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, LimitBehavior, PlanProperties,
    SendableRecordBatchStream, get_plan_string,
};

fn create_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("c1", DataType::Int32, true),
        Field::new("c2", DataType::Int32, true),
        Field::new("c3", DataType::Int32, true),
    ]))
}

fn projection_exec(
    schema: SchemaRef,
    input: Arc<dyn ExecutionPlan>,
) -> Result<Arc<dyn ExecutionPlan>> {
    Ok(Arc::new(ProjectionExec::try_new(
        vec![
            (col("c1", schema.as_ref()).unwrap(), "c1".to_string()),
            (col("c2", schema.as_ref()).unwrap(), "c2".to_string()),
            (col("c3", schema.as_ref()).unwrap(), "c3".to_string()),
        ],
        input,
    )?))
}

fn filter_exec(
    schema: SchemaRef,
    input: Arc<dyn ExecutionPlan>,
) -> Result<Arc<dyn ExecutionPlan>> {
    Ok(Arc::new(FilterExec::try_new(
        Arc::new(BinaryExpr::new(
            col("c3", schema.as_ref()).unwrap(),
            Operator::Gt,
            lit(0),
        )),
        input,
    )?))
}

fn repartition_exec(
    streaming_table: Arc<dyn ExecutionPlan>,
) -> Result<Arc<dyn ExecutionPlan>> {
    Ok(Arc::new(RepartitionExec::try_new(
        streaming_table,
        Partitioning::RoundRobinBatch(8),
    )?))
}

fn empty_exec(schema: SchemaRef) -> Arc<dyn ExecutionPlan> {
    Arc::new(EmptyExec::new(schema))
}

fn nested_loop_join_exec(
    left: Arc<dyn ExecutionPlan>,
    right: Arc<dyn ExecutionPlan>,
    join_type: JoinType,
) -> Result<Arc<dyn ExecutionPlan>> {
    Ok(Arc::new(NestedLoopJoinExec::try_new(
        left, right, None, &join_type, None,
    )?))
}

fn format_plan(plan: &Arc<dyn ExecutionPlan>) -> String {
    get_plan_string(plan).join("\n")
}

#[test]
fn transforms_streaming_table_exec_into_fetching_version_when_skip_is_zero() -> Result<()>
{
    let schema = create_schema();
    let streaming_table = stream_exec(&schema);
    let global_limit = global_limit_exec(streaming_table, 0, Some(5));

    let initial = format_plan(&global_limit);
    insta::assert_snapshot!(
        initial,
        @r"
    GlobalLimitExec: skip=0, fetch=5
      StreamingTableExec: partition_sizes=1, projection=[c1, c2, c3], infinite_source=true
    "
    );

    let after_optimize =
        LimitPushdown::new().optimize(global_limit, &ConfigOptions::new())?;

    let optimized = format_plan(&after_optimize);
    insta::assert_snapshot!(
        optimized,
        @"StreamingTableExec: partition_sizes=1, projection=[c1, c2, c3], infinite_source=true, fetch=5"
    );

    Ok(())
}

#[test]
fn transforms_streaming_table_exec_into_fetching_version_and_keeps_the_global_limit_when_skip_is_nonzero()
-> Result<()> {
    let schema = create_schema();
    let streaming_table = stream_exec(&schema);
    let global_limit = global_limit_exec(streaming_table, 2, Some(5));

    let initial = format_plan(&global_limit);
    insta::assert_snapshot!(
        initial,
        @r"
    GlobalLimitExec: skip=2, fetch=5
      StreamingTableExec: partition_sizes=1, projection=[c1, c2, c3], infinite_source=true
    "
    );

    let after_optimize =
        LimitPushdown::new().optimize(global_limit, &ConfigOptions::new())?;

    let optimized = format_plan(&after_optimize);
    insta::assert_snapshot!(
        optimized,
        @r"
    GlobalLimitExec: skip=2, fetch=5
      StreamingTableExec: partition_sizes=1, projection=[c1, c2, c3], infinite_source=true, fetch=7
    "
    );

    Ok(())
}

fn join_on_columns(
    left_col: &str,
    right_col: &str,
) -> Vec<(PhysicalExprRef, PhysicalExprRef)> {
    vec![(
        Arc::new(datafusion_physical_expr::expressions::Column::new(
            left_col, 0,
        )) as _,
        Arc::new(datafusion_physical_expr::expressions::Column::new(
            right_col, 0,
        )) as _,
    )]
}

#[test]
fn absorbs_limit_into_hash_join_inner() -> Result<()> {
    // HashJoinExec with Inner join should absorb limit via with_fetch
    let schema = create_schema();
    let left = empty_exec(Arc::clone(&schema));
    let right = empty_exec(Arc::clone(&schema));
    let on = join_on_columns("c1", "c1");
    let hash_join = hash_join_exec(left, right, on, None, &JoinType::Inner)?;
    let global_limit = global_limit_exec(hash_join, 0, Some(5));

    let initial = format_plan(&global_limit);
    insta::assert_snapshot!(
        initial,
        @r"
    GlobalLimitExec: skip=0, fetch=5
      HashJoinExec: mode=Partitioned, join_type=Inner, on=[(c1@0, c1@0)]
        EmptyExec
        EmptyExec
    "
    );

    let after_optimize =
        LimitPushdown::new().optimize(global_limit, &ConfigOptions::new())?;
    let optimized = format_plan(&after_optimize);
    // The limit should be absorbed by the hash join (not pushed to children)
    insta::assert_snapshot!(
        optimized,
        @r"
    HashJoinExec: mode=Partitioned, join_type=Inner, on=[(c1@0, c1@0)], fetch=5
      EmptyExec
      EmptyExec
    "
    );

    Ok(())
}

#[test]
fn absorbs_limit_into_hash_join_right() -> Result<()> {
    // HashJoinExec with Right join should absorb limit via with_fetch
    let schema = create_schema();
    let left = empty_exec(Arc::clone(&schema));
    let right = empty_exec(Arc::clone(&schema));
    let on = join_on_columns("c1", "c1");
    let hash_join = hash_join_exec(left, right, on, None, &JoinType::Right)?;
    let global_limit = global_limit_exec(hash_join, 0, Some(10));

    let initial = format_plan(&global_limit);
    insta::assert_snapshot!(
        initial,
        @r"
    GlobalLimitExec: skip=0, fetch=10
      HashJoinExec: mode=Partitioned, join_type=Right, on=[(c1@0, c1@0)]
        EmptyExec
        EmptyExec
    "
    );

    let after_optimize =
        LimitPushdown::new().optimize(global_limit, &ConfigOptions::new())?;
    let optimized = format_plan(&after_optimize);
    // The limit should be absorbed by the hash join
    insta::assert_snapshot!(
        optimized,
        @r"
    HashJoinExec: mode=Partitioned, join_type=Right, on=[(c1@0, c1@0)], fetch=10
      EmptyExec
      EmptyExec
    "
    );

    Ok(())
}

#[test]
fn absorbs_limit_into_hash_join_left() -> Result<()> {
    // during probing, then unmatched rows at the end, stopping when limit is reached
    let schema = create_schema();
    let left = empty_exec(Arc::clone(&schema));
    let right = empty_exec(Arc::clone(&schema));
    let on = join_on_columns("c1", "c1");
    let hash_join = hash_join_exec(left, right, on, None, &JoinType::Left)?;
    let global_limit = global_limit_exec(hash_join, 0, Some(5));

    let initial = format_plan(&global_limit);
    insta::assert_snapshot!(
        initial,
        @r"
    GlobalLimitExec: skip=0, fetch=5
      HashJoinExec: mode=Partitioned, join_type=Left, on=[(c1@0, c1@0)]
        EmptyExec
        EmptyExec
    "
    );

    let after_optimize =
        LimitPushdown::new().optimize(global_limit, &ConfigOptions::new())?;
    let optimized = format_plan(&after_optimize);
    // Left join now absorbs the limit
    insta::assert_snapshot!(
        optimized,
        @r"
    HashJoinExec: mode=Partitioned, join_type=Left, on=[(c1@0, c1@0)], fetch=5
      EmptyExec
      EmptyExec
    "
    );

    Ok(())
}

#[test]
fn absorbs_limit_with_skip_into_hash_join() -> Result<()> {
    let schema = create_schema();
    let left = empty_exec(Arc::clone(&schema));
    let right = empty_exec(Arc::clone(&schema));
    let on = join_on_columns("c1", "c1");
    let hash_join = hash_join_exec(left, right, on, None, &JoinType::Inner)?;
    let global_limit = global_limit_exec(hash_join, 3, Some(5));

    let initial = format_plan(&global_limit);
    insta::assert_snapshot!(
        initial,
        @r"
    GlobalLimitExec: skip=3, fetch=5
      HashJoinExec: mode=Partitioned, join_type=Inner, on=[(c1@0, c1@0)]
        EmptyExec
        EmptyExec
    "
    );

    let after_optimize =
        LimitPushdown::new().optimize(global_limit, &ConfigOptions::new())?;
    let optimized = format_plan(&after_optimize);
    // With skip, GlobalLimit is kept but fetch (skip + limit = 8) is absorbed by the join
    insta::assert_snapshot!(
        optimized,
        @r"
    GlobalLimitExec: skip=3, fetch=5
      HashJoinExec: mode=Partitioned, join_type=Inner, on=[(c1@0, c1@0)], fetch=8
        EmptyExec
        EmptyExec
    "
    );

    Ok(())
}

#[test]
fn pushes_global_limit_exec_through_projection_exec() -> Result<()> {
    let schema = create_schema();
    let streaming_table = stream_exec(&schema);
    let filter = filter_exec(Arc::clone(&schema), streaming_table)?;
    let projection = projection_exec(schema, filter)?;
    let global_limit = global_limit_exec(projection, 0, Some(5));

    let initial = format_plan(&global_limit);
    insta::assert_snapshot!(
        initial,
        @r"
    GlobalLimitExec: skip=0, fetch=5
      ProjectionExec: expr=[c1@0 as c1, c2@1 as c2, c3@2 as c3]
        FilterExec: c3@2 > 0
          StreamingTableExec: partition_sizes=1, projection=[c1, c2, c3], infinite_source=true
    "
    );

    let after_optimize =
        LimitPushdown::new().optimize(global_limit, &ConfigOptions::new())?;

    let optimized = format_plan(&after_optimize);
    insta::assert_snapshot!(
        optimized,
        @r"
    ProjectionExec: expr=[c1@0 as c1, c2@1 as c2, c3@2 as c3]
      FilterExec: c3@2 > 0, fetch=5
        StreamingTableExec: partition_sizes=1, projection=[c1, c2, c3], infinite_source=true
    "
    );

    Ok(())
}

#[test]
fn pushes_global_limit_into_multiple_fetch_plans() -> Result<()> {
    let schema = create_schema();
    let streaming_table = stream_exec(&schema);
    let projection = projection_exec(Arc::clone(&schema), streaming_table)?;
    let repartition = repartition_exec(projection)?;
    let ordering: LexOrdering = [PhysicalSortExpr {
        expr: col("c1", &schema)?,
        options: SortOptions::default(),
    }]
    .into();
    let sort = sort_exec(ordering.clone(), repartition);
    let spm = sort_preserving_merge_exec(ordering, sort);
    let global_limit = global_limit_exec(spm, 0, Some(5));

    let initial = format_plan(&global_limit);
    insta::assert_snapshot!(
        initial,
        @r"
    GlobalLimitExec: skip=0, fetch=5
      SortPreservingMergeExec: [c1@0 ASC]
        SortExec: expr=[c1@0 ASC], preserve_partitioning=[false]
          RepartitionExec: partitioning=RoundRobinBatch(8), input_partitions=1
            ProjectionExec: expr=[c1@0 as c1, c2@1 as c2, c3@2 as c3]
              StreamingTableExec: partition_sizes=1, projection=[c1, c2, c3], infinite_source=true
    "
    );

    let after_optimize =
        LimitPushdown::new().optimize(global_limit, &ConfigOptions::new())?;

    let optimized = format_plan(&after_optimize);
    insta::assert_snapshot!(
        optimized,
        @r"
    GlobalLimitExec: skip=0, fetch=5
      SortPreservingMergeExec: [c1@0 ASC], fetch=5
        SortExec: TopK(fetch=5), expr=[c1@0 ASC], preserve_partitioning=[false]
          RepartitionExec: partitioning=RoundRobinBatch(8), input_partitions=1
            ProjectionExec: expr=[c1@0 as c1, c2@1 as c2, c3@2 as c3]
              StreamingTableExec: partition_sizes=1, projection=[c1, c2, c3], infinite_source=true
    "
    );

    Ok(())
}

#[test]
fn keeps_pushed_local_limit_exec_when_there_are_multiple_input_partitions() -> Result<()>
{
    let schema = create_schema();
    let streaming_table = stream_exec(&schema);
    let repartition = repartition_exec(streaming_table)?;
    let filter = filter_exec(schema, repartition)?;
    let coalesce_partitions = coalesce_partitions_exec(filter);
    let global_limit = global_limit_exec(coalesce_partitions, 0, Some(5));

    let initial = format_plan(&global_limit);
    insta::assert_snapshot!(
        initial,
        @r"
    GlobalLimitExec: skip=0, fetch=5
      CoalescePartitionsExec
        FilterExec: c3@2 > 0
          RepartitionExec: partitioning=RoundRobinBatch(8), input_partitions=1
            StreamingTableExec: partition_sizes=1, projection=[c1, c2, c3], infinite_source=true
    "
    );

    let after_optimize =
        LimitPushdown::new().optimize(global_limit, &ConfigOptions::new())?;

    let optimized = format_plan(&after_optimize);
    insta::assert_snapshot!(
        optimized,
        @r"
    GlobalLimitExec: skip=0, fetch=5
      CoalescePartitionsExec: fetch=5
        FilterExec: c3@2 > 0, fetch=5
          RepartitionExec: partitioning=RoundRobinBatch(8), input_partitions=1
            StreamingTableExec: partition_sizes=1, projection=[c1, c2, c3], infinite_source=true
    "
    );

    Ok(())
}

/// Outputs the rows of all its children's partitions in one partition, and
/// declares `behavior` as its `limit_behavior`. It takes a fetch only if it
/// reports one.
#[derive(Debug)]
struct CombineExec {
    inputs: Vec<Arc<dyn ExecutionPlan>>,
    behavior: LimitBehavior,
    partitions: usize,
    /// If true, `with_fetch()` returns `Some` (the node absorbs a limit).
    takes_fetch: bool,
    fetch: Option<usize>,
    properties: Arc<PlanProperties>,
}

impl CombineExec {
    fn new(inputs: Vec<Arc<dyn ExecutionPlan>>, behavior: LimitBehavior) -> Self {
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(inputs[0].schema()),
            Partitioning::UnknownPartitioning(1),
            inputs[0].properties().emission_type,
            inputs[0].properties().boundedness,
        ));
        Self {
            inputs,
            behavior,
            partitions: 1,
            takes_fetch: false,
            fetch: None,
            properties,
        }
    }

    /// Report `partitions` output partitions, like a node that merges the
    /// partitions of its inputs.
    fn with_partition_count(mut self, partitions: usize) -> Self {
        let input = &self.inputs[0];
        self.properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(input.schema()),
            Partitioning::UnknownPartitioning(partitions),
            input.properties().emission_type,
            input.properties().boundedness,
        ));
        self.partitions = partitions;
        self
    }

    /// Report `fetch` as its own fetch and absorb one, like a merge that stops
    /// after that many rows.
    fn with_own_fetch(mut self, fetch: Option<usize>) -> Self {
        self.fetch = fetch;
        self.takes_fetch = true;
        self
    }
}

impl DisplayAs for CombineExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "CombineExec: {:?}", self.behavior)?;
        if let Some(fetch) = self.fetch {
            write!(f, ", fetch={fetch}")?;
        }
        Ok(())
    }
}

impl ExecutionPlan for CombineExec {
    fn name(&self) -> &str {
        "CombineExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        self.inputs.iter().collect()
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let mut plan =
            Self::new(children, self.behavior).with_partition_count(self.partitions);
        plan.takes_fetch = self.takes_fetch;
        plan.fetch = self.fetch;
        Ok(Arc::new(plan))
    }

    fn limit_behavior(&self) -> LimitBehavior {
        self.behavior
    }

    fn with_fetch(&self, fetch: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        self.takes_fetch.then(|| {
            Arc::new(Self {
                inputs: self.inputs.clone(),
                behavior: self.behavior,
                partitions: self.partitions,
                takes_fetch: true,
                fetch,
                properties: Arc::clone(&self.properties),
            }) as _
        })
    }

    fn fetch(&self) -> Option<usize> {
        self.fetch
    }

    fn execute(
        &self,
        _partition: usize,
        _context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        unimplemented!("only planned in these tests")
    }
}

/// A leaf that declares `behavior` as its `limit_behavior`, like a custom scan
/// that returns `true` from the deprecated `supports_limit_pushdown`. It takes
/// a fetch only if `takes_fetch` is set.
#[derive(Debug, Clone)]
struct LeafExec {
    behavior: LimitBehavior,
    takes_fetch: bool,
    fetch: Option<usize>,
    properties: Arc<PlanProperties>,
}

impl LeafExec {
    fn new(behavior: LimitBehavior, takes_fetch: bool) -> Self {
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(create_schema()),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Self {
            behavior,
            takes_fetch,
            fetch: None,
            properties,
        }
    }
}

impl DisplayAs for LeafExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "LeafExec: {:?}", self.behavior)?;
        if let Some(fetch) = self.fetch {
            write!(f, ", fetch={fetch}")?;
        }
        Ok(())
    }
}

impl ExecutionPlan for LeafExec {
    fn name(&self) -> &str {
        "LeafExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn limit_behavior(&self) -> LimitBehavior {
        self.behavior
    }

    fn with_fetch(&self, fetch: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        self.takes_fetch.then(|| {
            Arc::new(Self {
                fetch,
                ..self.clone()
            }) as _
        })
    }

    fn fetch(&self) -> Option<usize> {
        self.fetch
    }

    fn execute(
        &self,
        _partition: usize,
        _context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        unimplemented!("only planned in these tests")
    }
}

#[test]
fn leaf_that_passes_limits_takes_the_limit_as_its_fetch() -> Result<()> {
    for behavior in [LimitBehavior::MoveToInput, LimitBehavior::CopyToChildren] {
        let leaf: Arc<dyn ExecutionPlan> = Arc::new(LeafExec::new(behavior, true));
        let global_limit = global_limit_exec(leaf, 0, Some(5));

        let after_optimize =
            LimitPushdown::new().optimize(global_limit, &ConfigOptions::new())?;

        // A leaf has no input to pass the limit to.
        assert_eq!(
            format_plan(&after_optimize),
            format!("LeafExec: {behavior:?}, fetch=5")
        );
    }
    Ok(())
}

#[test]
fn leaf_that_passes_limits_keeps_offset_above() -> Result<()> {
    let leaf: Arc<dyn ExecutionPlan> =
        Arc::new(LeafExec::new(LimitBehavior::MoveToInput, true));
    let global_limit = global_limit_exec(leaf, 2, Some(3));

    let after_optimize =
        LimitPushdown::new().optimize(global_limit, &ConfigOptions::new())?;

    let optimized = format_plan(&after_optimize);
    insta::assert_snapshot!(optimized, @r"
    GlobalLimitExec: skip=2, fetch=3
      LeafExec: MoveToInput, fetch=5
    ");
    Ok(())
}

#[test]
fn limit_stays_above_leaf_that_passes_limits_but_takes_no_fetch() -> Result<()> {
    let leaf: Arc<dyn ExecutionPlan> =
        Arc::new(LeafExec::new(LimitBehavior::MoveToInput, false));
    let global_limit = global_limit_exec(leaf, 0, Some(5));

    let after_optimize =
        LimitPushdown::new().optimize(global_limit, &ConfigOptions::new())?;

    let optimized = format_plan(&after_optimize);
    insta::assert_snapshot!(
        optimized,
        @r"
    GlobalLimitExec: skip=0, fetch=5
      LeafExec: MoveToInput
    "
    );
    Ok(())
}

#[test]
fn merge_without_fetch_gets_offset_rows_below() -> Result<()> {
    let schema = create_schema();
    let streaming_table = stream_exec(&schema);
    let repartition = repartition_exec(streaming_table)?;
    let filter = filter_exec(schema, repartition)?;
    let merge: Arc<dyn ExecutionPlan> =
        Arc::new(CombineExec::new(vec![filter], LimitBehavior::Merge));
    let global_limit = global_limit_exec(merge, 5, Some(3));

    let after_optimize =
        LimitPushdown::new().optimize(global_limit, &ConfigOptions::new())?;

    // The merge can't take the limit, so it stays above it. Each partition
    // below must still give the 5 skipped rows plus the 3 kept ones.
    let optimized = format_plan(&after_optimize);
    insta::assert_snapshot!(
        optimized,
        @r"
    GlobalLimitExec: skip=5, fetch=3
      CombineExec: Merge
        FilterExec: c3@2 > 0, fetch=8
          RepartitionExec: partitioning=RoundRobinBatch(8), input_partitions=1
            StreamingTableExec: partition_sizes=1, projection=[c1, c2, c3], infinite_source=true
    "
    );

    Ok(())
}

#[test]
fn copy_node_with_several_children_and_one_output_partition_keeps_limit_above()
-> Result<()> {
    let schema = create_schema();
    let left = filter_exec(Arc::clone(&schema), stream_exec(&schema))?;
    let right = filter_exec(Arc::clone(&schema), stream_exec(&schema))?;
    let combine: Arc<dyn ExecutionPlan> = Arc::new(CombineExec::new(
        vec![left, right],
        LimitBehavior::CopyToChildren,
    ));
    let global_limit = global_limit_exec(combine, 0, Some(5));

    let after_optimize =
        LimitPushdown::new().optimize(global_limit, &ConfigOptions::new())?;

    // Moved below, the limit would keep 5 rows of each child: 10 in total.
    let optimized = format_plan(&after_optimize);
    insta::assert_snapshot!(
        optimized,
        @r"
    GlobalLimitExec: skip=0, fetch=5
      CombineExec: CopyToChildren
        FilterExec: c3@2 > 0, fetch=5
          StreamingTableExec: partition_sizes=1, projection=[c1, c2, c3], infinite_source=true
        FilterExec: c3@2 > 0, fetch=5
          StreamingTableExec: partition_sizes=1, projection=[c1, c2, c3], infinite_source=true
    "
    );

    Ok(())
}

#[test]
fn move_node_that_merges_partitions_keeps_limit_above() -> Result<()> {
    let schema = create_schema();
    let streaming_table = stream_exec(&schema);
    let repartition = repartition_exec(streaming_table)?;
    let filter = filter_exec(schema, repartition)?;
    let combine: Arc<dyn ExecutionPlan> =
        Arc::new(CombineExec::new(vec![filter], LimitBehavior::MoveToInput));
    let global_limit = global_limit_exec(combine, 0, Some(5));

    let after_optimize =
        LimitPushdown::new().optimize(global_limit, &ConfigOptions::new())?;

    // Moved below, the limit would keep 5 rows of each of the 8 partitions.
    let optimized = format_plan(&after_optimize);
    insta::assert_snapshot!(
        optimized,
        @r"
    GlobalLimitExec: skip=0, fetch=5
      CombineExec: MoveToInput
        FilterExec: c3@2 > 0, fetch=5
          RepartitionExec: partitioning=RoundRobinBatch(8), input_partitions=1
            StreamingTableExec: partition_sizes=1, projection=[c1, c2, c3], infinite_source=true
    "
    );

    Ok(())
}

#[test]
fn merges_local_limit_with_local_limit() -> Result<()> {
    let schema = create_schema();
    let empty_exec = empty_exec(schema);
    let child_local_limit = local_limit_exec(empty_exec, 10);
    let parent_local_limit = local_limit_exec(child_local_limit, 20);

    let initial = format_plan(&parent_local_limit);
    insta::assert_snapshot!(
        initial,
        @r"
    LocalLimitExec: fetch=20
      LocalLimitExec: fetch=10
        EmptyExec
    "
    );

    let after_optimize =
        LimitPushdown::new().optimize(parent_local_limit, &ConfigOptions::new())?;

    let optimized = format_plan(&after_optimize);
    insta::assert_snapshot!(
        optimized,
        @"EmptyExec"
    );

    Ok(())
}

#[test]
fn merges_global_limit_with_global_limit() -> Result<()> {
    let schema = create_schema();
    let empty_exec = empty_exec(schema);
    let child_global_limit = global_limit_exec(empty_exec, 10, Some(30));
    let parent_global_limit = global_limit_exec(child_global_limit, 10, Some(20));

    let initial = format_plan(&parent_global_limit);
    insta::assert_snapshot!(
        initial,
        @r"
    GlobalLimitExec: skip=10, fetch=20
      GlobalLimitExec: skip=10, fetch=30
        EmptyExec
    "
    );

    let after_optimize =
        LimitPushdown::new().optimize(parent_global_limit, &ConfigOptions::new())?;

    let optimized = format_plan(&after_optimize);
    insta::assert_snapshot!(
        optimized,
        @r"
    GlobalLimitExec: skip=20, fetch=20
      EmptyExec
    "
    );

    Ok(())
}

#[test]
fn merges_global_limit_with_local_limit() -> Result<()> {
    let schema = create_schema();
    let empty_exec = empty_exec(schema);
    let local_limit = local_limit_exec(empty_exec, 40);
    let global_limit = global_limit_exec(local_limit, 20, Some(30));

    let initial = format_plan(&global_limit);
    insta::assert_snapshot!(
        initial,
        @r"
    GlobalLimitExec: skip=20, fetch=30
      LocalLimitExec: fetch=40
        EmptyExec
    "
    );

    let after_optimize =
        LimitPushdown::new().optimize(global_limit, &ConfigOptions::new())?;

    let optimized = format_plan(&after_optimize);
    insta::assert_snapshot!(
        optimized,
        @r"
    GlobalLimitExec: skip=20, fetch=20
      EmptyExec
    "
    );

    Ok(())
}

#[test]
fn merges_local_limit_with_global_limit() -> Result<()> {
    let schema = create_schema();
    let empty_exec = empty_exec(schema);
    let global_limit = global_limit_exec(empty_exec, 20, Some(30));
    let local_limit = local_limit_exec(global_limit, 20);

    let initial = format_plan(&local_limit);
    insta::assert_snapshot!(
        initial,
        @r"
    LocalLimitExec: fetch=20
      GlobalLimitExec: skip=20, fetch=30
        EmptyExec
    "
    );

    let after_optimize =
        LimitPushdown::new().optimize(local_limit, &ConfigOptions::new())?;

    let optimized = format_plan(&after_optimize);
    insta::assert_snapshot!(
        optimized,
        @r"
    GlobalLimitExec: skip=20, fetch=20
      EmptyExec
    "
    );

    Ok(())
}

#[test]
fn preserves_nested_global_limit() -> Result<()> {
    // If there are multiple limits in an execution plan, they all need to be
    // preserved in the optimized plan.
    //
    // Plan structure:
    // GlobalLimitExec: skip=1, fetch=1
    //   NestedLoopJoinExec (Left)
    //     EmptyExec (left side)
    //     GlobalLimitExec: skip=2, fetch=1
    //       NestedLoopJoinExec (Right)
    //         EmptyExec (left side)
    //         EmptyExec (right side)
    let schema = create_schema();

    // Build inner join: NestedLoopJoin(Empty, Empty)
    let inner_left = empty_exec(Arc::clone(&schema));
    let inner_right = empty_exec(Arc::clone(&schema));
    let inner_join = nested_loop_join_exec(inner_left, inner_right, JoinType::Right)?;

    // Add inner limit: GlobalLimitExec: skip=2, fetch=1
    let inner_limit = global_limit_exec(inner_join, 2, Some(1));

    // Build outer join: NestedLoopJoin(Empty, GlobalLimit)
    let outer_left = empty_exec(Arc::clone(&schema));
    let outer_join = nested_loop_join_exec(outer_left, inner_limit, JoinType::Left)?;

    // Add outer limit: GlobalLimitExec: skip=1, fetch=1
    let outer_limit = global_limit_exec(outer_join, 1, Some(1));

    let initial = format_plan(&outer_limit);
    insta::assert_snapshot!(
        initial,
        @r"
    GlobalLimitExec: skip=1, fetch=1
      NestedLoopJoinExec: join_type=Left
        EmptyExec
        GlobalLimitExec: skip=2, fetch=1
          NestedLoopJoinExec: join_type=Right
            EmptyExec
            EmptyExec
    "
    );

    let after_optimize =
        LimitPushdown::new().optimize(outer_limit, &ConfigOptions::new())?;
    let optimized = format_plan(&after_optimize);
    insta::assert_snapshot!(
        optimized,
        @r"
    GlobalLimitExec: skip=1, fetch=1
      NestedLoopJoinExec: join_type=Left
        EmptyExec
        GlobalLimitExec: skip=2, fetch=1
          NestedLoopJoinExec: join_type=Right
            EmptyExec
            EmptyExec
    "
    );

    Ok(())
}

#[test]
fn preserves_skip_before_sort() -> Result<()> {
    // If there's a limit with skip before a node that (1) supports fetch but
    // (2) does not support limit pushdown, that limit should not be removed.
    //
    // Plan structure:
    // GlobalLimitExec: skip=1, fetch=None
    //   SortExec: TopK(fetch=4)
    //     EmptyExec
    let schema = create_schema();

    let empty = empty_exec(Arc::clone(&schema));

    let ordering = [PhysicalSortExpr {
        expr: col("c1", &schema)?,
        options: SortOptions::default(),
    }];
    let sort = sort_exec(ordering.into(), empty)
        .with_fetch(Some(4))
        .unwrap();

    let outer_limit = global_limit_exec(sort, 1, None);

    let initial = format_plan(&outer_limit);
    insta::assert_snapshot!(
        initial,
        @r"
    GlobalLimitExec: skip=1, fetch=None
      SortExec: TopK(fetch=4), expr=[c1@0 ASC], preserve_partitioning=[false]
        EmptyExec
    "
    );

    let after_optimize =
        LimitPushdown::new().optimize(outer_limit, &ConfigOptions::new())?;
    let optimized = format_plan(&after_optimize);
    insta::assert_snapshot!(
        optimized,
        @r"
    GlobalLimitExec: skip=1, fetch=3
      SortExec: TopK(fetch=4), expr=[c1@0 ASC], preserve_partitioning=[false]
        EmptyExec
    "
    );

    Ok(())
}

#[test]
fn no_limit_preserves_plan_identity() -> Result<()> {
    // When there is no limit in the plan, the optimizer should return the
    // exact same Arc (pointer-equal) for every node, avoiding unnecessary
    // plan reconstruction and property recomputation.
    let schema = create_schema();

    let left = empty_exec(Arc::clone(&schema));
    let right = empty_exec(Arc::clone(&schema));
    let on = join_on_columns("c1", "c1");
    let join = hash_join_exec(left, right, on, None, &JoinType::Inner)?;
    let plan = filter_exec(Arc::clone(&schema), join)?;

    let optimized =
        LimitPushdown::new().optimize(Arc::clone(&plan), &ConfigOptions::new())?;

    assert!(
        Arc::ptr_eq(&plan, &optimized),
        "Expected optimizer to return the same Arc when no limit is present"
    );

    let optimized = format_plan(&optimized);
    insta::assert_snapshot!(
        optimized,
        @r"
    FilterExec: c3@2 > 0
      HashJoinExec: mode=Partitioned, join_type=Inner, on=[(c1@0, c1@0)]
        EmptyExec
        EmptyExec
    "
    );

    Ok(())
}

#[test]
fn outer_offset_does_not_leak_through_sort_into_inner_limit() -> Result<()> {
    // Regression test for https://github.com/apache/datafusion/issues/22489
    //
    // When an outer OFFSET is separated from an inner LIMIT by a SortExec
    // with different sort keys, the outer skip must not reduce the inner
    // fetch. Before the fix, combine_limit merged them, producing
    // GlobalLimitExec(skip=1, fetch=7) instead of preserving the inner
    // LIMIT 8.
    //
    // Plan structure:
    // GlobalLimitExec: skip=1, fetch=None        (outer OFFSET 1)
    //   SortExec: [c1 DESC]                      (outer sort — different key)
    //     GlobalLimitExec: skip=0, fetch=8        (inner LIMIT 8)
    //       SortExec: [c2 ASC]                    (inner sort — different key)
    //         EmptyExec
    let schema = create_schema();
    let empty = empty_exec(Arc::clone(&schema));

    let inner_ordering: LexOrdering = [PhysicalSortExpr {
        expr: col("c2", &schema)?,
        options: SortOptions::default(),
    }]
    .into();
    let inner_sort = sort_exec(inner_ordering, empty);
    let inner_limit = global_limit_exec(inner_sort, 0, Some(8));

    let outer_ordering: LexOrdering = [PhysicalSortExpr {
        expr: col("c1", &schema)?,
        options: SortOptions {
            descending: true,
            nulls_first: false,
        },
    }]
    .into();
    let outer_sort = sort_exec(outer_ordering, inner_limit);
    let outer_limit = global_limit_exec(outer_sort, 1, None);

    let initial = format_plan(&outer_limit);
    insta::assert_snapshot!(
        initial,
        @r"
    GlobalLimitExec: skip=1, fetch=None
      SortExec: expr=[c1@0 DESC NULLS LAST], preserve_partitioning=[false]
        GlobalLimitExec: skip=0, fetch=8
          SortExec: expr=[c2@1 ASC], preserve_partitioning=[false]
            EmptyExec
    "
    );

    let after_optimize =
        LimitPushdown::new().optimize(outer_limit, &ConfigOptions::new())?;
    let optimized = format_plan(&after_optimize);
    insta::assert_snapshot!(
        optimized,
        @r"
    GlobalLimitExec: skip=1, fetch=None
      SortExec: expr=[c1@0 DESC NULLS LAST], preserve_partitioning=[false]
        SortExec: TopK(fetch=8), expr=[c2@1 ASC], preserve_partitioning=[false]
          EmptyExec
    "
    );

    Ok(())
}

#[test]
fn outer_offset_with_same_sort_key_still_pushes_limit() -> Result<()> {
    // Companion to outer_offset_does_not_leak_through_sort_into_inner_limit:
    // when both sorts use the *same* key, the inner LIMIT should still be
    // pushed into the SortExec as TopK.
    //
    // Plan structure:
    // GlobalLimitExec: skip=1, fetch=None        (outer OFFSET 1)
    //   SortExec: [c1 ASC]                       (outer sort — same key)
    //     GlobalLimitExec: skip=0, fetch=8        (inner LIMIT 8)
    //       SortExec: [c1 ASC]                    (inner sort — same key)
    //         EmptyExec
    let schema = create_schema();
    let empty = empty_exec(Arc::clone(&schema));

    let ordering: LexOrdering = [PhysicalSortExpr {
        expr: col("c1", &schema)?,
        options: SortOptions::default(),
    }]
    .into();

    let inner_sort = sort_exec(ordering.clone(), empty);
    let inner_limit = global_limit_exec(inner_sort, 0, Some(8));
    let outer_sort = sort_exec(ordering, inner_limit);
    let outer_limit = global_limit_exec(outer_sort, 1, None);

    let initial = format_plan(&outer_limit);
    insta::assert_snapshot!(
        initial,
        @r"
    GlobalLimitExec: skip=1, fetch=None
      SortExec: expr=[c1@0 ASC], preserve_partitioning=[false]
        GlobalLimitExec: skip=0, fetch=8
          SortExec: expr=[c1@0 ASC], preserve_partitioning=[false]
            EmptyExec
    "
    );

    let after_optimize =
        LimitPushdown::new().optimize(outer_limit, &ConfigOptions::new())?;
    let optimized = format_plan(&after_optimize);
    insta::assert_snapshot!(
        optimized,
        @r"
    GlobalLimitExec: skip=1, fetch=None
      SortExec: expr=[c1@0 ASC], preserve_partitioning=[false]
        SortExec: TopK(fetch=8), expr=[c1@0 ASC], preserve_partitioning=[false]
          EmptyExec
    "
    );

    Ok(())
}

/// `LimitPushdown` trusts an `Exact(0)` row count from a registered
/// provider: it removes a limit over that input
#[tokio::test]
async fn limit_pushdown_consults_statistics_providers() -> Result<()> {
    let provider = ClosureStatisticsProvider::with_matches(
        |plan| plan.is::<AggregateExec>(),
        |plan, child_stats| {
            let child_stats = child_stats
                .iter()
                .map(|c| Arc::clone(c.base_arc()))
                .collect::<Vec<_>>();
            let mut stats = Arc::unwrap_or_clone(
                plan.statistics_from_inputs(&child_stats, &StatisticsArgs::new())?,
            );
            stats.num_rows = Precision::Exact(0);
            Ok(StatisticsResult::Computed(stats.into()))
        },
    );
    let state = SessionStateBuilder::new()
        .with_default_features()
        .with_config(SessionConfig::new().with_target_partitions(1))
        .with_statistics_registry(StatisticsRegistry::with_providers(vec![Arc::new(
            provider,
        )]))
        .build();
    let ctx = SessionContext::new_with_state(state);
    ctx.sql("CREATE TABLE t AS VALUES (1), (2), (3)")
        .await?
        .collect()
        .await?;

    let batches = ctx
        .sql("SELECT column1, count(*) FROM t GROUP BY column1 LIMIT 1")
        .await?
        .collect()
        .await?;
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 3);
    Ok(())
}

/// A `TestScan` that takes a fetch, with two output partitions.
fn two_partition_fetch_scan(schema: SchemaRef) -> Arc<dyn ExecutionPlan> {
    let scan = TestScan::new(schema, vec![]);
    Arc::new(scan.with_supports_fetch(true).with_partition_count(2))
}

#[test]
fn keeps_global_offset_limit_above_fetch_capable_multi_partition_scan() -> Result<()> {
    let scan = two_partition_fetch_scan(create_schema());
    let global_limit = global_limit_exec(scan, 2, Some(5));

    let optimized = LimitPushdown::new().optimize(global_limit, &ConfigOptions::new())?;

    insta::assert_snapshot!(
        format_plan(&optimized),
        @r"
    GlobalLimitExec: skip=2, fetch=5
      CoalescePartitionsExec: fetch=7
        TestScan: fetch=7
    "
    );

    Ok(())
}

#[test]
fn preserves_existing_per_partition_fetch_under_global_limit() -> Result<()> {
    // The scan's fetch of 3 counts per partition and is tighter than what the
    // global limit needs, so it stays.
    let scan = two_partition_fetch_scan(create_schema());
    let scan = scan.with_fetch(Some(3)).unwrap();
    let global_limit = global_limit_exec(scan, 0, Some(5));

    let optimized = LimitPushdown::new().optimize(global_limit, &ConfigOptions::new())?;

    insta::assert_snapshot!(
        format_plan(&optimized),
        @r"
    GlobalLimitExec: skip=0, fetch=5
      CoalescePartitionsExec: fetch=5
        TestScan: fetch=3
    "
    );

    Ok(())
}

#[test]
fn materializes_global_boundary_before_pushing_into_union_children() -> Result<()> {
    // Each child of the union would keep its own 5 rows.
    let schema = create_schema();
    let left =
        Arc::new(TestScan::new(Arc::clone(&schema), vec![]).with_supports_fetch(true));
    let right = Arc::new(TestScan::new(schema, vec![]).with_supports_fetch(true));
    let union = union_exec(vec![left, right]);
    let global_limit = global_limit_exec(union, 0, Some(5));

    let optimized = LimitPushdown::new().optimize(global_limit, &ConfigOptions::new())?;

    insta::assert_snapshot!(
        format_plan(&optimized),
        @r"
    GlobalLimitExec: skip=0, fetch=5
      CoalescePartitionsExec: fetch=5
        UnionExec
          TestScan: fetch=5
          TestScan: fetch=5
    "
    );

    Ok(())
}

#[test]
fn materializes_ordered_global_limit_with_sort_preserving_merge() -> Result<()> {
    // The merged stream keeps the scan's ordering.
    let schema = create_schema();
    let ordering: LexOrdering = [PhysicalSortExpr {
        expr: col("c1", &schema)?,
        options: SortOptions::default(),
    }]
    .into();
    let scan = Arc::new(
        TestScan::with_ordering(Arc::clone(&schema), ordering.clone())
            .with_supports_fetch(true)
            .with_partition_count(2),
    );
    let global_limit = global_limit_exec(scan, 2, Some(5));

    let optimized = LimitPushdown::new().optimize(global_limit, &ConfigOptions::new())?;

    insta::assert_snapshot!(
        format_plan(&optimized),
        @r"
    GlobalLimitExec: skip=2, fetch=5
      SortPreservingMergeExec: [c1@0 ASC], fetch=7
        TestScan: output_ordering=[c1@0 ASC], fetch=7
    "
    );

    Ok(())
}

#[test]
fn materializes_global_boundary_for_offset_only_multi_partition_scan() -> Result<()> {
    let schema = create_schema();
    let scan = Arc::new(TestScan::new(schema, vec![]).with_partition_count(2));
    let global_limit = global_limit_exec(scan, 2, None);

    let optimized = LimitPushdown::new().optimize(global_limit, &ConfigOptions::new())?;

    insta::assert_snapshot!(
        format_plan(&optimized),
        @r"
    GlobalLimitExec: skip=2, fetch=None
      CoalescePartitionsExec
        TestScan
    "
    );

    Ok(())
}

#[test]
fn keeps_global_limit_above_local_limit_on_multi_partition_union() -> Result<()> {
    // The local limit caps each union partition, so the global limit still
    // needs the merged output.
    let schema = create_schema();
    let left =
        Arc::new(TestScan::new(Arc::clone(&schema), vec![]).with_supports_fetch(true));
    let right = Arc::new(TestScan::new(schema, vec![]).with_supports_fetch(true));
    let union = union_exec(vec![left, right]);
    let local_limit = local_limit_exec(union, 3);
    let global_limit = global_limit_exec(local_limit, 0, Some(5));

    let optimized = LimitPushdown::new().optimize(global_limit, &ConfigOptions::new())?;

    insta::assert_snapshot!(
        format_plan(&optimized),
        @r"
    GlobalLimitExec: skip=0, fetch=5
      CoalescePartitionsExec: fetch=5
        UnionExec
          TestScan: fetch=3
          TestScan: fetch=3
    "
    );

    Ok(())
}

#[test]
fn keeps_global_offset_limit_above_local_limit_on_multi_partition_union() -> Result<()> {
    let schema = create_schema();
    let left =
        Arc::new(TestScan::new(Arc::clone(&schema), vec![]).with_supports_fetch(true));
    let right = Arc::new(TestScan::new(schema, vec![]).with_supports_fetch(true));
    let union = union_exec(vec![left, right]);
    let local_limit = local_limit_exec(union, 3);
    let global_limit = global_limit_exec(local_limit, 2, Some(5));

    let optimized = LimitPushdown::new().optimize(global_limit, &ConfigOptions::new())?;

    insta::assert_snapshot!(
        format_plan(&optimized),
        @r"
    GlobalLimitExec: skip=2, fetch=5
      CoalescePartitionsExec: fetch=7
        UnionExec
          TestScan: fetch=3
          TestScan: fetch=3
    "
    );

    Ok(())
}

/// A unary node that reports a `fetch` it cannot change, like an operator that
/// already stops early. It can optionally pass limits to its child.
#[derive(Debug)]
struct FetchOnlyExec {
    input: Arc<dyn ExecutionPlan>,
    fetch: Option<usize>,
    supports_limit_pushdown: bool,
    properties: Arc<PlanProperties>,
}

impl FetchOnlyExec {
    fn new(input: Arc<dyn ExecutionPlan>, fetch: Option<usize>) -> Self {
        let properties = PlanProperties::new(
            EquivalenceProperties::new(input.schema()),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        );
        Self {
            input,
            fetch,
            supports_limit_pushdown: false,
            properties: Arc::new(properties),
        }
    }

    fn with_supports_limit_pushdown(mut self, supports: bool) -> Self {
        self.supports_limit_pushdown = supports;
        self
    }
}

impl DisplayAs for FetchOnlyExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "FetchOnlyExec")?;
        if let Some(fetch) = self.fetch {
            write!(f, ": fetch={fetch}")?;
        }
        Ok(())
    }
}

impl ExecutionPlan for FetchOnlyExec {
    fn name(&self) -> &str {
        "FetchOnlyExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        assert_eq!(children.len(), 1);
        Ok(Arc::new(
            Self::new(children[0].clone(), self.fetch)
                .with_supports_limit_pushdown(self.supports_limit_pushdown),
        ))
    }

    fn limit_behavior(&self) -> LimitBehavior {
        if self.supports_limit_pushdown {
            LimitBehavior::MoveToInput
        } else {
            LimitBehavior::Stops
        }
    }

    fn execute(
        &self,
        _partition: usize,
        _context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        unimplemented!("only planned in these tests")
    }

    fn fetch(&self) -> Option<usize> {
        self.fetch
    }
}

#[test]
fn keeps_global_limit_when_existing_fetch_is_looser_than_owed() -> Result<()> {
    // A fetch of 10 is weaker than `LIMIT 5` and cannot be lowered, so the
    // global limit stays.
    for (skip, fetch) in [(0, Some(5)), (2, Some(5))] {
        let schema = create_schema();
        let scan = Arc::new(TestScan::new(schema, vec![]));
        let fetch_only = Arc::new(FetchOnlyExec::new(scan, Some(10)));
        let global_limit = global_limit_exec(fetch_only, skip, fetch);

        let optimized =
            LimitPushdown::new().optimize(global_limit, &ConfigOptions::new())?;

        assert_eq!(
            format_plan(&optimized),
            format!(
                concat!(
                    "GlobalLimitExec: skip={}, fetch={}\n",
                    "  FetchOnlyExec: fetch=10\n",
                    "    TestScan"
                ),
                skip,
                fetch.unwrap(),
            )
        );
    }

    Ok(())
}

#[test]
fn pushes_owed_limit_below_fetch_only_unary_when_limit_pushdown_supported() -> Result<()>
{
    // The node cannot lower its fetch from 10 to 5 and the scan takes no
    // fetch, so the limit goes between them.
    let schema = create_schema();
    let scan = Arc::new(TestScan::new(schema, vec![]));
    let fetch_only =
        Arc::new(FetchOnlyExec::new(scan, Some(10)).with_supports_limit_pushdown(true));
    let global_limit = global_limit_exec(fetch_only, 0, Some(5));

    let optimized = LimitPushdown::new().optimize(global_limit, &ConfigOptions::new())?;

    insta::assert_snapshot!(
        format_plan(&optimized),
        @r"
    FetchOnlyExec: fetch=10
      GlobalLimitExec: skip=0, fetch=5
        TestScan
    "
    );

    Ok(())
}

#[test]
fn does_not_add_redundant_wrapper_when_existing_fetch_is_tighter_than_owed() -> Result<()>
{
    // A fetch of 3 is stricter than `LIMIT 5`.
    let schema = create_schema();
    let scan = Arc::new(TestScan::new(schema, vec![]));
    let fetch_only = Arc::new(FetchOnlyExec::new(scan, Some(3)));
    let global_limit = global_limit_exec(fetch_only, 0, Some(5));

    let optimized = LimitPushdown::new().optimize(global_limit, &ConfigOptions::new())?;

    insta::assert_snapshot!(
        format_plan(&optimized),
        @r"
    FetchOnlyExec: fetch=3
      TestScan
    "
    );

    Ok(())
}

#[test]
fn tightens_existing_sort_fetch_to_owed_limit() -> Result<()> {
    // `SortExec` can lower its fetch from 10 to 5, so no separate limit node
    // is needed.
    let schema = create_schema();
    let scan = Arc::new(TestScan::new(Arc::clone(&schema), vec![]));
    let ordering: LexOrdering = [PhysicalSortExpr {
        expr: col("c1", &schema)?,
        options: SortOptions::default(),
    }]
    .into();
    let sort = sort_exec(ordering, scan).with_fetch(Some(10)).unwrap();
    let global_limit = global_limit_exec(sort, 0, Some(5));

    let optimized = LimitPushdown::new().optimize(global_limit, &ConfigOptions::new())?;

    insta::assert_snapshot!(
        format_plan(&optimized),
        @r"
    SortExec: TopK(fetch=5), expr=[c1@0 ASC], preserve_partitioning=[false]
      TestScan
    "
    );

    Ok(())
}

#[test]
fn outer_local_limit_does_not_erase_inner_global_boundary() -> Result<()> {
    // The inner GlobalLimit outputs one partition, so the outer LocalLimit(5)
    // must still cap the final result at five rows, not five per scan
    // partition.
    let scan = two_partition_fetch_scan(create_schema());
    let global_limit = global_limit_exec(scan, 0, Some(10));
    let local_limit = local_limit_exec(global_limit, 5);

    let optimized = LimitPushdown::new().optimize(local_limit, &ConfigOptions::new())?;

    insta::assert_snapshot!(
        format_plan(&optimized),
        @r"
    GlobalLimitExec: skip=0, fetch=5
      CoalescePartitionsExec: fetch=5
        TestScan: fetch=5
    "
    );

    Ok(())
}

/// Two partitions of ten rows each.
fn two_partition_memory_exec(schema: &SchemaRef) -> Result<Arc<dyn ExecutionPlan>> {
    let batch = RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(Int32Array::from(vec![1; 10])),
            Arc::new(Int32Array::from(vec![2; 10])),
            Arc::new(Int32Array::from(vec![3; 10])),
        ],
    )?;
    Ok(MemorySourceConfig::try_new_exec(
        &[vec![batch.clone()], vec![batch]],
        Arc::clone(schema),
        None,
    )?)
}

#[tokio::test]
async fn collects_the_limit_rows_from_all_partitions() -> Result<()> {
    let schema = create_schema();
    let scan = || two_partition_memory_exec(&schema);
    let plans = vec![
        global_limit_exec(scan()?, 0, Some(5)),
        local_limit_exec(global_limit_exec(scan()?, 0, Some(10)), 5),
    ];

    for plan in plans {
        let optimized = LimitPushdown::new().optimize(plan, &ConfigOptions::new())?;
        let batches = collect(optimized, Arc::new(TaskContext::default())).await?;
        let rows = batches.iter().map(|b| b.num_rows()).sum::<usize>();
        assert_eq!(rows, 5);
    }

    Ok(())
}

#[test]
fn rule_is_idempotent_and_keeps_the_bounded_boundary() -> Result<()> {
    // The merge keeps the unboundedness of the streams, so a second run must
    // not drop the `GlobalLimitExec` that bounds the plan.
    let schema = create_schema();
    let union = union_exec(vec![stream_exec(&schema), stream_exec(&schema)]);
    let plan = global_limit_exec(union, 0, Some(5));

    let once = LimitPushdown::new().optimize(plan, &ConfigOptions::new())?;
    assert!(once.is::<GlobalLimitExec>(), "{}", format_plan(&once));
    assert_eq!(once.properties().boundedness, Boundedness::Bounded);

    let twice =
        LimitPushdown::new().optimize(Arc::clone(&once), &ConfigOptions::new())?;
    assert_eq!(format_plan(&once), format_plan(&twice));
    assert_eq!(twice.properties().boundedness, Boundedness::Bounded);
    Ok(())
}

#[test]
fn keeps_the_wrapper_above_a_merge_that_already_has_its_fetch() -> Result<()> {
    // The merge had the limit's fetch before the rule ran; that fetch is not a
    // boundary, so the global limit still has to be there.
    let schema = create_schema();
    let union = union_exec(vec![stream_exec(&schema), stream_exec(&schema)]);
    let merge = coalesce_partitions_exec(union).with_fetch(Some(5)).unwrap();
    let plan = global_limit_exec(merge, 0, Some(5));

    let optimized = LimitPushdown::new().optimize(plan, &ConfigOptions::new())?;

    assert!(
        optimized.is::<GlobalLimitExec>(),
        "{}",
        format_plan(&optimized)
    );
    assert_eq!(optimized.children()[0].fetch(), Some(5));
    assert_eq!(optimized.properties().boundedness, Boundedness::Bounded);
    Ok(())
}

#[test]
fn does_not_widen_the_fetch_a_merge_already_has() -> Result<()> {
    // The merge stops after three rows, which is tighter than the limit above
    // it: raising its fetch would return more rows than the plan did before.
    let schema = create_schema();
    let scan = two_partition_fetch_scan(schema);
    let merge = coalesce_partitions_exec(scan).with_fetch(Some(3)).unwrap();
    let plan = global_limit_exec(merge, 0, Some(10));

    let optimized = LimitPushdown::new().optimize(plan, &ConfigOptions::new())?;

    insta::assert_snapshot!(
        format_plan(&optimized),
        @r"
    GlobalLimitExec: skip=0, fetch=10
      CoalescePartitionsExec: fetch=3
        TestScan: fetch=3
    "
    );
    Ok(())
}

#[test]
fn passes_a_merge_fetch_to_its_input() -> Result<()> {
    // Nothing asks for a bound here, but the merge still stops after three
    // rows, so its input can too.
    let schema = create_schema();
    let scan = two_partition_fetch_scan(schema);
    let merge = coalesce_partitions_exec(scan).with_fetch(Some(3)).unwrap();

    let optimized = LimitPushdown::new().optimize(merge, &ConfigOptions::new())?;

    insta::assert_snapshot!(
        format_plan(&optimized),
        @r"
    CoalescePartitionsExec: fetch=3
      TestScan: fetch=3
    "
    );
    Ok(())
}

#[test]
fn does_not_pass_a_multi_partition_merge_fetch_to_its_inputs() -> Result<()> {
    // The merge routes rows to its two output partitions, so stopping each
    // input after three rows would leave one output short.
    let schema = create_schema();
    let inputs = (0..4)
        .map(|_| two_partition_fetch_scan(Arc::clone(&schema)))
        .collect::<Vec<_>>();
    let merge: Arc<dyn ExecutionPlan> = Arc::new(
        CombineExec::new(inputs, LimitBehavior::Merge)
            .with_partition_count(2)
            .with_own_fetch(Some(3)),
    );

    let optimized = LimitPushdown::new().optimize(merge, &ConfigOptions::new())?;

    insta::assert_snapshot!(
        format_plan(&optimized),
        @r"
    CombineExec: Merge, fetch=3
      TestScan
      TestScan
      TestScan
      TestScan
    "
    );
    Ok(())
}

#[test]
fn keeps_the_wrapper_above_a_merge_below_a_merge() -> Result<()> {
    // The outer merge's boundary makes the rows counted above it global, but
    // the inner merge still keeps the unboundedness of the streams.
    let schema = create_schema();
    let union = union_exec(vec![stream_exec(&schema), stream_exec(&schema)]);
    let inner = coalesce_partitions_exec(coalesce_partitions_exec(union));
    let plan = global_limit_exec(inner, 0, Some(5));

    let optimized = LimitPushdown::new().optimize(plan, &ConfigOptions::new())?;

    let inner_boundary = optimized.children()[0].children()[0];
    assert!(
        inner_boundary.is::<GlobalLimitExec>(),
        "{}",
        format_plan(&optimized)
    );
    assert_eq!(optimized.properties().boundedness, Boundedness::Bounded);
    Ok(())
}

#[test]
fn keeps_a_limit_per_partition_above_a_merge_with_fewer_output_partitions() -> Result<()>
{
    // `LocalLimit` counts rows of each output partition, so it stays where it
    // is: merging the two output partitions first would cap the whole plan at
    // three rows, and a `GlobalLimitExec` over them cannot execute.
    let schema = create_schema();
    let merge = union_exec(vec![
        stream_exec(&schema),
        stream_exec(&schema),
        stream_exec(&schema),
        stream_exec(&schema),
    ]);
    let repartition = Arc::new(RepartitionExec::try_new(
        merge,
        Partitioning::RoundRobinBatch(2),
    )?);
    let plan = local_limit_exec(repartition, 3);

    let optimized = LimitPushdown::new().optimize(plan, &ConfigOptions::new())?;

    insta::assert_snapshot!(
        format_plan(&optimized),
        @r"
    LocalLimitExec: fetch=3
      RepartitionExec: partitioning=RoundRobinBatch(2), input_partitions=4
        UnionExec
          StreamingTableExec: partition_sizes=1, projection=[c1, c2, c3], infinite_source=true
          StreamingTableExec: partition_sizes=1, projection=[c1, c2, c3], infinite_source=true
          StreamingTableExec: partition_sizes=1, projection=[c1, c2, c3], infinite_source=true
          StreamingTableExec: partition_sizes=1, projection=[c1, c2, c3], infinite_source=true
    "
    );
    Ok(())
}

#[test]
fn keeps_a_limit_per_partition_above_a_merge_node_with_fewer_outputs() -> Result<()> {
    // A merge that reads four partitions and outputs two: a `GlobalLimitExec`
    // there has two input partitions and would fail at execution.
    let schema = create_schema();
    let inputs = (0..4)
        .map(|_| empty_exec(Arc::clone(&schema)))
        .collect::<Vec<_>>();
    let combine: Arc<dyn ExecutionPlan> = Arc::new(
        CombineExec::new(inputs, LimitBehavior::MoveToInput).with_partition_count(2),
    );
    let plan = local_limit_exec(combine, 3);

    let optimized = LimitPushdown::new().optimize(plan, &ConfigOptions::new())?;

    insta::assert_snapshot!(
        format_plan(&optimized),
        @r"
    LocalLimitExec: fetch=3
      CombineExec: MoveToInput
        EmptyExec
        EmptyExec
        EmptyExec
        EmptyExec
    "
    );
    Ok(())
}

#[test]
#[expect(deprecated)]
fn carries_the_per_partition_bound_across_helper_calls() -> Result<()> {
    // The deprecated helper works one node at a time: the limit node goes in
    // the first call and the bound reaches the merge in the second.
    use datafusion_physical_optimizer::limit_pushdown::{
        GlobalRequirements, pushdown_limit_helper,
    };

    let schema = create_schema();
    let inputs = (0..4)
        .map(|_| empty_exec(Arc::clone(&schema)))
        .collect::<Vec<_>>();
    let combine: Arc<dyn ExecutionPlan> = Arc::new(
        CombineExec::new(inputs, LimitBehavior::MoveToInput).with_partition_count(2),
    );
    let plan = local_limit_exec(combine, 3);

    let (transformed, state) =
        pushdown_limit_helper(plan, GlobalRequirements::default())?;
    assert_eq!(transformed.tnr, TreeNodeRecursion::Stop);
    let (transformed, _) = pushdown_limit_helper(transformed.data, state)?;

    insta::assert_snapshot!(
        format_plan(&transformed.data),
        @r"
    LocalLimitExec: fetch=3
      CombineExec: MoveToInput
        EmptyExec
        EmptyExec
        EmptyExec
        EmptyExec
    "
    );
    assert!(transformed.data.is::<LocalLimitExec>());
    Ok(())
}

#[tokio::test]
async fn collects_the_limit_rows_of_each_partition() -> Result<()> {
    // Three rows of each of the two partitions the four inputs are merged
    // into.
    let schema = create_schema();
    let scan = four_partition_memory_exec(&schema)?;
    let repartition = Arc::new(RepartitionExec::try_new(
        scan,
        Partitioning::RoundRobinBatch(2),
    )?);
    let plan = local_limit_exec(repartition, 3);

    let optimized = LimitPushdown::new().optimize(plan, &ConfigOptions::new())?;
    let batches = collect(optimized, Arc::new(TaskContext::default())).await?;

    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 6);
    Ok(())
}

#[test]
fn folds_a_limit_once_through_a_delegating_wrapper() -> Result<()> {
    // The wrapper reports its input's limit but is not a limit node itself:
    // folding it would apply the inner bound twice.
    let schema = create_schema();
    let inner = global_limit_exec(empty_exec(schema), 2, Some(5));
    let wrapper: Arc<dyn ExecutionPlan> = Arc::new(DelegatingWrapperExec::new(inner));
    let plan = global_limit_exec(wrapper, 2, Some(5));

    let optimized = LimitPushdown::new().optimize(plan, &ConfigOptions::new())?;

    insta::assert_snapshot!(
        format_plan(&optimized),
        @r"
    GlobalLimitExec: skip=2, fetch=5
      DelegatingWrapperExec
        GlobalLimitExec: skip=2, fetch=5
          EmptyExec
    "
    );
    Ok(())
}

/// Four partitions of five rows each.
fn four_partition_memory_exec(schema: &SchemaRef) -> Result<Arc<dyn ExecutionPlan>> {
    let batch = RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(Int32Array::from(vec![1; 5])),
            Arc::new(Int32Array::from(vec![2; 5])),
            Arc::new(Int32Array::from(vec![3; 5])),
        ],
    )?;
    Ok(MemorySourceConfig::try_new_exec(
        &[
            vec![batch.clone()],
            vec![batch.clone()],
            vec![batch.clone()],
            vec![batch],
        ],
        Arc::clone(schema),
        None,
    )?)
}

/// Forwards [`ExecutionPlan::limit_behavior`] and
/// [`ExecutionPlan::downcast_delegate`] to its input, like a wrapper that
/// presents the plan below it.
#[derive(Debug)]
struct DelegatingWrapperExec {
    input: Arc<dyn ExecutionPlan>,
    properties: Arc<PlanProperties>,
}

impl DelegatingWrapperExec {
    fn new(input: Arc<dyn ExecutionPlan>) -> Self {
        let properties = Arc::clone(input.properties());
        Self { input, properties }
    }
}

impl DisplayAs for DelegatingWrapperExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "DelegatingWrapperExec")
    }
}

impl ExecutionPlan for DelegatingWrapperExec {
    fn name(&self) -> &str {
        "DelegatingWrapperExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        assert_eq!(children.len(), 1);
        Ok(Arc::new(Self::new(Arc::clone(&children[0]))))
    }

    fn downcast_delegate(&self) -> Option<&dyn ExecutionPlan> {
        Some(self.input.as_ref())
    }

    fn limit_behavior(&self) -> LimitBehavior {
        self.input.limit_behavior()
    }

    fn execute(
        &self,
        _partition: usize,
        _context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        unimplemented!("only planned in these tests")
    }
}
