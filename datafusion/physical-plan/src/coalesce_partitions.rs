// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Defines the merge plan for executing partitions in parallel and then merging the results
//! into a single partition

use std::sync::Arc;

use super::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet, SpillMetrics,
};
use super::stream::{ObservedStream, ReceiverStreamBuilder, RecordBatchStreamAdapter};
use super::{
    DisplayAs, ExecutionPlanProperties, PlanProperties, SendableRecordBatchStream,
    Statistics,
};
use crate::aggregates::in_flight_batch_reservation_bytes;
use crate::execution_plan::LimitBehavior;
use crate::execution_plan::{CardinalityEffect, EvaluationType, SchedulingType};
use crate::filter_pushdown::{FilterDescription, FilterPushdownPhase};
use crate::projection::{ProjectionExec, make_with_child};
use crate::sort_pushdown::SortOrderPushdownResult;
use crate::spill::spill_manager::SpillManager;
use crate::spill::spill_pool;
use crate::statistics::{ChildStats, StatisticsArgs};
use crate::{
    ChildrenPropertiesMode, DisplayFormatType, ExecutionPlan, Partitioning,
    ReplaceChildrenOptions, validate_child_count,
};
use arrow::array::RecordBatch;
use datafusion_physical_expr_common::sort_expr::PhysicalSortExpr;

use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::utils::memory::{
    RecordBatchMemoryTracker, get_record_batch_memory_size,
};
use datafusion_common::{HashMap, Result, assert_eq_or_internal_err, internal_err};
use datafusion_execution::TaskContext;
use datafusion_execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion_physical_expr::PhysicalExpr;
use futures::StreamExt;

/// Merge execution plan executes partitions in parallel and combines them into a single
/// partition. No guarantees are made about the order of the resulting partition.
#[derive(Debug, Clone)]
pub struct CoalescePartitionsExec {
    /// Input execution plan
    input: Arc<dyn ExecutionPlan>,
    /// Execution metrics
    metrics: ExecutionPlanMetricsSet,
    cache: Arc<PlanProperties>,
    /// Optional number of rows to fetch. Stops producing rows after this fetch
    pub(crate) fetch: Option<usize>,
}

impl CoalescePartitionsExec {
    /// Create a new CoalescePartitionsExec
    pub fn new(input: Arc<dyn ExecutionPlan>) -> Self {
        let cache = Self::compute_properties(&input);
        CoalescePartitionsExec {
            input,
            metrics: ExecutionPlanMetricsSet::new(),
            cache: Arc::new(cache),
            fetch: None,
        }
    }

    /// Update fetch with the argument
    pub fn with_fetch(mut self, fetch: Option<usize>) -> Self {
        self.fetch = fetch;
        self
    }

    /// Input execution plan
    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }

    /// This function creates the cache object that stores the plan properties such as schema, equivalence properties, ordering, partitioning, etc.
    fn compute_properties(input: &Arc<dyn ExecutionPlan>) -> PlanProperties {
        let input_partitions = input.output_partitioning().partition_count();
        let (drive, scheduling) = if input_partitions > 1 {
            (EvaluationType::Eager, SchedulingType::Cooperative)
        } else {
            (
                input.properties().evaluation_type,
                input.properties().scheduling_type,
            )
        };

        // Coalescing partitions loses existing orderings:
        let mut eq_properties = input.equivalence_properties().clone();
        eq_properties.clear_orderings();
        eq_properties.clear_per_partition_constants();
        PlanProperties::new(
            eq_properties,                        // Equivalence Properties
            Partitioning::UnknownPartitioning(1), // Output Partitioning
            input.pipeline_behavior(),
            input.boundedness(),
        )
        .with_evaluation_type(drive)
        .with_scheduling_type(scheduling)
    }
}

impl DisplayAs for CoalescePartitionsExec {
    fn fmt_as(
        &self,
        t: DisplayFormatType,
        f: &mut std::fmt::Formatter,
    ) -> std::fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => match self.fetch {
                Some(fetch) => {
                    write!(f, "CoalescePartitionsExec: fetch={fetch}")
                }
                None => write!(f, "CoalescePartitionsExec"),
            },
            DisplayFormatType::TreeRender => match self.fetch {
                Some(fetch) => {
                    write!(f, "limit: {fetch}")
                }
                None => write!(f, ""),
            },
        }
    }
}

impl ExecutionPlan for CoalescePartitionsExec {
    fn name(&self) -> &'static str {
        "CoalescePartitionsExec"
    }

    /// Return a reference to Any that can be used for downcasting
    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn replace_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
        options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        validate_child_count!(self, children);
        match options.children_properties {
            ChildrenPropertiesMode::Keep => Ok(Arc::new(Self {
                input: children.swap_remove(0),
                metrics: ExecutionPlanMetricsSet::new(),
                ..Self::clone(&*self)
            })),
            ChildrenPropertiesMode::Recompute => {
                let mut plan = CoalescePartitionsExec::new(children.swap_remove(0));
                plan.fetch = self.fetch;
                Ok(Arc::new(plan))
            }
        }
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }

    fn with_new_children_and_same_properties(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Keep),
        )
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        // CoalescePartitionsExec produces a single partition
        assert_eq_or_internal_err!(
            partition,
            0,
            "CoalescePartitionsExec invalid partition {partition}"
        );

        let input_partitions = self.input.output_partitioning().partition_count();
        match input_partitions {
            0 => internal_err!(
                "CoalescePartitionsExec requires at least one input partition"
            ),
            1 => {
                // single-partition path: execute child directly, but ensure fetch is respected
                // (wrap with ObservedStream only if fetch is present so we don't add overhead otherwise)
                let child_stream = self.input.execute(0, context)?;
                if self.fetch.is_some() {
                    let baseline_metrics = BaselineMetrics::new(&self.metrics, partition);
                    return Ok(Box::pin(ObservedStream::new(
                        child_stream,
                        baseline_metrics,
                        self.fetch,
                    )));
                }
                Ok(child_stream)
            }
            _ => {
                let baseline_metrics = BaselineMetrics::new(&self.metrics, partition);

                // wasm has no tokio reactor, so avoid `JoinSet::spawn`; poll
                // input partitions cooperatively via `select_all` instead.
                #[cfg(target_arch = "wasm32")]
                {
                    let elapsed_compute = baseline_metrics.elapsed_compute().clone();
                    let _timer = elapsed_compute.timer();

                    let mut streams = Vec::with_capacity(input_partitions);
                    for i in 0..input_partitions {
                        streams.push(self.input.execute(i, Arc::clone(&context))?);
                    }
                    let merged = futures::stream::select_all(streams);
                    return Ok(Box::pin(ObservedStream::new(
                        Box::pin(RecordBatchStreamAdapter::new(self.schema(), merged)),
                        baseline_metrics,
                        self.fetch,
                    )));
                }

                // record the (very) minimal work done so that
                // elapsed_compute is not reported as 0
                let elapsed_compute = baseline_metrics.elapsed_compute().clone();
                let _timer = elapsed_compute.timer();

                let spill_metrics = SpillMetrics::new(&self.metrics, partition);
                let spill_manager = SpillManager::new(
                    Arc::clone(&context.runtime_env()),
                    spill_metrics,
                    self.input.schema(),
                )
                .with_compression_type(context.session_config().spill_compression());

                let max_file_size = context
                    .session_config()
                    .options()
                    .execution
                    .max_spill_file_size_bytes
                    .get();

                let (spill_writer, spill_stream) =
                    spill_pool::mpsc_channel(max_file_size, Arc::new(spill_manager));

                // Not marked as spillable: a fair pool splits its memory between the
                // spillable consumers, so that would shrink the share of every other
                // operator even when nothing is queued.
                let reservation =
                    MemoryConsumer::new(format!("{}[{partition}]", self.name()))
                        .register(context.memory_pool());
                let memory = Arc::new(QueueMemory::new(reservation));

                // use a stream that allows each sender to put in at
                // least one result in an attempt to maximize
                // parallelism.
                let mut builder =
                    ReceiverStreamBuilder::<CoalesceBatch>::new(input_partitions);

                // Spawn independent tasks whose resulting streams (of batches)
                // are sent to the channel for consumption.
                // Each task reserves memory for each batch before putting it in
                // the channel; if the pool is exhausted it spills to the SpillPool
                // instead. Batches waiting in the channel are thus accounted for in
                // the memory pool until the consumer reads them.
                for part_i in 0..input_partitions {
                    let tx = builder.tx();
                    let input = Arc::clone(&self.input);
                    let context = Arc::clone(&context);
                    let memory = Arc::clone(&memory);
                    let spill_sink = spill_writer.new_sink();

                    builder.spawn(async move {
                        let mut stream = match input.execute(part_i, context) {
                            Err(e) => {
                                let _ = tx.send(Err(e)).await;
                                return Ok(());
                            }
                            Ok(s) => s,
                        };
                        drop(input);

                        while let Some(item) = stream.next().await {
                            let batch = match item {
                                Ok(b) => b,
                                Err(e) => {
                                    let _ = tx.send(Err(e)).await;
                                    return Ok(());
                                }
                            };

                            let payload = match memory.try_reserve(batch) {
                                Ok(payload) => payload,
                                Err(batch) if spill_sink.push_batch(&batch).is_ok() => {
                                    CoalesceBatch::Spilled
                                }
                                // With no disk manager or quota left, keep the batch unreserved.
                                Err(batch) => CoalesceBatch::Memory(batch),
                            };

                            if tx.send(Ok(payload)).await.is_err() {
                                return Ok(());
                            }
                        }
                        Ok(())
                    });
                }
                drop(spill_writer);

                let receiver = builder.build();
                let stream = Box::pin(RecordBatchStreamAdapter::new(
                    self.schema(),
                    futures::stream::unfold(
                        (receiver, spill_stream),
                        |(mut receiver, mut spill_stream)| async move {
                            let item = match receiver.next().await? {
                                Ok(CoalesceBatch::Memory(batch)) => Ok(batch),
                                Ok(CoalesceBatch::Tracked(mut batch)) => {
                                    Ok(batch.take().expect("queued batch is present"))
                                }
                                Ok(CoalesceBatch::Spilled) => {
                                    match spill_stream.next().await {
                                        Some(item) => item,
                                        None => internal_err!(
                                            "SpillPool ended before yielding a spilled batch"
                                        ),
                                    }
                                }
                                Err(e) => Err(e),
                            };
                            Some((item, (receiver, spill_stream)))
                        },
                    ),
                ));

                Ok(Box::pin(ObservedStream::new(
                    stream,
                    baseline_metrics,
                    self.fetch,
                )))
            }
        }
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn child_stats_requests(&self, _partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(None)]
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        let stats = input_stats[0].as_ref().clone();
        Ok(Arc::new(stats.with_fetch(self.fetch, 0, 1)?))
    }

    fn supports_limit_pushdown(&self) -> bool {
        true
    }

    fn limit_behavior(&self) -> LimitBehavior {
        LimitBehavior::Merge
    }

    fn only_changes_distribution(&self) -> bool {
        true
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        if self.fetch.is_none() {
            CardinalityEffect::Equal
        } else {
            CardinalityEffect::LowerEqual
        }
    }

    /// Tries to swap `projection` with its input, which is known to be a
    /// [`CoalescePartitionsExec`]. If possible, performs the swap and returns
    /// [`CoalescePartitionsExec`] as the top plan. Otherwise, returns `None`.
    fn try_swapping_with_projection(
        &self,
        projection: &ProjectionExec,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        // If the projection does not narrow the schema, we should not try to push it down:
        if projection.expr().len() >= projection.input().schema().fields().len() {
            return Ok(None);
        }
        // CoalescePartitionsExec always has a single child, so zero indexing is safe.
        make_with_child(projection, projection.input().children()[0]).map(|e| {
            if self.fetch.is_some() {
                let mut plan = CoalescePartitionsExec::new(e);
                plan.fetch = self.fetch;
                Some(Arc::new(plan) as _)
            } else {
                Some(Arc::new(CoalescePartitionsExec::new(e)) as _)
            }
        })
    }

    fn fetch(&self) -> Option<usize> {
        self.fetch
    }

    fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        Some(Arc::new(CoalescePartitionsExec {
            input: Arc::clone(&self.input),
            fetch: limit,
            metrics: self.metrics.clone(),
            cache: Arc::clone(&self.cache),
        }))
    }

    fn gather_filters_for_pushdown(
        &self,
        _phase: FilterPushdownPhase,
        parent_filters: Vec<Arc<dyn PhysicalExpr>>,
        _config: &ConfigOptions,
    ) -> Result<FilterDescription> {
        FilterDescription::from_children(parent_filters, &self.children())
    }

    fn try_pushdown_sort(
        &self,
        order: &[PhysicalSortExpr],
    ) -> Result<SortOrderPushdownResult<Arc<dyn ExecutionPlan>>> {
        let result = self.input.try_pushdown_sort(order)?;

        // Count partitions on the answer: an `Exact` input may have split into
        // more partitions than it had.
        if let SortOrderPushdownResult::Exact { inner } = &result
            && inner.output_partitioning().partition_count() > 1
        {
            // Every partition is in order, so a merge can replace this coalesce:
            // return the input itself, with more partitions than this node, and
            // let the caller merge them (see `PushdownSort`).
            if self.fetch.is_none() {
                return Ok(result);
            }
            // This node's fetch keeps whichever rows arrive first, before the
            // sort above. Replacing the coalesce with a merge would change which
            // rows it keeps, so the coalesce and the sort stay. An exact rewrite
            // then does not pay off: it may buffer a row group to read it back to
            // front (see `FileScanConfig::try_pushdown_sort`). Keep the input as
            // it was.
            return Ok(SortOrderPushdownResult::Unsupported);
        }

        result.try_map(|new_input| {
            Ok(
                Arc::new(CoalescePartitionsExec::new(new_input).with_fetch(self.fetch))
                    as Arc<dyn ExecutionPlan>,
            )
        })
    }

    fn try_pushdown_sort_inexact(
        &self,
        order: &[PhysicalSortExpr],
    ) -> Result<SortOrderPushdownResult<Arc<dyn ExecutionPlan>>> {
        self.input
            .try_pushdown_sort_inexact(order)?
            .try_map(|new_input| {
                Ok(
                    Arc::new(
                        CoalescePartitionsExec::new(new_input).with_fetch(self.fetch),
                    ) as Arc<dyn ExecutionPlan>,
                )
            })
            .map(SortOrderPushdownResult::into_inexact)
    }

    #[cfg(feature = "proto")]
    fn try_to_proto(
        &self,
        ctx: &crate::proto::ExecutionPlanEncodeCtx<'_>,
    ) -> Result<Option<datafusion_proto_models::protobuf::PhysicalPlanNode>> {
        use datafusion_common::utils::usize_to_wire;
        use datafusion_proto_models::protobuf;
        // Destructure exhaustively (no `..`) so that adding a field to
        // `CoalescePartitionsExec` is a compile error here until it is either
        // serialized or explicitly documented as not needing to be.
        let Self {
            input,
            // Runtime metrics, not part of the plan shape.
            metrics: _,
            // Derived plan properties, recomputed on decode.
            cache: _,
            fetch,
        } = self;
        let input = ctx.encode_child(input)?;
        let fetch = fetch
            .map(|fetch| usize_to_wire(fetch, "CoalescePartitionsExec", "fetch"))
            .transpose()?;
        Ok(Some(protobuf::PhysicalPlanNode {
            physical_plan_type: Some(
                protobuf::physical_plan_node::PhysicalPlanType::Merge(Box::new(
                    protobuf::CoalescePartitionsExecNode {
                        input: Some(Box::new(input)),
                        fetch,
                    },
                )),
            ),
        }))
    }
}

#[cfg(feature = "proto")]
impl CoalescePartitionsExec {
    /// Reconstruct a [`CoalescePartitionsExec`] from its protobuf representation.
    ///
    /// The exact inverse of [`ExecutionPlan::try_to_proto`]. Note the protobuf
    /// variant is named `Merge` (node [`CoalescePartitionsExecNode`]).
    ///
    /// [`CoalescePartitionsExecNode`]: datafusion_proto_models::protobuf::CoalescePartitionsExecNode
    /// [`ExecutionPlan::try_to_proto`]: crate::ExecutionPlan::try_to_proto
    pub fn try_from_proto(
        node: &datafusion_proto_models::protobuf::PhysicalPlanNode,
        ctx: &crate::proto::ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        use datafusion_common::utils::usize_from_wire;
        use datafusion_proto_models::protobuf;
        let merge = crate::expect_plan_variant!(
            node,
            protobuf::physical_plan_node::PhysicalPlanType::Merge,
            "CoalescePartitionsExec",
        );
        // Destructure exhaustively so that a new field on
        // `CoalescePartitionsExecNode` is a compile error here rather than a
        // silently dropped field.
        let protobuf::CoalescePartitionsExecNode { input, fetch } = &**merge;
        let input = ctx.decode_required_child(
            input.as_deref(),
            "CoalescePartitionsExec",
            "input",
        )?;
        let fetch = fetch
            .map(|f| usize_from_wire(f, "CoalescePartitionsExec", "fetch"))
            .transpose()?;
        Ok(Arc::new(
            CoalescePartitionsExec::new(input).with_fetch(fetch),
        ))
    }
}

/// A batch in the coalesce queue - either in memory or spilled to disk.
#[derive(Debug)]
enum CoalesceBatch {
    /// Batch held in memory without a reservation.
    Memory(RecordBatch),
    /// Batch held in memory and included in the queue's reservation.
    Tracked(TrackedBatch),
    /// Marker indicating a batch was spilled to the partition's SpillPool.
    Spilled,
}

/// Memory reserved for the [`CoalesceBatch::Tracked`] batches in the queue.
#[derive(Debug)]
struct QueueMemory {
    reservation: MemoryReservation,
    queued: parking_lot::Mutex<QueuedBatches>,
}

#[derive(Debug, Default)]
struct QueuedBatches {
    next_id: u64,
    // Keep the batches here so we can rebuild the trackers after a failed
    // reservation. The channel and pending sends hold only their IDs.
    batches: HashMap<u64, (RecordBatch, Charge)>,
    bytes: QueuedBytes,
}

#[derive(Debug, Clone, Copy)]
enum Charge {
    Full,
    Partial(usize),
}

#[derive(Debug, Default)]
struct QueuedBytes {
    all: RecordBatchMemoryTracker,
    full: RecordBatchMemoryTracker,
    partial_bytes: usize,
}

impl QueuedBytes {
    fn buffer_sizes(&self) -> (usize, usize) {
        (self.all.memory_usage(), self.full.memory_usage())
    }

    fn add(&mut self, batch: &RecordBatch, charge: Charge) {
        self.all.count_batch(batch);
        match charge {
            Charge::Full => {
                self.full.count_batch(batch);
            }
            Charge::Partial(bytes) => self.partial_bytes += bytes,
        }
    }

    fn remove(&mut self, batch: &RecordBatch, charge: Charge) {
        self.all.uncount_batch(batch);
        match charge {
            Charge::Full => {
                self.full.uncount_batch(batch);
            }
            Charge::Partial(bytes) => self.partial_bytes -= bytes,
        }
    }

    fn to_reserve(&self) -> usize {
        // A small slice can keep a large allocation alive. Its spare capacity
        // must not cause shared buffers in fully charged batches to count twice.
        let referenced = self.full.memory_usage().saturating_add(self.partial_bytes);
        self.all.memory_usage().min(referenced)
    }
}

impl QueueMemory {
    fn new(reservation: MemoryReservation) -> Self {
        Self {
            reservation,
            queued: parking_lot::Mutex::default(),
        }
    }

    /// Returns the original batch for spilling if the pool refuses the reservation.
    fn try_reserve(
        self: &Arc<Self>,
        batch: RecordBatch,
    ) -> Result<CoalesceBatch, RecordBatch> {
        let buffer_bytes = get_record_batch_memory_size(&batch);
        let charge = match in_flight_batch_reservation_bytes(&batch, buffer_bytes) {
            0 => return Ok(CoalesceBatch::Memory(batch)),
            bytes if bytes == buffer_bytes => Charge::Full,
            bytes => Charge::Partial(bytes),
        };

        let mut queued = self.queued.lock();
        let QueuedBatches { batches, bytes, .. } = &mut *queued;
        let before = bytes.buffer_sizes();
        bytes.add(&batch, charge);
        if self.reservation.try_resize(bytes.to_reserve()).is_err() {
            bytes.remove(&batch, charge);
            // Imported buffers can report different capacities at one address.
            // Uncounting keeps the largest capacity until the last reference goes.
            if bytes.buffer_sizes() != before {
                *bytes = QueuedBytes::default();
                for (batch, charge) in batches.values() {
                    bytes.add(batch, *charge);
                }
                self.reservation.resize(bytes.to_reserve());
            }
            return Err(batch);
        }
        let id = queued.next_id;
        queued.next_id += 1;
        queued.batches.insert(id, (batch, charge));
        Ok(CoalesceBatch::Tracked(TrackedBatch {
            id: Some(id),
            memory: Arc::clone(self),
        }))
    }
}

/// Releases its share of the queue's reservation when taken or dropped.
#[derive(Debug)]
struct TrackedBatch {
    id: Option<u64>,
    memory: Arc<QueueMemory>,
}

impl TrackedBatch {
    fn take(&mut self) -> Option<RecordBatch> {
        let id = self.id.take()?;
        let mut queued = self.memory.queued.lock();
        let (batch, charge) = queued.batches.remove(&id)?;
        queued.bytes.remove(&batch, charge);
        self.memory.reservation.resize(queued.bytes.to_reserve());
        Some(batch)
    }
}

impl Drop for TrackedBatch {
    fn drop(&mut self) {
        drop(self.take());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test::exec::{
        BarrierExec, BlockingExec, PanicExec, assert_strong_count_converges_to_zero,
    };
    use crate::test::{self, assert_is_pending};
    use crate::{collect, common};

    use std::time::Duration;

    use arrow::array::{Array, RecordBatch, StringViewArray, UInt32Array};
    use arrow::compute::take;
    use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion_common::utils::memory::RecordBatchMemoryCounter;
    use datafusion_execution::memory_pool::{GreedyMemoryPool, MemoryPool};
    use datafusion_physical_expr::expressions::col;

    use futures::FutureExt;

    #[rstest::rstest]
    #[case::single_partition(1)]
    #[case::multiple_partitions(2)]
    fn coalesce_clears_explicit_grouping(#[case] partitions: usize) -> Result<()> {
        let input = test::mem_exec(partitions);
        let grouping = col("i", &input.schema())?;
        let input = Arc::new(
            input.try_with_grouping_information(vec![vec![Arc::clone(&grouping)]])?,
        );
        assert!(
            input
                .properties()
                .equivalence_properties()
                .grouping_satisfy([Arc::clone(&grouping)])?
        );
        let merge = CoalescePartitionsExec::new(input);
        let properties = merge.properties().equivalence_properties();
        assert!(properties.geq_class().is_empty());
        assert!(!properties.grouping_satisfy([grouping])?);
        Ok(())
    }

    #[tokio::test]
    async fn merge() -> Result<()> {
        let task_ctx = Arc::new(TaskContext::default());

        let num_partitions = 4;
        let csv = test::scan_partitioned(num_partitions);

        // input should have 4 partitions
        assert_eq!(csv.output_partitioning().partition_count(), num_partitions);

        let merge = CoalescePartitionsExec::new(csv);

        // output of CoalescePartitionsExec should have a single partition
        assert_eq!(
            merge.properties().output_partitioning().partition_count(),
            1
        );

        // the result should contain 4 batches (one per input partition)
        let iter = merge.execute(0, task_ctx)?;
        let batches = common::collect(iter).await?;
        assert_eq!(batches.len(), num_partitions);

        // there should be a total of 400 rows (100 per each partition)
        let row_count: usize = batches.iter().map(|batch| batch.num_rows()).sum();
        assert_eq!(row_count, 400);

        Ok(())
    }

    #[tokio::test]
    async fn drops_input_plan_after_input_streams_start() -> Result<()> {
        let task_ctx = Arc::new(TaskContext::default());
        let schema =
            Arc::new(Schema::new(vec![Field::new("a", DataType::Float32, true)]));
        let input_partitions = 2;
        let batch = RecordBatch::new_empty(Arc::clone(&schema));
        let input = Arc::new(
            BarrierExec::new(vec![vec![batch]; input_partitions], schema)
                .without_start_barrier()
                .with_finish_barrier()
                .with_log(false),
        );
        let refs = Arc::downgrade(&input);

        let input_plan: Arc<BarrierExec> = Arc::clone(&input);
        let coalesce = CoalescePartitionsExec::new(input_plan);
        let stream = coalesce.execute(0, task_ctx)?;
        drop(coalesce);

        tokio::time::timeout(Duration::from_secs(5), async {
            // Why not `wait_finish` here: that releases the barrier which lets the input tasks
            // finish, which drops the input Arcs and hides the bug.
            while !input.is_finish_barrier_reached() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("input streams should reach pending");

        drop(input);

        assert_strong_count_converges_to_zero(refs).await;

        drop(stream);

        Ok(())
    }

    #[tokio::test]
    async fn test_drop_cancel() -> Result<()> {
        let task_ctx = Arc::new(TaskContext::default());
        let schema =
            Arc::new(Schema::new(vec![Field::new("a", DataType::Float32, true)]));

        let blocking_exec = Arc::new(BlockingExec::new(Arc::clone(&schema), 2));
        let refs = blocking_exec.refs();
        let coalesce_partitions_exec =
            Arc::new(CoalescePartitionsExec::new(blocking_exec));

        let fut = collect(coalesce_partitions_exec, task_ctx);
        let mut fut = fut.boxed();

        assert_is_pending(&mut fut);
        drop(fut);
        assert_strong_count_converges_to_zero(refs).await;

        Ok(())
    }

    #[tokio::test]
    #[should_panic(expected = "PanickingStream did panic")]
    async fn test_panic() {
        let task_ctx = Arc::new(TaskContext::default());
        let schema =
            Arc::new(Schema::new(vec![Field::new("a", DataType::Float32, true)]));

        let panicking_exec = Arc::new(PanicExec::new(Arc::clone(&schema), 2));
        let coalesce_partitions_exec =
            Arc::new(CoalescePartitionsExec::new(panicking_exec));

        collect(coalesce_partitions_exec, task_ctx).await.unwrap();
    }

    #[tokio::test]
    async fn test_single_partition_with_fetch() -> Result<()> {
        let task_ctx = Arc::new(TaskContext::default());

        // Use existing scan_partitioned with 1 partition (returns 100 rows per partition)
        let input = test::scan_partitioned(1);

        // Test with fetch=3
        let coalesce = CoalescePartitionsExec::new(input).with_fetch(Some(3));

        let stream = coalesce.execute(0, task_ctx)?;
        let batches = common::collect(stream).await?;

        let row_count: usize = batches.iter().map(|batch| batch.num_rows()).sum();
        assert_eq!(row_count, 3, "Should only return 3 rows due to fetch=3");

        Ok(())
    }

    #[tokio::test]
    async fn test_multi_partition_with_fetch_one() -> Result<()> {
        let task_ctx = Arc::new(TaskContext::default());

        // Create 4 partitions, each with 100 rows
        // This simulates the real-world scenario where each partition has data
        let input = test::scan_partitioned(4);

        // Test with fetch=1 (the original bug: was returning multiple rows instead of 1)
        let coalesce = CoalescePartitionsExec::new(input).with_fetch(Some(1));

        let stream = coalesce.execute(0, task_ctx)?;
        let batches = common::collect(stream).await?;

        let row_count: usize = batches.iter().map(|batch| batch.num_rows()).sum();
        assert_eq!(
            row_count, 1,
            "Should only return 1 row due to fetch=1, not one per partition"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_single_partition_without_fetch() -> Result<()> {
        let task_ctx = Arc::new(TaskContext::default());

        // Use scan_partitioned with 1 partition
        let input = test::scan_partitioned(1);

        // Test without fetch (should return all rows)
        let coalesce = CoalescePartitionsExec::new(input);

        let stream = coalesce.execute(0, task_ctx)?;
        let batches = common::collect(stream).await?;

        let row_count: usize = batches.iter().map(|batch| batch.num_rows()).sum();
        assert_eq!(
            row_count, 100,
            "Should return all 100 rows when fetch is None"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_single_partition_fetch_larger_than_batch() -> Result<()> {
        let task_ctx = Arc::new(TaskContext::default());

        // Use scan_partitioned with 1 partition (returns 100 rows)
        let input = test::scan_partitioned(1);

        // Test with fetch larger than available rows
        let coalesce = CoalescePartitionsExec::new(input).with_fetch(Some(200));

        let stream = coalesce.execute(0, task_ctx)?;
        let batches = common::collect(stream).await?;

        let row_count: usize = batches.iter().map(|batch| batch.num_rows()).sum();
        assert_eq!(
            row_count, 100,
            "Should return all available rows (100) when fetch (200) is larger"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_multi_partition_fetch_exact_match() -> Result<()> {
        let task_ctx = Arc::new(TaskContext::default());

        // Create 4 partitions, each with 100 rows
        let num_partitions = 4;
        let csv = test::scan_partitioned(num_partitions);

        // Test with fetch=400 (exactly all rows)
        let coalesce = CoalescePartitionsExec::new(csv).with_fetch(Some(400));

        let stream = coalesce.execute(0, task_ctx)?;
        let batches = common::collect(stream).await?;

        let row_count: usize = batches.iter().map(|batch| batch.num_rows()).sum();
        assert_eq!(row_count, 400, "Should return exactly 400 rows");

        Ok(())
    }

    #[test]
    fn test_cardinality_effect_with_fetch() {
        let input = test::scan_partitioned(4);

        let coalesce = CoalescePartitionsExec::new(Arc::clone(&input));
        assert!(matches!(
            coalesce.cardinality_effect(),
            CardinalityEffect::Equal
        ));

        let coalesce = CoalescePartitionsExec::new(input).with_fetch(Some(10));
        assert!(matches!(
            coalesce.cardinality_effect(),
            CardinalityEffect::LowerEqual
        ));
    }

    /// Bytes referenced by the rows of [`large_state_batch`]
    const LARGE_STATE_BYTES: usize = 64 * (16 * 1024 + size_of::<i32>());

    /// 64 rows of 16 KiB, like the states of `median` or `array_agg`
    fn large_state_batch() -> RecordBatch {
        use arrow::array::StringArray;

        let value = "x".repeat(16 * 1024);
        let states = StringArray::from_iter_values(std::iter::repeat_n(value, 64));
        let schema = Arc::new(Schema::new(vec![Field::new(
            "state",
            DataType::Utf8,
            false,
        )]));
        RecordBatch::try_new(schema, vec![Arc::new(states)]).unwrap()
    }

    /// Runs `partitions` until every producer waits for room in the channel,
    /// and returns the bytes reserved then, and the spilled rows at the end.
    async fn reserved_and_spilled(
        partitions: &[Vec<RecordBatch>],
        limit: usize,
    ) -> Result<(usize, usize)> {
        use datafusion_execution::runtime_env::RuntimeEnvBuilder;

        let runtime = RuntimeEnvBuilder::default()
            .with_memory_limit(limit, 1.0)
            .build_arc()?;
        let pool = Arc::clone(&runtime.memory_pool);
        let task_ctx = Arc::new(TaskContext::default().with_runtime(runtime));
        let schema = partitions[0][0].schema();
        let input = test::TestMemoryExec::try_new_exec(partitions, schema, None)?;
        let coalesce = CoalescePartitionsExec::new(input);
        let stream = coalesce.execute(0, task_ctx)?;
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
        let reserved = pool.reserved();
        let rows: usize = common::collect(stream)
            .await?
            .iter()
            .map(|batch| batch.num_rows())
            .sum();
        let expected: usize = partitions.iter().flatten().map(|b| b.num_rows()).sum();
        assert_eq!(rows, expected);
        assert_eq!(pool.reserved(), 0);
        Ok((
            reserved,
            coalesce.metrics().unwrap().spilled_rows().unwrap(),
        ))
    }

    #[tokio::test]
    async fn test_coalesce_partitions_spilling() -> Result<()> {
        use datafusion_execution::runtime_env::RuntimeEnvBuilder;

        // Memory limit of 1 byte forces all batches to spill to disk
        let runtime = RuntimeEnvBuilder::default()
            .with_memory_limit(1, 1.0)
            .build_arc()?;
        let task_ctx = Arc::new(TaskContext::default().with_runtime(runtime));

        let batch = large_state_batch();
        let schema = batch.schema();
        let input =
            test::TestMemoryExec::try_new_exec(&vec![vec![batch]; 4], schema, None)?;

        let coalesce = CoalescePartitionsExec::new(input);
        let stream = coalesce.execute(0, task_ctx)?;
        let batches = common::collect(stream).await?;

        // 4 partitions with 64 rows each -> 256 rows total
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 256);

        let metrics = coalesce.metrics().unwrap();
        assert!(
            metrics.spill_count().unwrap() > 0,
            "expected spill count > 0"
        );
        assert!(
            metrics.spilled_bytes().unwrap() > 0,
            "expected spilled bytes > 0"
        );
        assert_eq!(
            metrics.spilled_rows().unwrap(),
            256,
            "expected all 256 rows spilled"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_coalesce_partitions_channel_memory_reservation() -> Result<()> {
        check_channel_reservation(
            [large_state_batch(), large_state_batch()],
            2 * LARGE_STATE_BYTES,
            LARGE_STATE_BYTES,
            false,
        )
        .await
    }

    const VALUE_BYTES: usize = 128 * 1024;
    const VIEW_BYTES: usize = VALUE_BYTES + size_of::<u128>();

    fn view_batch(values: &StringViewArray, rows: Vec<u32>) -> Result<RecordBatch> {
        let views = take(values, &UInt32Array::from(rows), None)?;
        Ok(RecordBatch::try_from_iter([("state", views)])?)
    }

    fn shared_view_batches() -> Result<[RecordBatch; 2]> {
        let values = StringViewArray::from(vec!["x".repeat(VALUE_BYTES)]);
        Ok([
            view_batch(&values, vec![0; 64])?,
            view_batch(&values, vec![0; 64])?,
        ])
    }

    #[rstest::rstest]
    #[case::drain(false)]
    #[case::cancel(true)]
    #[tokio::test]
    async fn test_coalesce_partitions_reserves_shared_buffers_once(
        #[case] cancel: bool,
    ) -> Result<()> {
        let batches = shared_view_batches()?;
        let mut counter = RecordBatchMemoryCounter::new();
        let one_batch = counter.count_batch(&batches[0]);
        let extra = counter.count_batch(&batches[1]);
        assert!(extra > 0 && extra < one_batch);
        check_channel_reservation(batches, one_batch + extra, one_batch, cancel).await
    }

    /// Join outputs that each reference only a part of the build side's strings.
    #[tokio::test]
    async fn test_coalesce_partitions_deduplicates_partial_views() -> Result<()> {
        let mut build = StringViewArray::from(vec!["x".repeat(VALUE_BYTES); 3]);
        build.shrink_to_fit();
        let batches = [
            view_batch(&build, vec![0, 1])?,
            view_batch(&build, vec![1, 2])?,
        ];
        let mut counter = RecordBatchMemoryCounter::new();
        let per_batch = 2 * VIEW_BYTES;
        assert!(per_batch < counter.count_batch(&batches[0]));
        counter.count_batch(&batches[1]);
        assert!(counter.memory_usage() < 2 * per_batch);
        check_channel_reservation(batches, counter.memory_usage(), per_batch, false).await
    }

    fn queue_memory(limit: usize) -> (Arc<dyn MemoryPool>, Arc<QueueMemory>) {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(limit));
        let reservation = MemoryConsumer::new("queue").register(&pool);
        (pool, Arc::new(QueueMemory::new(reservation)))
    }

    #[test]
    fn test_queued_buffers_need_no_room_in_the_pool() -> Result<()> {
        let [batch, _] = shared_view_batches()?;

        let (pool, memory) = queue_memory(1024 * 1024);
        let _queued = memory.try_reserve(batch.clone()).unwrap();

        // `grow` can push the pool over its limit, and then it refuses even 0 bytes
        let other = MemoryConsumer::new("other").register(&pool);
        other.grow(1024 * 1024);
        assert!(memory.try_reserve(batch).is_ok());
        Ok(())
    }

    #[test]
    fn test_slice_does_not_increase_charge_for_shared_views() -> Result<()> {
        let [a, b] = shared_view_batches()?;
        let values = StringViewArray::from(vec!["z".repeat(VALUE_BYTES); 3]);
        let slice = view_batch(&values, vec![0, 1, 2])?.slice(1, 1);
        let mut counter = RecordBatchMemoryCounter::new();
        let shared = counter.count_batch(&a) + counter.count_batch(&b);
        let limit = shared + VIEW_BYTES;
        let (pool, memory) = queue_memory(limit);
        let first = memory.try_reserve(a).unwrap();
        let second = memory.try_reserve(b).unwrap();
        let partial = memory.try_reserve(slice).expect("slice should fit");
        assert_eq!(pool.reserved(), limit);
        drop(partial);
        assert_eq!(pool.reserved(), shared);
        drop((first, second));
        assert_eq!(pool.reserved(), 0);
        Ok(())
    }

    /// Imported buffers can start at the same address with different capacities.
    #[test]
    fn test_refused_batch_does_not_raise_the_reservation() -> Result<()> {
        use arrow::array::BinaryViewArray;
        use arrow::buffer::{Buffer, ScalarBuffer};
        use bytes::Bytes;

        let data = Bytes::from(vec![0; 8 * VALUE_BYTES]);
        let make_batch = |len: usize| {
            let buffer = Buffer::from(data.slice(..len));
            let view = arrow::array::make_view(&buffer, 0, 0);
            let views = ScalarBuffer::from(vec![view; 64]);
            let array = BinaryViewArray::try_new(views, vec![buffer], None)?;
            RecordBatch::try_from_iter([("state", Arc::new(array) as _)])
        };

        let (pool, memory) = queue_memory(2 * VALUE_BYTES);
        let small = make_batch(VALUE_BYTES)?;
        let first = memory.try_reserve(small.clone()).unwrap();
        let second = memory.try_reserve(small.clone()).unwrap();
        let reserved = pool.reserved();
        memory.try_reserve(make_batch(data.len())?).unwrap_err();
        assert_eq!(pool.reserved(), reserved);

        assert!(memory.try_reserve(small).is_ok());
        drop(first);
        assert_eq!(pool.reserved(), reserved);
        drop(second);
        assert_eq!(pool.reserved(), 0);
        Ok(())
    }

    async fn check_channel_reservation(
        [batch1, batch2]: [RecordBatch; 2],
        expected_reserved: usize,
        after_first: usize,
        cancel: bool,
    ) -> Result<()> {
        use datafusion_execution::runtime_env::RuntimeEnvBuilder;

        let schema = batch1.schema();
        let rows = batch1.num_rows();
        let runtime = RuntimeEnvBuilder::default()
            .with_memory_limit(expected_reserved, 1.0)
            .build_arc()?;
        let pool = Arc::clone(&runtime.memory_pool);
        let task_ctx = Arc::new(TaskContext::default().with_runtime(runtime));

        let input = Arc::new(
            BarrierExec::new(vec![vec![batch1], vec![batch2]], schema)
                .without_start_barrier()
                .with_finish_barrier()
                .with_log(false),
        );

        let coalesce = CoalescePartitionsExec::new(Arc::clone(&input) as _);
        let mut stream = coalesce.execute(0, task_ctx)?;

        // Wait until all batches are queued before reading the reservation.
        tokio::time::timeout(Duration::from_secs(5), async {
            while !input.is_finish_barrier_reached() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("input streams should reach finish barrier");

        assert_eq!(pool.reserved(), expected_reserved);
        assert_eq!(coalesce.metrics().unwrap().spilled_rows(), Some(0));
        assert_eq!(stream.next().await.unwrap()?.num_rows(), rows);
        assert_eq!(pool.reserved(), after_first);
        if !cancel {
            input.wait_finish().await;
            assert_eq!(stream.next().await.unwrap()?.num_rows(), rows);
            assert_eq!(pool.reserved(), 0);
            assert!(stream.next().await.is_none());
        }
        drop(stream);
        assert_eq!(pool.reserved(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn test_coalesce_partitions_partial_spill() -> Result<()> {
        use datafusion_execution::runtime_env::RuntimeEnvBuilder;

        let schema = large_state_batch().schema();

        // Room for 2 batches in memory; with 4 partitions sending concurrently
        // before the finish barrier, 2 batches stay reserved in the channel and
        // 2 spill to disk.
        let pool_limit = LARGE_STATE_BYTES * 2;
        let runtime = RuntimeEnvBuilder::default()
            .with_memory_limit(pool_limit, 1.0)
            .build_arc()?;
        let pool = Arc::clone(&runtime.memory_pool);
        let task_ctx = Arc::new(TaskContext::default().with_runtime(runtime));

        let input = Arc::new(
            BarrierExec::new(
                vec![
                    vec![large_state_batch()],
                    vec![large_state_batch()],
                    vec![large_state_batch()],
                    vec![large_state_batch()],
                ],
                schema,
            )
            .without_start_barrier()
            .with_finish_barrier()
            .with_log(false),
        );

        let coalesce = CoalescePartitionsExec::new(Arc::clone(&input) as _);
        let stream = coalesce.execute(0, task_ctx)?;

        tokio::time::timeout(Duration::from_secs(5), async {
            while !input.is_finish_barrier_reached() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("input streams should reach finish barrier");

        assert_eq!(pool.reserved(), pool_limit);

        input.wait_finish().await;

        let batches = common::collect(stream).await?;
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 256);
        assert_eq!(pool.reserved(), 0);

        let metrics = coalesce.metrics().unwrap();
        assert!(metrics.spill_count().unwrap() > 0);
        assert_eq!(metrics.spilled_rows().unwrap(), 128);

        Ok(())
    }

    #[tokio::test]
    async fn test_coalesce_partitions_does_not_charge_slices_of_ordinary_rows()
    -> Result<()> {
        use arrow::array::Int64Array;

        // Aggregates and sorts emit one large output as zero-copy slices
        let output = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)])),
            vec![Arc::new(Int64Array::from_iter_values(0..16 * 8192))],
        )?;
        let slices: Vec<_> = (0..16).map(|i| output.slice(i * 8192, 8192)).collect();

        let limit = output.get_array_memory_size();
        assert_eq!(reserved_and_spilled(&vec![slices; 4], limit).await?, (0, 0));
        Ok(())
    }

    #[tokio::test]
    async fn test_coalesce_partitions_charges_only_the_rows_of_a_slice() -> Result<()> {
        let slice = large_state_batch().slice(8, 8);
        assert_eq!(
            reserved_and_spilled(&[vec![slice.clone()], vec![slice]], usize::MAX).await?,
            (2 * LARGE_STATE_BYTES / 8, 0)
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_coalesce_partitions_frees_spilled_batches() -> Result<()> {
        use crate::stream::RecordBatchStreamAdapter;
        use crate::streaming::{PartitionStream, StreamingTableExec};
        use arrow::array::{Array, ArrayRef};
        use datafusion_execution::runtime_env::RuntimeEnvBuilder;
        use std::sync::Weak;

        type Produced = Arc<parking_lot::Mutex<Vec<Weak<dyn Array>>>>;

        #[derive(Debug)]
        struct TrackedPartition {
            schema: SchemaRef,
            produced: Produced,
        }

        impl PartitionStream for TrackedPartition {
            fn schema(&self) -> &SchemaRef {
                &self.schema
            }

            fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
                let produced = Arc::clone(&self.produced);
                let batches = futures::stream::iter(0..8).map(move |_| {
                    let batch = large_state_batch();
                    let state: &ArrayRef = batch.column(0);
                    produced.lock().push(Arc::downgrade(state));
                    Ok(batch)
                });
                Box::pin(RecordBatchStreamAdapter::new(
                    Arc::clone(&self.schema),
                    batches,
                ))
            }
        }

        let schema = large_state_batch().schema();
        let produced = Produced::default();
        let partitions = (0..4)
            .map(|_| {
                Arc::new(TrackedPartition {
                    schema: Arc::clone(&schema),
                    produced: Arc::clone(&produced),
                }) as Arc<dyn PartitionStream>
            })
            .collect();
        let input =
            StreamingTableExec::try_new(schema, partitions, None, vec![], false, None)?;

        let runtime = RuntimeEnvBuilder::default()
            .with_memory_limit(1, 1.0)
            .build_arc()?;
        let task_ctx = Arc::new(TaskContext::default().with_runtime(runtime));
        let coalesce = CoalescePartitionsExec::new(Arc::new(input));
        let _stream = coalesce.execute(0, task_ctx)?;

        // 4 markers fill the channel, and then each producer waits to send one more
        tokio::time::timeout(Duration::from_secs(5), async {
            while coalesce.metrics().unwrap().spilled_rows() < Some(8 * 64) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("8 batches should spill");

        let produced = produced.lock();
        let in_memory = produced.iter().filter(|b| b.strong_count() > 0).count();
        assert_eq!(in_memory, 0, "spilled batches must not stay in memory");
        Ok(())
    }

    #[tokio::test]
    async fn test_coalesce_partitions_keeps_fair_share_of_other_consumers() -> Result<()>
    {
        use datafusion_execution::memory_pool::{FairSpillPool, MemoryPool};
        use datafusion_execution::runtime_env::RuntimeEnvBuilder;

        let pool: Arc<dyn MemoryPool> = Arc::new(FairSpillPool::new(1000));
        let runtime = RuntimeEnvBuilder::default()
            .with_memory_pool(Arc::clone(&pool))
            .build_arc()?;
        let task_ctx = Arc::new(TaskContext::default().with_runtime(runtime));
        let coalesce = CoalescePartitionsExec::new(test::scan_partitioned(2));
        let _stream = coalesce.execute(0, task_ctx)?;

        // Nothing is queued yet, so the only spillable operator gets the whole pool
        let operator = MemoryConsumer::new("sort")
            .with_can_spill(true)
            .register(&pool);
        operator.try_grow(1000)
    }

    #[tokio::test]
    async fn test_coalesce_partitions_without_disk_manager() -> Result<()> {
        use datafusion_execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
        use datafusion_execution::runtime_env::RuntimeEnvBuilder;

        let runtime = RuntimeEnvBuilder::default()
            .with_memory_limit(1, 1.0)
            .with_disk_manager_builder(
                DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled),
            )
            .build_arc()?;
        let task_ctx = Arc::new(TaskContext::default().with_runtime(runtime));
        let batch = large_state_batch();
        let schema = batch.schema();
        let input =
            test::TestMemoryExec::try_new_exec(&vec![vec![batch]; 4], schema, None)?;
        let stream = CoalescePartitionsExec::new(input).execute(0, task_ctx)?;
        let rows: usize = common::collect(stream)
            .await?
            .iter()
            .map(|b| b.num_rows())
            .sum();
        assert_eq!(rows, 256);
        Ok(())
    }

    #[tokio::test]
    async fn test_coalesce_partitions_empty_batch_above_memory_limit() -> Result<()> {
        use datafusion_execution::runtime_env::RuntimeEnvBuilder;

        let runtime = RuntimeEnvBuilder::default()
            .with_memory_limit(1000, 1.0)
            .build_arc()?;
        // `grow` can exceed the limit, and then the pool refuses even 0 more bytes
        let operator = MemoryConsumer::new("operator").register(&runtime.memory_pool);
        operator.grow(2000);
        assert!(operator.try_grow(0).is_err());

        let state = large_state_batch();
        let partitions = vec![vec![state.slice(0, 0), state.slice(0, 1)]; 2];
        let input =
            test::TestMemoryExec::try_new_exec(&partitions, state.schema(), None)?;
        let coalesce = CoalescePartitionsExec::new(input);
        let task_ctx = Arc::new(TaskContext::default().with_runtime(runtime));
        let stream = coalesce.execute(0, task_ctx)?;

        let batches =
            tokio::time::timeout(Duration::from_secs(5), common::collect(stream))
                .await
                .expect("the reader must not wait for a batch that was never spilled")?;
        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, 2);
        assert_eq!(coalesce.metrics().unwrap().spilled_rows(), Some(0));
        Ok(())
    }

    #[tokio::test]
    async fn test_coalesce_partitions_disk_quota_exceeded() -> Result<()> {
        use datafusion_execution::disk_manager::DiskManagerBuilder;
        use datafusion_execution::runtime_env::RuntimeEnvBuilder;

        let runtime = RuntimeEnvBuilder::default()
            .with_memory_limit(1, 1.0)
            .with_disk_manager_builder(
                DiskManagerBuilder::default().with_max_temp_directory_size(1),
            )
            .build_arc()?;
        let task_ctx = Arc::new(TaskContext::default().with_runtime(runtime));
        let batch = large_state_batch();
        let schema = batch.schema();
        let input =
            test::TestMemoryExec::try_new_exec(&vec![vec![batch; 4]; 2], schema, None)?;
        let stream = CoalescePartitionsExec::new(input).execute(0, task_ctx)?;
        let rows: usize = common::collect(stream)
            .await?
            .iter()
            .map(|b| b.num_rows())
            .sum();
        assert_eq!(rows, 8 * 64);
        Ok(())
    }

    #[tokio::test]
    async fn test_coalesce_partitions_quota_hit_when_sealing_spill_file() -> Result<()> {
        use arrow::array::{AsArray, Int32Array, StringArray};
        use arrow::datatypes::Int32Type;
        use datafusion_common::DataFusionError;
        use datafusion_execution::config::SessionConfig;
        use datafusion_execution::runtime_env::RuntimeEnvBuilder;

        // Two partitions of four batches; every batch holds one distinct id
        let state = StringArray::from(vec!["x".repeat(128 * 1024)]);
        let batch = |id: i32| {
            RecordBatch::try_from_iter(vec![
                ("id", Arc::new(Int32Array::from(vec![id])) as _),
                ("state", Arc::new(state.clone()) as _),
            ])
        };
        let partitions = (0..2)
            .map(|p| (0..4).map(|i| Ok(batch(p * 4 + i)?)).collect())
            .collect::<Result<Vec<Vec<RecordBatch>>>>()?;

        // Every batch spills, and fills a spill file on its own
        let run = async |max_disk_bytes: u64| {
            let runtime = RuntimeEnvBuilder::default()
                .with_memory_limit(1, 1.0)
                .with_max_temp_directory_size(max_disk_bytes)
                .build_arc()?;
            let config = SessionConfig::new()
                .set_str("datafusion.execution.max_spill_file_size_bytes", "1");
            let task_ctx = Arc::new(
                TaskContext::default()
                    .with_session_config(config)
                    .with_runtime(runtime),
            );
            let schema = partitions[0][0].schema();
            let input = test::TestMemoryExec::try_new_exec(&partitions, schema, None)?;
            let coalesce = CoalescePartitionsExec::new(input);
            let batches = common::collect(coalesce.execute(0, task_ctx)?).await?;
            let mut ids: Vec<i32> = batches
                .iter()
                .flat_map(|b| b.column(0).as_primitive::<Int32Type>().values().to_vec())
                .collect();
            ids.sort_unstable();
            let bytes = coalesce.metrics().unwrap().spilled_bytes().unwrap();
            Ok::<_, DataFusionError>((ids, bytes as u64))
        };

        let (_, spilled_bytes) = run(u64::MAX).await?;
        let file_bytes = spilled_bytes / 8;
        // The third file fits, except for the end marker written when it is sealed
        let (ids, _) = run(3 * file_bytes - 1).await?;
        assert_eq!(ids, (0..8).collect::<Vec<_>>());
        Ok(())
    }
}
