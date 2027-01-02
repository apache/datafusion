// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! [`SpillingHashJoinStream`]: a regular hash join whose build side may be larger
//! than memory.

use std::future::poll_fn;
use std::pin::pin;
use std::sync::Arc;

use arrow::compute::concat_batches;
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use datafusion_common::config::ConfigOptions;
use datafusion_common::hash_utils::RandomState;
use datafusion_common::{DataFusionError, JoinType, NullEquality, Result};
use datafusion_execution::memory_pool::{MemoryConsumer, MemoryPool};
use datafusion_execution::{SpillFile, TryEmitter, async_try_stream};
use datafusion_physical_expr::PhysicalExprRef;
use futures::TryStreamExt;

use super::batched_join_processor::BatchedJoinProcessorConfig;
use super::build::{HashJoinBuild, RegularJoinLeftData};
use super::exec::{BuildError, BuildMode, UnfitBuild, collect_left_input};
use super::regular_join::RegularHashJoinStream;
use super::shared_bounds::SharedBuildAccumulator;
use crate::coalesce::LimitedBatchCoalescer;
use crate::joins::PartitionMode;
use crate::joins::utils::{BuildProbeJoinMetrics, OnceFut, need_produce_result_in_final};
use crate::metrics::{Count, Gauge, Time};
use crate::repartition::BatchPartitioner;
use crate::spill::gc_view_arrays;
use crate::spill::in_progress_spill_file::InProgressSpillFile;
use crate::spill::spill_manager::{GetSlicedSize, SpillManager};
use crate::stream::RecordBatchStreamAdapter;
use crate::{EmptyRecordBatchStream, SendableRecordBatchStream};

/// Number of files each side is split into when the build side does not fit.
const NUM_BUCKETS: usize = 16;

/// Bytes of rows collected for a bucket before they are written to its file. An input
/// batch has few rows for each bucket, and writing them one by one takes most of the
/// time of the join.
const WRITE_SIZE: usize = 64 * 1024;

/// How many times rows are split before giving up: enough for a build side
/// `NUM_BUCKETS.pow(4)` = 65536 times the available memory. Rows that share one key
/// stay together however often they are split.
const MAX_DEPTH: usize = 4;

/// Joins one partition with [`RegularHashJoinStream`], spilling if the build side
/// does not fit in memory.
///
/// ```text
/// load the build side ── fits ──► RegularHashJoinStream
///         ▲      │
///         │      └── does not fit ──► split both sides by join key into
///         │                           NUM_BUCKETS pairs of spill files
///         └────────── each pair ◄──────────────┘
/// ```
///
/// Equal keys are in the same pair, so every pair is a smaller join of the same
/// type, and the pairs' outputs together are the output of the whole join.
///
/// # Memory
///
/// Build rows and the index over them are reserved. Splitting holds one batch of at
/// most `batch_size` rows and its copy, and up to about [`WRITE_SIZE`] bytes for each
/// bucket, which are not reserved.
pub(super) struct SpillingHashJoinStream {
    build: SendableRecordBatchStream,
    probe: SendableRecordBatchStream,
    collector: BuildCollector,
    config: BatchedJoinProcessorConfig,
    dynamic_filter: PendingReport,
    build_spill: SpillManager,
    probe_spill: SpillManager,
    metrics: BuildProbeJoinMetrics,
}

/// Loads a build side into memory. Holds the arguments of [`collect_left_input`]
/// that are the same for the whole partition and for every spilled pair.
pub(super) struct BuildCollector {
    pub(super) partition: usize,
    pub(super) random_state: RandomState,
    pub(super) on_left: Vec<PhysicalExprRef>,
    pub(super) join_type: JoinType,
    pub(super) null_equality: NullEquality,
    pub(super) memory_pool: Arc<dyn MemoryPool>,
    pub(super) config: Arc<ConfigOptions>,
    pub(super) array_map_created_count: Count,
}

/// A partition's outstanding report to the join's dynamic filter. The other
/// partitions wait for it, so dropping this reports that none will come.
struct PendingReport {
    partition: usize,
    accumulator: Option<Arc<SharedBuildAccumulator>>,
}

/// The rows of both sides whose keys fall in one bucket. A side without rows has no
/// file.
struct SpilledPair {
    build: Option<Arc<dyn SpillFile>>,
    probe: Option<Arc<dyn SpillFile>>,
    /// How many times these rows have been split
    depth: usize,
}

impl SpillingHashJoinStream {
    #[expect(clippy::too_many_arguments)]
    pub(super) fn new(
        partition: usize,
        build: SendableRecordBatchStream,
        probe: SendableRecordBatchStream,
        collector: BuildCollector,
        config: BatchedJoinProcessorConfig,
        accumulator: Option<Arc<SharedBuildAccumulator>>,
        build_spill: SpillManager,
        probe_spill: SpillManager,
        metrics: BuildProbeJoinMetrics,
    ) -> Self {
        Self {
            build,
            probe,
            collector,
            config,
            dynamic_filter: PendingReport {
                partition,
                accumulator,
            },
            build_spill,
            probe_spill,
            metrics,
        }
    }

    pub(super) fn into_stream(self) -> SendableRecordBatchStream {
        let schema = Arc::clone(&self.config.schema);
        let stream = async_try_stream(|emitter| self.run(emitter));
        // Each `RegularHashJoinStream` records its own output in the metrics
        Box::pin(RecordBatchStreamAdapter::new(schema, stream))
    }

    async fn run(
        self,
        mut emitter: TryEmitter<RecordBatch, DataFusionError>,
    ) -> Result<()> {
        let Self {
            mut build,
            mut probe,
            collector,
            mut config,
            mut dynamic_filter,
            build_spill,
            probe_spill,
            metrics,
        } = self;
        let mut depth = 0;
        let mut pairs: Vec<SpilledPair> = vec![];

        loop {
            match collector
                .collect(build, depth, &dynamic_filter, &metrics)
                .await
            {
                Ok(left_data) => {
                    let mut join = RegularHashJoinStream::new(
                        dynamic_filter.hand_over_to_join(left_data, &metrics),
                        probe,
                        config.clone(),
                        metrics.clone(),
                    )
                    .into_stream();
                    while let Some(batch) = join.try_next().await? {
                        if let Some(fetch) = &mut config.fetch {
                            *fetch -= batch.num_rows();
                        }
                        emitter.emit(batch).await;
                    }
                    if config.fetch == Some(0) {
                        return Ok(());
                    }
                }
                Err(BuildError {
                    unfit: Some(unfit), ..
                }) if depth < MAX_DEPTH => {
                    dynamic_filter.report_spilled();
                    let UnfitBuild {
                        batches,
                        reservation,
                        input,
                    } = *unfit;

                    let mut files = Splitter::try_new(
                        &collector.on_left,
                        &build_spill,
                        depth,
                        metrics.build_time.clone(),
                    )?;
                    for batch in batches {
                        files.push(&batch, config.batch_size)?;
                    }
                    drop(reservation);
                    if let Some(mut input) = input {
                        while let Some(batch) = input.try_next().await? {
                            if depth == 0 {
                                metrics.build_input_batches.add(1);
                                metrics.build_input_rows.add(batch.num_rows());
                            }
                            files.push(&batch, config.batch_size)?;
                        }
                    }
                    let build_files = files.finish()?;

                    let mut files = Splitter::try_new(
                        &config.on_right,
                        &probe_spill,
                        depth,
                        metrics.join_time.clone(),
                    )?;
                    while let Some(batch) = probe.try_next().await? {
                        files.push(&batch, config.batch_size)?;
                    }
                    drop(probe);
                    let probe_files = files.finish()?;

                    pairs.extend(build_files.into_iter().zip(probe_files).map(
                        |(build, probe)| SpilledPair {
                            build,
                            probe,
                            depth: depth + 1,
                        },
                    ));
                }
                Err(error) => return Err(error.into()),
            }

            let Some(pair) = pairs.pop() else {
                return Ok(());
            };
            build = open(&build_spill, pair.build, config.batch_size)?;
            probe = open(&probe_spill, pair.probe, config.batch_size)?;
            depth = pair.depth;
        }
    }
}

impl BuildCollector {
    async fn collect(
        &self,
        build: SendableRecordBatchStream,
        depth: usize,
        dynamic_filter: &PendingReport,
        metrics: &BuildProbeJoinMetrics,
    ) -> Result<RegularJoinLeftData, BuildError> {
        // Not marked as able to spill: `FairSpillPool` would then limit the build to an
        // equal share, and it would spill while most of the pool is free.
        let reservation =
            MemoryConsumer::new(format!("HashJoinInput[{}]", self.partition))
                .register(&self.memory_pool);

        // Builds run one after the other, so the memory used is that of the largest
        let mut build_metrics = metrics.clone();
        build_metrics.build_mem_used = Gauge::new();
        if depth > 0 {
            // These rows were counted when they were first read
            build_metrics.build_input_batches = Count::new();
            build_metrics.build_input_rows = Count::new();
        }
        let mem_used = build_metrics.build_mem_used.clone();

        let mut collect = pin!(collect_left_input(
            self.random_state.clone(),
            build,
            self.on_left.clone(),
            build_metrics,
            reservation,
            need_produce_result_in_final(self.join_type),
            1,
            dynamic_filter.accumulator.is_some(),
            Arc::clone(&self.config),
            self.null_equality,
            None,
            self.array_map_created_count.clone(),
            BuildMode::Ordinary,
            true,
        ));
        let collected = poll_fn(|cx| {
            // Count active polling time, excluding time suspended on input.
            let _timer = metrics.build_time.timer();
            collect.as_mut().poll(cx)
        })
        .await;
        metrics.build_mem_used.set_max(mem_used.value());
        Ok(collected?.into_regular_left_data()?)
    }
}

impl PendingReport {
    /// Hand the report over to the join of `left_data`. Later calls have no report
    /// left to hand over.
    fn hand_over_to_join(
        &mut self,
        left_data: RegularJoinLeftData,
        metrics: &BuildProbeJoinMetrics,
    ) -> HashJoinBuild {
        HashJoinBuild::new(
            self.partition,
            PartitionMode::Partitioned,
            OnceFut::new(async move { Ok(left_data) }),
            self.accumulator.take(),
            metrics.clone(),
        )
    }

    fn report_spilled(&mut self) {
        if let Some(accumulator) = self.accumulator.take() {
            accumulator.report_spilled_partition(self.partition);
        }
    }
}

impl Drop for PendingReport {
    fn drop(&mut self) {
        if let Some(accumulator) = &self.accumulator {
            accumulator.report_canceled_partition(self.partition);
        }
    }
}

/// The hash seed of the split at `depth`. `RepartitionExec` used seed 0, and earlier
/// splits theirs: a hash related to one of those would leave most buckets empty. Seeds
/// that differ in a few bits give related hashes of integers, so these differ in many.
fn split_seed(depth: usize) -> u64 {
    (depth as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15)
}

/// Splits the rows of one side into one spill file per bucket of the join keys.
struct Splitter {
    partitioner: BatchPartitioner,
    files: Vec<BucketFile>,
}

/// The spill file of one bucket, and rows not written to it yet
struct BucketFile {
    file: InProgressSpillFile,
    /// Of the whole input: a single batch may declare a nullable column as not null
    schema: SchemaRef,
    pending: Vec<RecordBatch>,
    pending_bytes: usize,
}

impl BucketFile {
    fn push(&mut self, rows: &RecordBatch) -> Result<()> {
        let rows = gc_view_arrays(rows)?;
        self.pending_bytes += rows.get_sliced_size()?;
        self.pending.push(rows);
        if self.pending_bytes >= WRITE_SIZE {
            self.write()?;
        }
        Ok(())
    }

    fn write(&mut self) -> Result<()> {
        if !self.pending.is_empty() {
            let rows = concat_batches(&self.schema, &self.pending)?;
            self.pending.clear();
            self.pending_bytes = 0;
            self.file.append_batch(&rows)?;
        }
        Ok(())
    }
}

impl Splitter {
    fn try_new(
        keys: &[PhysicalExprRef],
        spill_manager: &SpillManager,
        depth: usize,
        timer: Time,
    ) -> Result<Self> {
        Ok(Self {
            partitioner: BatchPartitioner::new_hash_partitioner(
                keys.to_vec(),
                NUM_BUCKETS,
                timer,
            )?
            .with_hash_seed(split_seed(depth)),
            files: (0..NUM_BUCKETS)
                .map(|_| {
                    Ok(BucketFile {
                        file: spill_manager.create_in_progress_file("hash join spill")?,
                        schema: Arc::clone(spill_manager.schema()),
                        pending: vec![],
                        pending_bytes: 0,
                    })
                })
                .collect::<Result<_>>()?,
        })
    }

    /// `batch` may hold the whole build side, so it is copied `batch_size` rows at a
    /// time.
    fn push(&mut self, batch: &RecordBatch, batch_size: usize) -> Result<()> {
        for offset in (0..batch.num_rows()).step_by(batch_size) {
            let len = batch_size.min(batch.num_rows() - offset);
            let files = &mut self.files;
            self.partitioner
                .partition(batch.slice(offset, len), |bucket, rows| {
                    files[bucket].push(&rows)
                })?;
        }
        Ok(())
    }

    fn finish(mut self) -> Result<Vec<Option<Arc<dyn SpillFile>>>> {
        let finish = |bucket: &mut BucketFile| {
            bucket.write()?;
            bucket.file.finish()
        };
        self.files.iter_mut().map(finish).collect()
    }
}

/// Reads back one file of a split. Its batches hold about [`WRITE_SIZE`] bytes, which
/// can be few rows, so they are merged up to `batch_size` rows: the buffers of many
/// tiny batches take more memory than their rows.
fn open(
    spill_manager: &SpillManager,
    file: Option<Arc<dyn SpillFile>>,
    batch_size: usize,
) -> Result<SendableRecordBatchStream> {
    let schema = Arc::clone(spill_manager.schema());
    let Some(file) = file else {
        return Ok(Box::pin(EmptyRecordBatchStream::new(schema)));
    };
    let mut input = spill_manager.read_spill_as_stream(file, None)?;
    let mut merged = LimitedBatchCoalescer::new(Arc::clone(&schema), batch_size, None);
    let stream = async_try_stream(|mut emitter| async move {
        while let Some(batch) = input.try_next().await? {
            merged.push_batch(batch)?;
            while let Some(batch) = merged.next_completed_batch() {
                emitter.emit(batch).await;
            }
        }
        merged.finish()?;
        while let Some(batch) = merged.next_completed_batch() {
            emitter.emit(batch).await;
        }
        Ok(())
    });
    Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::time::Duration;

    use arrow::array::{
        ArrayRef, Float64Array, Int32Array, Int64Array, StringArray, StringViewArray,
    };
    use arrow::compute::SortOptions;
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::util::pretty::pretty_format_batches;
    use datafusion_common::{JoinSide, assert_contains, resources_datafusion_err};
    use datafusion_execution::TaskContext;
    use datafusion_execution::config::SessionConfig;
    use datafusion_execution::memory_pool::FairSpillPool;
    use datafusion_execution::runtime_env::RuntimeEnvBuilder;
    use datafusion_expr::Operator;
    use datafusion_physical_expr::expressions::{
        BinaryExpr, Column, DynamicFilterPhysicalExpr, lit,
    };
    use datafusion_physical_expr_common::sort_expr::PhysicalSortExpr;

    use crate::common::collect;
    use crate::joins::HashJoinExec;
    use crate::joins::utils::{ColumnIndex, JoinFilter};
    use crate::metrics::{ExecutionPlanMetricsSet, MetricValue, SpillMetrics};
    use crate::repartition::RepartitionExec;
    use crate::test::TestMemoryExec;
    use crate::test::exec::MockExec;
    use crate::{ExecutionPlan, Partitioning};

    const JOIN_TYPES: [JoinType; 4] = [
        JoinType::Inner,
        JoinType::Left,
        JoinType::Right,
        JoinType::Full,
    ];

    /// `rows` rows `(key, name, id)` in batches of 100. `key` has NULLs and both
    /// zeros, and keys repeat after `distinct` rows.
    fn side(rows: usize, distinct: usize, offset: usize) -> Vec<RecordBatch> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Float64, true),
            Field::new("name", DataType::Utf8View, true),
            Field::new("id", DataType::Int32, false),
        ]));
        let ids: Vec<usize> = (0..rows).collect();
        ids.chunks(100)
            .map(|ids| {
                let key = |id: &usize| match id % distinct + offset {
                    key if key % 50 == 7 => None,
                    // Equal keys that differ in their bits
                    key if key % 50 == 0 && id.is_multiple_of(2) => Some(-0.0),
                    key if key % 50 == 0 => Some(0.0),
                    key => Some(key as f64),
                };
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(ids.iter().map(key).collect::<Float64Array>()),
                        Arc::new(StringViewArray::from_iter_values(
                            ids.iter().map(|id| {
                                format!("a name longer than a view {}", id % 3)
                            }),
                        )),
                        Arc::new(Int32Array::from_iter_values(
                            ids.iter().map(|id| *id as i32),
                        )),
                    ],
                )
                .unwrap()
            })
            .collect()
    }

    fn scan(partitions: &[Vec<RecordBatch>]) -> Arc<dyn ExecutionPlan> {
        TestMemoryExec::try_new_exec(partitions, partitions[0][0].schema(), None).unwrap()
    }

    fn join(
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
        join_type: JoinType,
        filter: Option<JoinFilter>,
        null_equality: NullEquality,
    ) -> HashJoinExec {
        let key = |index| Arc::new(Column::new(["key", "name"][index], index)) as _;
        HashJoinExec::try_new(
            left,
            right,
            vec![(key(0), key(0)), (key(1), key(1))],
            filter,
            &join_type,
            None,
            PartitionMode::Partitioned,
            null_equality,
            false,
        )
        .unwrap()
    }

    fn context(memory_limit: Option<usize>, spill: bool) -> Arc<TaskContext> {
        let mut config = SessionConfig::new().with_batch_size(64);
        config.options_mut().execution.enable_hash_join_spilling = spill;
        let mut runtime = RuntimeEnvBuilder::new();
        if let Some(limit) = memory_limit {
            runtime = runtime.with_memory_limit(limit, 1.0);
        }
        Arc::new(
            TaskContext::default()
                .with_session_config(config)
                .with_runtime(runtime.build_arc().unwrap()),
        )
    }

    fn sorted_rows(batches: &[RecordBatch]) -> Vec<String> {
        let mut rows: Vec<String> = pretty_format_batches(batches)
            .unwrap()
            .to_string()
            .lines()
            .map(String::from)
            .collect();
        rows.sort();
        rows
    }

    /// `left.id < right.id`
    fn id_filter() -> JoinFilter {
        let index = |side| ColumnIndex { index: 2, side };
        JoinFilter::new(
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("l", 0)),
                Operator::Lt,
                Arc::new(Column::new("r", 1)),
            )),
            vec![index(JoinSide::Left), index(JoinSide::Right)],
            Arc::new(Schema::new(vec![
                Field::new("l", DataType::Int32, false),
                Field::new("r", DataType::Int32, false),
            ])),
        )
    }

    fn assert_nothing_left_behind(context: &TaskContext) {
        assert_eq!(context.memory_pool().reserved(), 0);
        assert_eq!(context.runtime_env().disk_manager.used_disk_space(), 0);
    }

    fn metric(join: &HashJoinExec, name: &str) -> usize {
        let metrics = join.metrics().unwrap();
        metrics.sum_by_name(name).unwrap().as_usize()
    }

    fn spill_count(join: &HashJoinExec) -> usize {
        join.metrics().unwrap().spill_count().unwrap()
    }

    /// Spilling once, spilling pairs again, and running out of memory only when the
    /// index is built all give the in-memory result.
    #[tokio::test]
    async fn spilled_joins_match_in_memory_joins() -> Result<()> {
        let left = scan(&[side(3000, 700, 0)]);
        let right = scan(&[side(2000, 900, 300)]);
        let mut files = vec![];
        for join_type in JOIN_TYPES {
            for null_equality in [
                NullEquality::NullEqualsNothing,
                NullEquality::NullEqualsNull,
            ] {
                for filter in [None, Some(id_filter())] {
                    let run = async |limit, spill| {
                        let join = join(
                            Arc::clone(&left),
                            Arc::clone(&right),
                            join_type,
                            filter.clone(),
                            null_equality,
                        );
                        let context = context(limit, spill);
                        let batches =
                            collect(join.execute(0, Arc::clone(&context))?).await?;
                        assert_nothing_left_behind(&context);
                        Result::<_>::Ok((sorted_rows(&batches), join))
                    };
                    let (expected, in_memory) = run(None, true).await?;
                    assert_eq!(spill_count(&in_memory), 0);
                    let peak = metric(&in_memory, "build_mem_used");

                    for limit in [peak - 1, peak / 2, peak / 20] {
                        let error = run(Some(limit), false).await.err().unwrap();
                        assert_contains!(error.to_string(), "Resources exhausted");

                        let (actual, join) = run(Some(limit), true).await?;
                        let case = format!("{join_type} {null_equality:?} {limit}");
                        assert_eq!(actual, expected, "{case}");
                        assert_eq!(
                            join.metrics().unwrap().output_rows(),
                            in_memory.metrics().unwrap().output_rows(),
                            "{case}"
                        );
                        assert_eq!(metric(&join, "build_input_rows"), 3000, "{case}");
                        assert!(metric(&join, "build_mem_used") <= limit, "{case}");
                        files.push(spill_count(&join));
                    }
                }
            }
        }
        // More files than one split makes: some pairs were split again
        assert!(files.iter().all(|files| *files > 0), "{files:?}");
        assert!(
            files.iter().any(|files| *files > 2 * NUM_BUCKETS),
            "{files:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn fetch_counts_rows_of_all_pairs() -> Result<()> {
        for join_type in JOIN_TYPES {
            for fetch in [0, 1, 500, 1_000_000] {
                let run = async |limit| {
                    let join = join(
                        scan(&[side(3000, 700, 0)]),
                        scan(&[side(2000, 900, 300)]),
                        join_type,
                        None,
                        NullEquality::NullEqualsNothing,
                    )
                    .with_fetch(Some(fetch))
                    .unwrap();
                    let context = context(limit, true);
                    let batches = collect(join.execute(0, Arc::clone(&context))?).await?;
                    assert_nothing_left_behind(&context);
                    let rows = batches.iter().map(RecordBatch::num_rows).sum::<usize>();
                    Result::<_>::Ok(rows)
                };
                assert_eq!(
                    run(Some(20_000)).await?,
                    run(None).await?,
                    "{join_type} {fetch}"
                );
            }
        }
        Ok(())
    }

    /// Splitting cannot separate rows with the same key.
    #[tokio::test]
    async fn one_key_larger_than_memory_fails() {
        let left = scan(&[side(3000, 1, 1)]);
        let right = scan(&[side(100, 1, 1)]);
        let join = join(
            left,
            right,
            JoinType::Inner,
            None,
            NullEquality::NullEqualsNothing,
        );
        let context = context(Some(20_000), true);
        let stream = join.execute(0, Arc::clone(&context)).unwrap();
        let error = collect(stream).await.unwrap_err();
        assert_contains!(error.to_string(), "Resources exhausted");
        assert_nothing_left_behind(&context);
    }

    /// The join must not take an input that ran out of memory for a build side that
    /// did, and join without the rows the input never returned.
    #[tokio::test]
    async fn input_that_runs_out_of_memory_fails_the_join() {
        for join_type in JOIN_TYPES {
            let batch = side(100, 100, 0).remove(0);
            let schema = batch.schema();
            let error = resources_datafusion_err!("input failed");
            let left = MockExec::new(vec![Ok(batch), Err(error)], schema);
            let join = join(
                Arc::new(left),
                scan(&[side(2000, 900, 300)]),
                join_type,
                None,
                NullEquality::NullEqualsNothing,
            );
            let stream = join.execute(0, context(None, true)).unwrap();
            let error = collect(stream).await.unwrap_err();
            assert_contains!(error.to_string(), "input failed");
        }
    }

    #[tokio::test]
    async fn join_that_keeps_probe_order_does_not_spill() -> Result<()> {
        for join_type in JOIN_TYPES {
            let batches = side(2000, 900, 300);
            let schema = batches[0].schema();
            let order = [PhysicalSortExpr::new(
                Arc::new(Column::new("id", 2)),
                SortOptions::default(),
            )];
            let right = TestMemoryExec::try_new(&[batches], schema, None)?
                .try_with_sort_information(vec![order.into()])?;
            let join = join(
                scan(&[side(3000, 700, 0)]),
                Arc::new(TestMemoryExec::update_cache(&Arc::new(right))),
                join_type,
                None,
                NullEquality::NullEqualsNothing,
            );
            let keeps_order = join.properties().output_ordering().is_some();
            assert_eq!(
                keeps_order,
                matches!(join_type, JoinType::Inner | JoinType::Right)
            );
            let result = collect(join.execute(0, context(Some(20_000), true))?).await;
            assert_eq!(result.is_err(), keeps_order, "{join_type}");
        }
        Ok(())
    }

    /// One partition spills. The other one fits, or its stream is dropped before it is
    /// polled. Neither may leave the other waiting, or filter out its probe rows.
    #[tokio::test]
    async fn dynamic_filter_keeps_the_rows_of_spilled_partitions() -> Result<()> {
        let keys = || -> Vec<PhysicalExprRef> {
            vec![
                Arc::new(Column::new("key", 0)),
                Arc::new(Column::new("name", 1)),
            ]
        };
        let repartition = |batches: Vec<RecordBatch>| {
            let partitioning = Partitioning::Hash(keys(), 2);
            Arc::new(RepartitionExec::try_new(scan(&[batches]), partitioning).unwrap())
        };
        // Keep few of the build rows of partition 1
        let mut left = vec![];
        let mut partitioner =
            BatchPartitioner::new_hash_partitioner(keys(), 2, Time::new())?;
        for (i, batch) in side(3000, 700, 0).into_iter().enumerate() {
            partitioner.partition(batch, |partition, rows| {
                if partition == 0 || i == 0 {
                    left.push(rows);
                }
                Ok(())
            })?;
        }

        for drop_small in [false, true] {
            let run = async |memory_limit| {
                let filter = Arc::new(DynamicFilterPhysicalExpr::new(keys(), lit(true)));
                let join = join(
                    repartition(left.clone()),
                    repartition(side(2000, 900, 300)),
                    JoinType::Inner,
                    None,
                    NullEquality::NullEqualsNothing,
                )
                .set_dynamic_filter(Arc::clone(&filter))?;
                let runtime = RuntimeEnvBuilder::new()
                    .with_memory_pool(Arc::new(FairSpillPool::new(memory_limit)))
                    .build_arc()?;
                let context = context(None, true);
                let context = Arc::new(
                    TaskContext::default()
                        .with_session_config(context.session_config().clone())
                        .with_runtime(runtime),
                );
                let large = join.execute(0, Arc::clone(&context))?;
                let small = join.execute(1, Arc::clone(&context))?;
                let mut rows = if drop_small {
                    drop(small);
                    collect(large).await?
                } else {
                    let (large, small) = tokio::join!(collect(large), collect(small));
                    [large?, small?].concat()
                };
                rows.retain(|batch| batch.num_rows() > 0);
                let spills = [0, 1].map(|partition| {
                    let metrics = join.metrics().unwrap();
                    let of_partition = metrics
                        .iter()
                        .filter(|metric| metric.partition() == Some(partition))
                        .find(|metric| {
                            matches!(metric.value(), MetricValue::SpillCount(_))
                        });
                    of_partition.unwrap().value().as_usize() > 0
                });
                let filter = filter.current()?.to_string();
                Result::<_>::Ok((sorted_rows(&rows), spills, filter))
            };
            let run = async |memory_limit| {
                // Fail instead of hanging if a partition waits forever
                tokio::time::timeout(Duration::from_secs(30), run(memory_limit))
                    .await
                    .unwrap()
            };
            let (expected, spills, filter) = run(usize::MAX).await?;
            assert_eq!(spills, [false, false]);
            assert_ne!(filter, "true");

            let (actual, spills, filter) = run(200_000).await?;
            assert_eq!(spills, [true, false]);
            assert_eq!(filter, "true");
            assert_eq!(actual, expected);
        }
        Ok(())
    }

    /// Idle consumers shrink the fair share of a build, but it may use the memory they
    /// leave free.
    #[tokio::test]
    async fn build_larger_than_its_fair_share_does_not_spill() -> Result<()> {
        let run = async |pool: Arc<dyn MemoryPool>| {
            let _idle: Vec<_> = (0..9)
                .map(|i| {
                    MemoryConsumer::new(format!("idle {i}"))
                        .with_can_spill(true)
                        .register(&pool)
                })
                .collect();
            let join = join(
                scan(&[side(3000, 700, 0)]),
                scan(&[side(2000, 900, 300)]),
                JoinType::Inner,
                None,
                NullEquality::NullEqualsNothing,
            );
            let runtime = RuntimeEnvBuilder::new()
                .with_memory_pool(pool)
                .build_arc()?;
            let context = context(None, true);
            let context = Arc::new(
                TaskContext::default()
                    .with_session_config(context.session_config().clone())
                    .with_runtime(runtime),
            );
            let rows = collect(join.execute(0, Arc::clone(&context))?).await?;
            assert_nothing_left_behind(&context);
            let build_mem_used = metric(&join, "build_mem_used");
            Result::<_>::Ok((sorted_rows(&rows), spill_count(&join), build_mem_used))
        };
        let (expected, spills, mem_used) =
            run(Arc::new(FairSpillPool::new(usize::MAX))).await?;
        assert_eq!(spills, 0);

        // The build fits, but is five times its share of a tenth
        let (actual, spills, _) = run(Arc::new(FairSpillPool::new(2 * mem_used))).await?;
        assert_eq!(spills, 0);
        assert_eq!(actual, expected);

        let (actual, spills, _) = run(Arc::new(FairSpillPool::new(mem_used / 2))).await?;
        assert!(spills > 0);
        assert_eq!(actual, expected);
        Ok(())
    }

    #[tokio::test]
    async fn dropped_stream_leaves_nothing_behind() -> Result<()> {
        let join = join(
            scan(&[side(3000, 700, 0)]),
            scan(&[side(2000, 900, 300)]),
            JoinType::Full,
            None,
            NullEquality::NullEqualsNothing,
        );
        let context = context(Some(20_000), true);
        let mut stream = join.execute(0, Arc::clone(&context))?;
        assert!(stream.try_next().await?.is_some());
        assert!(context.runtime_env().disk_manager.used_disk_space() > 0);
        drop(stream);
        // Reader tasks release their file when they next run
        for _ in 0..100 {
            if context.runtime_env().disk_manager.used_disk_space() == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_nothing_left_behind(&context);
        Ok(())
    }

    /// Every split must spread the rows of one bucket of the split before it.
    #[test]
    fn every_split_fills_all_buckets() -> Result<()> {
        let ids = 0..400_000_i64;
        let ints = Int64Array::from_iter_values(ids.clone());
        let strings = StringArray::from_iter_values(ids.map(|id| format!("key-{id}")));
        let ints = Arc::new(ints) as ArrayRef;
        let strings = Arc::new(strings) as ArrayRef;
        for keys in [
            vec![("a", Arc::clone(&ints))],
            vec![("a", Arc::clone(&strings))],
            vec![("a", ints), ("b", strings)],
        ] {
            for partitions in [4, 7, 12] {
                let mut rows = RecordBatch::try_from_iter(keys.clone())?;
                let splits = (0..3).map(|depth| (split_seed(depth), NUM_BUCKETS));
                for (seed, buckets) in std::iter::once((0, partitions)).chain(splits) {
                    let exprs = (keys.iter().enumerate())
                        .map(|(i, (name, _))| Arc::new(Column::new(name, i)) as _)
                        .collect();
                    let mut sizes = vec![0; buckets];
                    let mut largest = rows.slice(0, 0);
                    BatchPartitioner::new_hash_partitioner(exprs, buckets, Time::new())?
                        .with_hash_seed(seed)
                        .partition(rows.clone(), |bucket, rows| {
                            sizes[bucket] = rows.num_rows();
                            if rows.num_rows() > largest.num_rows() {
                                largest = rows;
                            }
                            Ok(())
                        })?;
                    let even = rows.num_rows() / buckets;
                    assert!(
                        sizes
                            .iter()
                            .all(|size| (even / 3..=even * 3).contains(size)),
                        "{partitions} partitions, seed {seed}: {sizes:?}"
                    );
                    rows = largest;
                }
            }
        }
        Ok(())
    }

    /// The branches of a union can declare a column as nullable or not.
    #[tokio::test]
    async fn split_batches_may_differ_in_nullability() -> Result<()> {
        let batch = |nullable, keys: Vec<Option<i32>>| {
            let field = Field::new("key", DataType::Int32, nullable);
            let keys = Arc::new(Int32Array::from(keys));
            RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![keys])
        };
        let batches = [
            batch(false, vec![Some(1)])?,
            batch(true, vec![None, Some(1)])?,
        ];
        let metrics = SpillMetrics::new(&ExecutionPlanMetricsSet::new(), 0);
        let runtime = context(None, true).runtime_env();
        let spill = SpillManager::new(runtime, metrics, batches[1].schema());

        // Send all rows to one bucket
        let key = lit(1);
        let mut splitter = Splitter::try_new(&[key], &spill, 0, Time::new())?;
        for batch in &batches {
            splitter.push(batch, 100)?;
        }
        let mut rows = vec![];
        for file in splitter.finish()? {
            rows.extend(collect(open(&spill, file, 100)?).await?);
        }
        assert_eq!(sorted_rows(&rows), sorted_rows(&batches));
        Ok(())
    }
}
