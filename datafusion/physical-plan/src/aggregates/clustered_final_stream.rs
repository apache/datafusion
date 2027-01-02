// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Final aggregate stream for partial-state input with group-clustering
//! guarantees.

use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use datafusion_common::{DataFusionError, Result, internal_err};
use datafusion_execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion_execution::{TaskContext, TryEmitter, async_try_stream};
use futures::stream::StreamExt;

use super::aggregate_hash_table::{
    ClusteredAggregateTable, ClusteredAggregateTableMetrics, FinalMarker,
};
use super::order::GroupClusteringMode;
use super::spill::AggregateSpill;
use super::{AggregateExec, incoming_state_batch_reservation_bytes};
use crate::SendableRecordBatchStream;
use crate::aggregates::AggregateMode;
use crate::metrics::{BaselineMetrics, RecordOutput, SpillMetrics};
use crate::stream::RecordBatchStreamAdapter;

/// Final aggregate stream for [`GroupClusteringMode::Partial`] and
/// [`GroupClusteringMode::Full`].
///
/// See comments at [`super::clustered_partial_stream::ClusteredPartialAggregateStream`] for details.
///
/// # Spilling
///
/// This section is only for implementation notes, for background, see [`super::clustered_partial_stream::ClusteredPartialAggregateStream`]
///
/// For partial group clustering, spilling works as follows:
///
/// - Reserve the table footprint plus one `u32` sort index per buffered group. The
///   extra index array is used in later sorting before spilling.
/// - On memory pressure, materialize all group states into one batch.
/// - Use [`IncrementalSortIterator`](crate::sorts::IncrementalSortIterator) to compute the full-batch index, then
///   materialize and write one sorted slice at a time. The original batch and
///   full index remain live until the run is written.
/// - After input ends, merge the sorted runs and replay them through a fully
///   ordered final aggregate stream.
pub(crate) struct ClusteredFinalAggregateStream {
    reservation: MemoryReservation,
    context: ClusteredFinalAggregateContext,
    stage: ExecutionStage,
}

/// Execution stages described in [`ClusteredFinalAggregateStream::into_stream`].
enum ExecutionStage {
    Aggregating(Aggregating),
    Outputting(Outputting),
    MergingSpills(SendableRecordBatchStream),
}

/// Replay passes in a row that may end without merging a row or shrinking a
/// batch. Memory can still free up between passes, when the merge drops its
/// buffers or another consumer finishes.
const MAX_STALLED_REPLAY_PASSES: usize = 8;

/// Monotonic progress tracker for spill-replay passes.
///
/// A replay pass makes forward progress whenever it strictly reduces the
/// lexicographic pair `(spilled_rows, max_record_batch_memory)` — either by
/// emitting/merging groups (`spilled_rows < input_rows`) or by splitting
/// multi-row batches smaller (`max_record_batch_memory < prev_max_batch_memory`).
pub(super) struct ReplayProgress {
    prev_max_batch_memory: usize,
    stalled_passes: usize,
    input_rows: usize,
    last_oom: Option<DataFusionError>,
}

impl ReplayProgress {
    pub(super) fn new(prev_max_batch_memory: usize, stalled_passes: usize) -> Self {
        Self {
            prev_max_batch_memory,
            stalled_passes,
            input_rows: 0,
            last_oom: None,
        }
    }
}

struct Aggregating {
    input: SendableRecordBatchStream,
    table: ClusteredAggregateTable<FinalMarker>,
    /// None when temporary files are disabled or for non-replay full clustering.
    spill_context: Option<Box<AggregateSpill>>,
    /// Present only when this stream is replaying runs from [`AggregateSpill`].
    replay_progress: Option<ReplayProgress>,
}

struct Outputting {
    /// Materialized final results, emitted in slices of `batch_size` rows.
    batch: RecordBatch,
    /// Aggregation stage to resume after output; `None` after EOF.
    resume: Option<Aggregating>,
}

/// Immutable execution context shared by aggregation and output emission.
struct ClusteredFinalAggregateContext {
    schema: SchemaRef,
    batch_size: usize,
    baseline_metrics: BaselineMetrics,
}

impl ClusteredFinalAggregateStream {
    pub fn new(
        agg: &AggregateExec,
        context: &Arc<TaskContext>,
        partition: usize,
    ) -> Result<Self> {
        debug_assert!(matches!(
            agg.mode,
            AggregateMode::Final | AggregateMode::FinalPartitioned
        ));
        debug_assert_ne!(agg.group_clustering_mode, GroupClusteringMode::None);

        let input = agg.input.execute(partition, Arc::clone(context))?;
        Self::new_with_input(agg, context, partition, input, &agg.group_clustering_mode)
    }

    pub(in crate::aggregates) fn new_with_input(
        agg: &AggregateExec,
        context: &Arc<TaskContext>,
        partition: usize,
        input: SendableRecordBatchStream,
        group_clustering_mode: &GroupClusteringMode,
    ) -> Result<Self> {
        let baseline_metrics = BaselineMetrics::new(&agg.metrics, partition);
        let metrics = ClusteredAggregateTableMetrics::new(agg, partition);
        let spill_metrics = SpillMetrics::new(&agg.metrics, partition);
        let reservation =
            MemoryConsumer::new(format!("ClusteredFinalAggregateStream[{partition}]"))
                // HACK: Full group clustering uses a non-spilling execution
                // path. There is a known race
                // condition bug, and we set it to spillable to let it have larger
                // memory budget to suppress the bug.
                // Bug issue: https://github.com/apache/datafusion/issues/17334
                .with_can_spill(true)
                .register(context.memory_pool());
        Self::new_with_input_and_metrics(
            agg,
            context,
            partition,
            input,
            group_clustering_mode,
            baseline_metrics,
            metrics,
            Some(spill_metrics),
            reservation,
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "keeps replay metric reuse explicit"
    )]
    /// Builds the stream with the reservation of its logical aggregate operator.
    /// Replay callers pass a sibling of the reservation used by the merge input,
    /// keeping both components under one memory-consumer registration.
    pub(in crate::aggregates) fn new_with_input_and_metrics(
        agg: &AggregateExec,
        context: &Arc<TaskContext>,
        partition: usize,
        input: SendableRecordBatchStream,
        group_clustering_mode: &GroupClusteringMode,
        baseline_metrics: BaselineMetrics,
        metrics: ClusteredAggregateTableMetrics,
        spill_metrics: Option<SpillMetrics>,
        reservation: MemoryReservation,
    ) -> Result<Self> {
        debug_assert!(matches!(
            agg.mode,
            AggregateMode::Final | AggregateMode::FinalPartitioned
        ));
        debug_assert_ne!(*group_clustering_mode, GroupClusteringMode::None);

        let input_schema = input.schema();
        let batch_size = context.session_config().batch_size();

        let can_spill = matches!(group_clustering_mode, GroupClusteringMode::Partial(_))
            && context.runtime_env().disk_manager.tmp_files_enabled();
        let spill_context = if can_spill {
            let Some(spill_metrics) = spill_metrics else {
                return internal_err!(
                    "Spillable clustered final stream requires metrics"
                );
            };
            Some(Box::new(AggregateSpill::try_new(
                "ClusteredFinalAggregateSpill",
                agg,
                context,
                partition,
                batch_size,
                group_clustering_mode,
                &input_schema,
                spill_metrics,
            )?))
        } else {
            None
        };

        Self::build(
            agg,
            context,
            input,
            group_clustering_mode,
            baseline_metrics,
            metrics,
            spill_context,
            None,
            reservation,
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "keeps replay context and progress state explicit"
    )]
    /// Builds a replay stream over merged spill runs with a spill context so
    /// refused incoming state batches can spill instead of failing under memory
    /// contention from sibling partitions.
    pub(in crate::aggregates) fn new_for_replay(
        agg: &AggregateExec,
        context: &Arc<TaskContext>,
        input: SendableRecordBatchStream,
        baseline_metrics: BaselineMetrics,
        metrics: ClusteredAggregateTableMetrics,
        spill_context: Option<Box<AggregateSpill>>,
        replay_progress: ReplayProgress,
        reservation: MemoryReservation,
    ) -> Result<Self> {
        Self::build(
            agg,
            context,
            input,
            &GroupClusteringMode::Full,
            baseline_metrics,
            metrics,
            spill_context,
            Some(replay_progress),
            reservation,
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "shared constructor for direct and replay streams"
    )]
    fn build(
        agg: &AggregateExec,
        context: &Arc<TaskContext>,
        input: SendableRecordBatchStream,
        group_clustering_mode: &GroupClusteringMode,
        baseline_metrics: BaselineMetrics,
        metrics: ClusteredAggregateTableMetrics,
        spill_context: Option<Box<AggregateSpill>>,
        replay_progress: Option<ReplayProgress>,
        reservation: MemoryReservation,
    ) -> Result<Self> {
        debug_assert!(matches!(
            agg.mode,
            AggregateMode::Final | AggregateMode::FinalPartitioned
        ));
        debug_assert_ne!(*group_clustering_mode, GroupClusteringMode::None);

        let schema = Arc::clone(&agg.schema);
        let input_schema = input.schema();
        let batch_size = context.session_config().batch_size();

        let table = ClusteredAggregateTable::<FinalMarker>::new_with_group_clustering(
            agg,
            &input_schema,
            Arc::clone(&schema),
            group_clustering_mode,
            metrics,
        )?;

        // Reserve memory for the initial hash table. that we hold for the lifetime of the stream.
        match reservation.try_grow(table.memory_size()) {
            // Replay reserves the table again with its first batch, where a
            // refusal spills and retries.
            Err(DataFusionError::ResourcesExhausted(_)) if replay_progress.is_some() => {}
            result => result?,
        }

        Ok(Self {
            reservation,
            context: ClusteredFinalAggregateContext {
                schema,
                batch_size,
                baseline_metrics,
            },
            stage: ExecutionStage::Aggregating(Aggregating {
                input,
                table,
                spill_context,
                replay_progress,
            }),
        })
    }

    /// Entry point for the clustered final aggregate execution stages.
    ///
    /// See [`ClusteredFinalAggregateStream`] for high-level ideas.
    ///
    /// # Stage transition graph:
    ///
    /// ```text
    ///                  +----[2]----+                +----[5]----+
    ///                  |           |                |           |
    ///                  v           |                v           |
    ///              +-------------------+         +------------------+
    ///              |                   |         |                  |
    /// (start)-[1]->|    Aggregating    |---[3]-->|    Outputting    |
    ///              |                   |<--[6]---|                  |
    ///              +-------------------+         +------------------+
    ///                        |     |                      |
    ///                       [8]    +------[4]-----+      [7]
    ///                        |                    |       |
    ///                        v                    v       v
    ///              +-------------------+         +------------------+
    ///              |                   |         |                  |
    ///         +--->|   MergingSpills   |---[10-->|      Done        |-[11]->(end)
    ///         |    |                   |         |                  |
    ///         |    +-------------------+         +------------------+
    ///         |              |
    ///         +-----[9]------+
    /// ```
    ///
    /// ## Stages
    ///
    /// - [`Aggregating`]: Aggregate input batches.
    /// - [`Outputting`]: Handle materialzing all aggregated input.
    /// - [`ExecutionStage::MergingSpills`]: If OOM and spilled before, use this
    ///   stage to finish execution.
    ///
    /// ### Incremental output
    ///
    /// See the [clustered partial aggregate notes] for details.
    ///
    /// [clustered partial aggregate notes]: super::clustered_partial_stream::ClusteredPartialAggregateStream::into_stream
    ///
    /// ## Transition Edges
    ///
    /// 1. Start.
    /// 2. Merge one input batch:
    ///    - If memory fits and no groups are complete, continue reading input.
    ///    - If OOM with a spill context, spill.
    ///    - If OOM without one, emit the completed groups (edge 3), or return
    ///      the error when no group is complete.
    /// 3. Prepare output:
    ///    - Before any spill, a prefix of groups is complete: materialize the
    ///      entire prefix once, retaining the input and active groups to resume
    ///      aggregation.
    ///    - At EOF without spills, materialize all remaining results and prepare
    ///      to output.
    /// 4. Input was exhausted, directly end.
    /// 5. Incremental output at `batch_size`
    /// 6. The batch was fully emitted and retained aggregation can resume.
    /// 7. The output batch was fully emitted.
    /// 8. Input was exhausted after spilling.
    /// 9. Incremental output during reading spill and finalizing results.
    /// 10. The merged spill input was fully aggregated and emitted.
    /// 11. End.
    pub(crate) fn into_stream(self) -> SendableRecordBatchStream {
        let Self {
            reservation,
            context,
            stage,
        } = self;
        let schema = Arc::clone(&context.schema);
        let stream = async_try_stream(|mut emitter| async move {
            let mut stage = Some(stage);
            while let Some(current_stage) = stage {
                stage = match current_stage {
                    ExecutionStage::Aggregating(aggregating) => {
                        aggregating.handle_stage(&context, &reservation).await?
                    }
                    ExecutionStage::Outputting(outputting) => {
                        outputting
                            .handle_stage(&context, &reservation, &mut emitter)
                            .await?
                    }
                    ExecutionStage::MergingSpills(mut stream) => {
                        // Replayed batches own their buffers, so each one is
                        // recorded as it is emitted.
                        while let Some(batch) = stream.next().await.transpose()? {
                            emitter
                                .emit(batch.record_output(&context.baseline_metrics))
                                .await;
                        }
                        None
                    }
                };
            }
            Ok(())
        });
        Box::pin(RecordBatchStreamAdapter::new(schema, stream))
    }
}

impl Aggregating {
    /// Reserve the table footprint and, when spilling requires sorting,
    /// one sort index per group.
    ///
    /// Replay streams receive already-sorted runs under [`GroupClusteringMode::Full`]
    /// and append sorted slices without sorting, so they do not reserve sort-index
    /// headroom.
    fn reservation_size(&self) -> usize {
        let table_size = self.table.memory_size();
        if self.spill_context.is_some() && self.replay_progress.is_none() {
            // See `ClusteredFinalAggregateStream` for the spill memory estimate.
            table_size
                .saturating_add(self.table.num_groups().saturating_mul(size_of::<u32>()))
        } else {
            table_size
        }
    }

    fn spill_batch(
        spill_context: &mut AggregateSpill,
        is_replay: bool,
        batch: Option<RecordBatch>,
    ) -> Result<()> {
        if is_replay {
            spill_context.append_sorted_spill(batch)
        } else {
            spill_context.sort_and_spill(batch)
        }
    }

    fn resize_after_spill(
        reservation: &MemoryReservation,
        table_size: usize,
        is_replay: bool,
    ) -> Result<()> {
        match reservation.try_resize(table_size) {
            // Replay can skip its initial table reservation in `build()` and
            // later spill with `reservation.size() < table_size`, making this
            // resize a growth. Ignore refusal and retry on the next batch.
            Err(DataFusionError::ResourcesExhausted(_)) if is_replay => Ok(()),
            result => result.map_err(|e| {
                e.context("Decreasing allocation after spilling should succeed")
            }),
        }
    }

    /// Merges partial states until final results are ready or spill replay begins.
    async fn handle_stage(
        mut self,
        context: &ClusteredFinalAggregateContext,
        reservation: &MemoryReservation,
    ) -> Result<Option<ExecutionStage>> {
        let elapsed_compute = context.baseline_metrics.elapsed_compute();

        while let Some(batch) = self.input.next().await.transpose()? {
            let timer = elapsed_compute.timer();
            if let Some(replay) = self.replay_progress.as_mut() {
                replay.input_rows = replay.input_rows.saturating_add(batch.num_rows());
            }
            let batch_memory = incoming_state_batch_reservation_bytes(&batch);
            let admission = if batch_memory > 0 {
                reservation.try_grow(batch_memory)
            } else {
                Ok(())
            };
            match admission {
                Ok(()) => {}
                Err(e @ DataFusionError::ResourcesExhausted(_)) => {
                    let Some(spill_context) = self.spill_context.as_mut() else {
                        return Err(e);
                    };
                    let is_replay = self.replay_progress.is_some();
                    if let Some(replay) = self.replay_progress.as_mut() {
                        replay.last_oom = Some(e);
                    }
                    if !self.table.is_empty() {
                        Self::spill_batch(
                            spill_context,
                            is_replay,
                            self.table.take_state_batch()?,
                        )?;
                        Self::resize_after_spill(
                            reservation,
                            self.table.memory_size(),
                            is_replay,
                        )?;
                    }
                    if let Err(retry_err) = reservation.try_grow(batch_memory) {
                        // The batch itself cannot fit into the pool even with an empty table.
                        // Spill the incoming state batch directly so execution can proceed via
                        // spill replay. During replay, shrink the target batch bytes for
                        // multi-row batches so the next pass can split them smaller.
                        if let Some(replay) = self.replay_progress.as_mut() {
                            if batch.num_rows() > 1 {
                                spill_context.shrink_batch_target_bytes(batch_memory);
                            }
                            replay.last_oom = Some(retry_err);
                        }
                        Self::spill_batch(spill_context, is_replay, Some(batch))?;
                        continue;
                    }
                }
                Err(e) => return Err(e),
            }
            self.table.aggregate_batch(&batch)?;

            // Replace the input-batch reservation with the table footprint before
            // taking completed groups, as the partial stream does. A table growth
            // refusal can still be resolved by emitting completed groups.
            let oom = match reservation.try_resize(self.reservation_size()) {
                Ok(()) => None,
                Err(oom @ DataFusionError::ResourcesExhausted(_)) => {
                    match self.spill_context.as_mut() {
                        None => Some(oom),
                        // In replay (full group clustering) before any re-spill, prefer
                        // emitting completed groups over spilling them back to disk.
                        Some(spill_context)
                            if self.replay_progress.is_some()
                                && !spill_context.has_spills() =>
                        {
                            Some(oom)
                        }
                        Some(spill_context) => {
                            if self.table.is_empty() {
                                return Err(oom);
                            }
                            let is_replay = self.replay_progress.is_some();
                            if let Some(replay) = self.replay_progress.as_mut() {
                                replay.last_oom = Some(oom);
                            }
                            Self::spill_batch(
                                spill_context,
                                is_replay,
                                self.table.take_state_batch()?,
                            )?;
                            Self::resize_after_spill(
                                reservation,
                                self.table.memory_size(),
                                is_replay,
                            )?;
                            continue;
                        }
                    }
                }
                Err(e) => return Err(e),
            };

            if let Some(spill_context) =
                self.spill_context.as_mut().filter(|s| s.has_spills())
            {
                // Spilled groups may recur, so all remaining states must go
                // through replay before any more final results can be emitted.
                if self.replay_progress.is_some() && self.table.num_groups() > 1 {
                    // Hold one group, as when emitting: `memory_size` runs per batch
                    // and its cost grows with the states in the table.
                    spill_context.append_sorted_spill(self.table.take_state_batch()?)?;
                    Self::resize_after_spill(
                        reservation,
                        self.table.memory_size(),
                        true,
                    )?;
                }
                continue;
            }
            let Some(batch) = self.table.take_completed_result_batch()? else {
                match oom {
                    Some(oom) => {
                        if let Some(spill_context) = self.spill_context.as_mut()
                            && self.replay_progress.is_some()
                            && !self.table.is_empty()
                        {
                            if let Some(replay) = self.replay_progress.as_mut() {
                                replay.last_oom = Some(oom);
                            }
                            spill_context
                                .append_sorted_spill(self.table.take_state_batch()?)?;
                            Self::resize_after_spill(
                                reservation,
                                self.table.memory_size(),
                                true,
                            )?;
                            continue;
                        }
                        return Err(oom);
                    }
                    None => continue,
                }
            };
            if oom.is_some() {
                // Release the capacity the table grew for this batch so that
                // reserving the remaining groups can succeed.
                self.table.shrink_to_fit();
                if self.replay_progress.is_some()
                    && let Err(table_oom) =
                        reservation.try_resize(self.reservation_size())
                {
                    if let Some(spill_context) = self.spill_context.as_mut()
                        && !self.table.is_empty()
                    {
                        if let Some(replay) = self.replay_progress.as_mut() {
                            replay.last_oom = Some(table_oom);
                        }
                        spill_context
                            .append_sorted_spill(self.table.take_state_batch()?)?;
                        Self::resize_after_spill(
                            reservation,
                            self.table.memory_size(),
                            true,
                        )?;
                    } else {
                        return Err(table_oom);
                    }
                }
            }
            timer.done();
            return Ok(Some(ExecutionStage::Outputting(Outputting {
                batch,
                resume: Some(self),
            })));
        }

        // Release upstream resources before materializing output or replaying spills.
        drop(self.input);
        let mut timer = elapsed_compute.timer();
        if let Some(mut spill_context) = self.spill_context.filter(|s| s.has_spills()) {
            let is_replay = self.replay_progress.is_some();
            Self::spill_batch(
                &mut spill_context,
                is_replay,
                self.table.take_state_batch()?,
            )?;
            spill_context.finish_sorted_spill()?;
            let metrics = self.table.metrics();
            drop(self.table);
            reservation.try_resize(0)?;
            let next_stalled_passes = if let Some(replay) = self.replay_progress {
                let made_progress = spill_context.spilled_rows() < replay.input_rows
                    || spill_context.max_record_batch_memory()
                        < replay.prev_max_batch_memory;
                if made_progress {
                    0
                } else {
                    let next_stalled = replay.stalled_passes + 1;
                    if next_stalled > MAX_STALLED_REPLAY_PASSES {
                        return Err(replay.last_oom.unwrap_or_else(|| {
                            DataFusionError::ResourcesExhausted(
                                "Aggregate spill replay could not make progress under memory limit"
                                    .to_string(),
                            )
                        }));
                    }
                    timer.done();
                    tokio::task::yield_now().await;
                    timer = elapsed_compute.timer();
                    next_stalled
                }
            } else {
                0
            };
            // The outer ObservedStream counts output; replay only shares compute time.
            let stream = (*spill_context).into_replay_stream_with_state(
                &context.baseline_metrics.intermediate(),
                metrics,
                reservation.new_empty(),
                next_stalled_passes,
            )?;
            timer.done();
            return Ok(Some(ExecutionStage::MergingSpills(stream)));
        }

        self.table.input_done();
        let output = self.table.take_completed_result_batch()?;
        drop(self.table);
        timer.done();
        let Some(batch) = output else {
            reservation.try_resize(0)?;
            return Ok(None);
        };
        Ok(Some(ExecutionStage::Outputting(Outputting {
            batch,
            resume: None,
        })))
    }
}

impl Outputting {
    /// Emits slices of one materialized batch without touching the aggregate table.
    async fn handle_stage(
        self,
        context: &ClusteredFinalAggregateContext,
        reservation: &MemoryReservation,
        emitter: &mut TryEmitter<RecordBatch, DataFusionError>,
    ) -> Result<Option<ExecutionStage>> {
        let Self { mut batch, resume } = self;
        let elapsed_compute = context.baseline_metrics.elapsed_compute();
        let mut timer = elapsed_compute.timer();
        // The slices below share this batch's buffers: record rows and bytes
        // once here, and count each emitted slice in `output_batches`.
        context.baseline_metrics.record_output_bytes(&batch);
        let (table_memory, is_replay, next_stage) = match resume {
            Some(aggregating) => (
                aggregating.reservation_size(),
                aggregating.replay_progress.is_some(),
                Some(ExecutionStage::Aggregating(aggregating)),
            ),
            None => (0, false, None),
        };
        let batch_memory = batch.get_array_memory_size();
        match reservation.try_resize(table_memory + batch_memory) {
            Ok(()) => {}
            Err(DataFusionError::ResourcesExhausted(_)) => {
                // If we cannot hold the batch while slicing, hand it off whole.
                match reservation.try_resize(table_memory) {
                    // Replay can skip its initial table reservation in `build()`,
                    // making this resize a growth. The table was just spilled, so
                    // only an empty table stays unreserved until the next batch.
                    Err(DataFusionError::ResourcesExhausted(_)) if is_replay => {}
                    result => result?,
                }
                timer.done();
                context.baseline_metrics.record_output_batch();
                emitter.emit(batch).await;
                return Ok(next_stage);
            }
            Err(e) => return Err(e),
        }

        while batch.num_rows() > context.batch_size {
            let output = batch.slice(0, context.batch_size);
            batch =
                batch.slice(context.batch_size, batch.num_rows() - context.batch_size);
            timer.done();
            context.baseline_metrics.record_output_batch();
            emitter.emit(output).await;
            timer = elapsed_compute.timer();
        }

        // The final slice transfers ownership of the buffers to the consumer.
        reservation.try_shrink(batch_memory)?;
        timer.done();
        context.baseline_metrics.record_output_batch();
        emitter.emit(batch).await;
        Ok(next_stage)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ExecutionPlan;
    use crate::aggregates::GroupClusteringMode;
    use crate::aggregates::PhysicalGroupBy;
    use crate::aggregates::clustered_test_util::{
        assert_completed_groups_emitted_under_limit, assert_output_unchanged_under_limit,
        assert_resources_exhausted_under_limit, distinct_key_batches, full_batches,
        held_memory, single_key_batches, sum_over_sorted_input,
    };
    use crate::common::collect;
    use crate::test::TestMemoryExec;
    use arrow::array::{ArrayRef, Int64Array, StringArray, StringViewArray};
    use arrow::compute::concat_batches;
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion_common::resources_err;
    use datafusion_execution::config::SessionConfig;
    use datafusion_execution::memory_pool::{GreedyMemoryPool, MemoryPool};
    use datafusion_execution::runtime_env::RuntimeEnvBuilder;
    use datafusion_functions_aggregate::{min_max::min_udaf, sum::sum_udaf};
    use datafusion_physical_expr::PhysicalSortExpr;
    use datafusion_physical_expr::aggregate::AggregateExprBuilder;
    use datafusion_physical_expr::expressions::col;
    use datafusion_physical_expr_common::sort_expr::LexOrdering;
    use futures::channel::mpsc;
    use futures::{FutureExt, TryStreamExt};
    use std::collections::BTreeMap;
    use std::fmt::{Display, Formatter};
    use std::ops::Range;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Clone, Copy)]
    enum Finish {
        Collect,
        DropDuringMerge,
        DropDuringReplay,
        InputError,
    }

    #[tokio::test]
    async fn spill_replay_with_another_ordered_partition() -> Result<()> {
        for input_batches in [28, 36, 55, 63] {
            run_shared_pool_case(input_batches, 600 * 1024, Finish::Collect).await?;
        }
        // The same input also produces the reference results without spilling.
        run_shared_pool_case(63, 10 * 1024 * 1024, Finish::Collect).await
    }

    #[tokio::test]
    async fn spill_replay_releases_memory_on_drop() -> Result<()> {
        run_shared_pool_case(36, 600 * 1024, Finish::DropDuringMerge).await?;
        run_shared_pool_case(36, 600 * 1024, Finish::DropDuringReplay).await
    }

    #[tokio::test]
    async fn ordered_spill_releases_memory_on_input_error() -> Result<()> {
        run_shared_pool_case(36, 600 * 1024, Finish::InputError).await
    }

    async fn run_shared_pool_case(
        input_batches: i64,
        limit: usize,
        finish: Finish,
    ) -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
            Field::new("s", DataType::Utf8View, false),
        ]));
        let groups = PhysicalGroupBy::new_single(vec![
            (col("a", &schema)?, "a".into()),
            (col("b", &schema)?, "b".into()),
        ]);
        let expressions = vec![
            Arc::new(
                AggregateExprBuilder::new(sum_udaf(), vec![col("v", &schema)?])
                    .schema(Arc::clone(&schema))
                    .alias("sum")
                    .build()?,
            ),
            Arc::new(
                AggregateExprBuilder::new(min_udaf(), vec![col("s", &schema)?])
                    .schema(Arc::clone(&schema))
                    .alias("min")
                    .build()?,
            ),
        ];
        let empty = TestMemoryExec::try_new_exec(&[vec![]], Arc::clone(&schema), None)?;
        let partial = AggregateExec::try_new(
            AggregateMode::Partial,
            groups.clone(),
            expressions.clone(),
            vec![None; 2],
            empty,
            Arc::clone(&schema),
        )?;
        let partial_schema = partial.schema();
        let ordering =
            LexOrdering::new([PhysicalSortExpr::new_default(col("a", &partial_schema)?)])
                .unwrap();
        let input = TestMemoryExec::try_new(
            &[vec![], vec![]],
            Arc::clone(&partial_schema),
            None,
        )?
        .try_with_sort_information(vec![ordering])?;
        let aggregate = AggregateExec::try_new(
            AggregateMode::FinalPartitioned,
            groups.as_final(),
            expressions,
            vec![None; 2],
            Arc::new(TestMemoryExec::update_cache(&Arc::new(input))),
            schema,
        )?;
        assert_eq!(
            aggregate.group_clustering_mode(),
            &GroupClusteringMode::Partial(vec![0])
        );

        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(limit));
        let context = Arc::new(
            TaskContext::default()
                .with_session_config(SessionConfig::new().with_batch_size(128))
                .with_runtime(
                    RuntimeEnvBuilder::new()
                        .with_max_spill_merge_fan_in(2)
                        .with_memory_pool(Arc::clone(&pool))
                        .build_arc()?,
                ),
        );
        let new_stream = |partition| -> Result<_> {
            let (sender, receiver) = mpsc::unbounded();
            let input = Box::pin(RecordBatchStreamAdapter::new(
                Arc::clone(&partial_schema),
                receiver,
            ));
            let stream = ClusteredFinalAggregateStream::new_with_input(
                &aggregate,
                &context,
                partition,
                input,
                &aggregate.group_clustering_mode,
            )?;
            Ok((sender, stream.into_stream()))
        };
        let mut expected = BTreeMap::new();
        let mut make_batch = |partition: i64, start: i64| {
            for value in start..start + 128 {
                let entry = expected
                    .entry((
                        partition,
                        if partition == 0 && value % 128 == 0 {
                            0
                        } else {
                            value
                        },
                    ))
                    .or_insert_with(|| (0, (value % 2).to_string()));
                entry.0 += value * 2;
            }
            RecordBatch::try_new(
                Arc::clone(&partial_schema),
                vec![
                    Arc::new(Int64Array::from(vec![partition; 128])),
                    Arc::new(Int64Array::from_iter_values((start..start + 128).map(
                        |value| {
                            if partition == 0 && value % 128 == 0 {
                                0
                            } else {
                                value
                            }
                        },
                    ))),
                    Arc::new(Int64Array::from_iter_values(
                        (start..start + 128).map(|v| v * 2),
                    )),
                    Arc::new(StringViewArray::from_iter_values(
                        (start..start + 128).map(|v| if v % 2 == 0 { "0" } else { "1" }),
                    )),
                ],
            )
            .unwrap()
        };
        // Keep partition 1's incomplete ordered run live while partition 0 spills
        // and replays. Channel inputs return Pending after each supplied batch,
        // making this interleaving independent of task scheduling.
        let (second_sender, mut second) = new_stream(1)?;
        for batch in 0..55 {
            second_sender
                .unbounded_send(Ok(make_batch(1, batch * 128)))
                .unwrap();
            assert!(second.next().now_or_never().is_none());
        }
        let held = pool.reserved();
        assert!(held > 500 * 1024);
        // Created after `held` is measured, since the stream reserves its initial table.
        let (first_sender, mut first) = new_stream(0)?;
        for batch in 0..input_batches {
            // Repeated keys cross spill runs, so replay must merge their sums.
            first_sender
                .unbounded_send(Ok(make_batch(0, batch * 128)))
                .unwrap();
            assert!(first.next().now_or_never().is_none());
        }
        if limit == 600 * 1024 {
            assert!(aggregate.metrics().unwrap().spill_count().unwrap() > 0);
        }
        match finish {
            Finish::Collect => {
                first_sender.close_channel();
                let mut output = collect(first).await?;
                assert_eq!(pool.reserved(), held);
                second_sender.close_channel();
                output.extend(second.by_ref().try_collect::<Vec<_>>().await?);
                let mut actual = BTreeMap::new();
                for batch in output {
                    let a = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap();
                    let b = batch
                        .column(1)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap();
                    let sum = batch
                        .column(2)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap();
                    let min = batch
                        .column(3)
                        .as_any()
                        .downcast_ref::<StringViewArray>()
                        .unwrap();
                    for row in 0..batch.num_rows() {
                        assert!(
                            actual
                                .insert(
                                    (a.value(row), b.value(row)),
                                    (sum.value(row), min.value(row).to_string())
                                )
                                .is_none()
                        );
                    }
                }
                assert_eq!(actual, expected);
                assert_eq!(
                    aggregate.metrics().unwrap().spill_count().unwrap() > 0,
                    limit == 600 * 1024
                );
            }
            Finish::DropDuringMerge => {
                first_sender.close_channel();
                assert!(first.next().now_or_never().is_none());
                drop(first);
            }
            Finish::DropDuringReplay => {
                first_sender.close_channel();
                first.next().await.unwrap()?;
                assert!(pool.reserved() > held);
                drop(first);
                assert_eq!(pool.reserved(), held);
            }
            Finish::InputError => {
                first_sender
                    .unbounded_send(datafusion_common::exec_err!(
                        "injected input failure"
                    ))
                    .unwrap();
                let error = first.next().await.unwrap().unwrap_err();
                assert!(error.to_string().contains("injected input failure"));
                assert_eq!(pool.reserved(), held);
                drop(first);
            }
        }
        drop(second);
        assert_eq!(pool.reserved(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn fully_clustered_completed_groups_under_memory_pressure() -> Result<()> {
        let plan = sum_over_sorted_input(AggregateMode::Final, &["k"], full_batches())?;
        assert_eq!(plan.group_clustering_mode(), &GroupClusteringMode::Full);
        assert_completed_groups_emitted_under_limit(&plan).await
    }

    /// The limit fits the active group, but not the capacity the table grows
    /// for one batch, so the table must release it after the completed groups
    /// are emitted.
    #[tokio::test]
    async fn completed_groups_release_batch_capacity() -> Result<()> {
        let plan =
            sum_over_sorted_input(AggregateMode::Final, &["k"], distinct_key_batches())?;
        assert_eq!(plan.group_clustering_mode(), &GroupClusteringMode::Full);
        assert_output_unchanged_under_limit(&plan, 100 * 1024).await
    }

    /// A single key never completes a group before the input ends. The limit
    /// fits only the initial table.
    #[tokio::test]
    async fn memory_pressure_without_completed_groups() -> Result<()> {
        let plan =
            sum_over_sorted_input(AggregateMode::Final, &["k"], single_key_batches())?;
        let limit = held_memory(&plan).await?;
        assert_resources_exhausted_under_limit(&plan, limit).await
    }

    /// The active group still exceeds the limit after the completed group is
    /// emitted. A fully clustered input cannot spill and retry, so the refused
    /// reservation must be returned.
    #[tokio::test]
    async fn memory_pressure_after_completed_group() -> Result<()> {
        let (plan, state) = string_sum_final_plan()?;
        let batch = concat_batches(
            &state,
            &[
                padded_state_batch(&state, "a", 0, 1, 0, 1),
                padded_state_batch(&state, "b", 0, 1, 32 * 1024, 1),
            ],
        )?;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(24 * 1024));
        let stream = ClusteredFinalAggregateStream::new_with_input_and_metrics(
            &plan,
            &Arc::new(TaskContext::default()),
            0,
            Box::pin(RecordBatchStreamAdapter::new(
                state,
                futures::stream::iter([Ok(batch)]),
            )),
            &GroupClusteringMode::Full,
            BaselineMetrics::new(&plan.metrics, 0),
            ClusteredAggregateTableMetrics::new(&plan, 0),
            None,
            MemoryConsumer::new("final").register(&pool),
        )?
        .into_stream();
        let result = collect(stream).await;
        assert!(
            matches!(result, Err(DataFusionError::ResourcesExhausted(_))),
            "expected ResourcesExhausted, got {result:?}"
        );
        Ok(())
    }

    /// The table stays small: only the incoming batch can exceed the limit.
    #[tokio::test]
    async fn clustered_final_refuses_large_state_batch() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let group_by =
            PhysicalGroupBy::new_single(vec![(col("k", &schema)?, "k".into())]);
        let aggregate = Arc::new(
            AggregateExprBuilder::new(sum_udaf(), vec![col("v", &schema)?])
                .schema(Arc::clone(&schema))
                .alias("sum")
                .build()?,
        );
        let empty = TestMemoryExec::try_new_exec(&[vec![]], Arc::clone(&schema), None)?;
        let state = AggregateExec::try_new(
            AggregateMode::Partial,
            group_by.clone(),
            vec![Arc::clone(&aggregate)],
            vec![None],
            empty,
            Arc::clone(&schema),
        )?
        .schema();
        // 64 rows of 16 KB string keys (1 MB), like the few rows of a `median` state.
        let key_str = "a".repeat(16 * 1024);
        let keys: ArrayRef = Arc::new(StringArray::from_iter_values(
            (0..64).map(|_| key_str.as_str()),
        ));
        let values: ArrayRef = Arc::new(Int64Array::from(vec![1_i64; 64]));
        let batch = RecordBatch::try_new(Arc::clone(&state), vec![keys, values])?;
        let ordering =
            LexOrdering::new([PhysicalSortExpr::new_default(col("k", &state)?)]).unwrap();
        let input = TestMemoryExec::try_new(&[vec![batch]], Arc::clone(&state), None)?
            .try_with_sort_information(vec![ordering])?;
        let plan = AggregateExec::try_new(
            AggregateMode::Final,
            group_by.as_final(),
            vec![aggregate],
            vec![None],
            Arc::new(TestMemoryExec::update_cache(&Arc::new(input))),
            state,
        )?;
        assert_eq!(plan.group_clustering_mode(), &GroupClusteringMode::Full);
        assert_resources_exhausted_under_limit(&plan, 512 * 1024).await?;
        assert_output_unchanged_under_limit(&plan, 4 * 1024 * 1024).await
    }

    /// Spilling the table makes room for a state batch that did not fit next to it.
    #[tokio::test]
    async fn clustered_final_spills_to_admit_large_state_batch() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k1", DataType::Int64, false),
            Field::new("k2", DataType::Utf8, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let group_by = PhysicalGroupBy::new_single(vec![
            (col("k1", &schema)?, "k1".into()),
            (col("k2", &schema)?, "k2".into()),
        ]);
        let aggregate = Arc::new(
            AggregateExprBuilder::new(sum_udaf(), vec![col("v", &schema)?])
                .schema(Arc::clone(&schema))
                .alias("sum")
                .build()?,
        );
        let empty = TestMemoryExec::try_new_exec(&[vec![]], Arc::clone(&schema), None)?;
        let state = AggregateExec::try_new(
            AggregateMode::Partial,
            group_by.clone(),
            vec![Arc::clone(&aggregate)],
            vec![None],
            empty,
            Arc::clone(&schema),
        )?
        .schema();
        let regular_batch = {
            let k1: ArrayRef = Arc::new(Int64Array::from(vec![0_i64; 4000]));
            let k2: ArrayRef = Arc::new(StringArray::from_iter_values(
                (0..4000).map(|i| format!("k_{i:04}")),
            ));
            let v: ArrayRef = Arc::new(Int64Array::from(vec![1_i64; 4000]));
            RecordBatch::try_new(Arc::clone(&state), vec![k1, k2, v])?
        };
        // 64 rows of 32 KB string keys (2 MB), like the few rows of a `median` state.
        let large_batch = {
            let large_str = "x".repeat(32 * 1024);
            let k1: ArrayRef = Arc::new(Int64Array::from(vec![0_i64; 64]));
            let k2: ArrayRef = Arc::new(StringArray::from_iter_values(
                (0..64).map(|i| format!("large_{i:02}_{large_str}")),
            ));
            let v: ArrayRef = Arc::new(Int64Array::from(vec![1_i64; 64]));
            RecordBatch::try_new(Arc::clone(&state), vec![k1, k2, v])?
        };
        let ordering =
            LexOrdering::new([PhysicalSortExpr::new_default(col("k1", &state)?)])
                .unwrap();
        let input = TestMemoryExec::try_new(
            &[vec![regular_batch, large_batch]],
            Arc::clone(&state),
            None,
        )?
        .try_with_sort_information(vec![ordering])?;
        let plan = Arc::new(AggregateExec::try_new(
            AggregateMode::Final,
            group_by.as_final(),
            vec![aggregate],
            vec![None],
            Arc::new(TestMemoryExec::update_cache(&Arc::new(input))),
            state,
        )?);
        assert_eq!(
            plan.group_clustering_mode(),
            &GroupClusteringMode::Partial(vec![0])
        );

        // Fits the large batch, but not next to the table of 4000 groups.
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(2300 * 1024)))
            .build_arc()?;
        let context = Arc::new(TaskContext::default().with_runtime(runtime));
        let output = collect(plan.execute(0, context)?).await?;
        assert!(plan.metrics().unwrap().spill_count().unwrap() > 0);
        let rows: usize = output.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, 4064);
        let mut total = 0;
        for b in &output {
            total += arrow::compute::sum(
                b.column(2).as_any().downcast_ref::<Int64Array>().unwrap(),
            )
            .unwrap_or(0);
        }
        assert_eq!(total, 4064);
        Ok(())
    }

    /// When an incoming state batch itself exceeds the memory pool, it is spilled
    /// directly to disk and processed via spill replay.
    #[tokio::test]
    async fn clustered_final_spills_when_state_batch_exceeds_pool() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k1", DataType::Int64, false),
            Field::new("k2", DataType::Utf8, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let group_by = PhysicalGroupBy::new_single(vec![
            (col("k1", &schema)?, "k1".into()),
            (col("k2", &schema)?, "k2".into()),
        ]);
        let aggregate = Arc::new(
            AggregateExprBuilder::new(sum_udaf(), vec![col("v", &schema)?])
                .schema(Arc::clone(&schema))
                .alias("sum")
                .build()?,
        );
        let empty = TestMemoryExec::try_new_exec(&[vec![]], Arc::clone(&schema), None)?;
        let state = AggregateExec::try_new(
            AggregateMode::Partial,
            group_by.clone(),
            vec![Arc::clone(&aggregate)],
            vec![None],
            empty,
            Arc::clone(&schema),
        )?
        .schema();
        // 64 rows of 32 KB string keys (2 MB).
        let large_str = "x".repeat(32 * 1024);
        let k1: ArrayRef = Arc::new(Int64Array::from(vec![0_i64; 64]));
        let k2: ArrayRef = Arc::new(StringArray::from_iter_values(
            (0..64).map(|i| format!("large_{i:02}_{large_str}")),
        ));
        let v: ArrayRef = Arc::new(Int64Array::from(vec![1_i64; 64]));
        let large_batch = RecordBatch::try_new(Arc::clone(&state), vec![k1, k2, v])?;
        let ordering =
            LexOrdering::new([PhysicalSortExpr::new_default(col("k1", &state)?)])
                .unwrap();
        let input =
            TestMemoryExec::try_new(&[vec![large_batch]], Arc::clone(&state), None)?
                .try_with_sort_information(vec![ordering])?;
        let plan = Arc::new(AggregateExec::try_new(
            AggregateMode::Final,
            group_by.as_final(),
            vec![aggregate],
            vec![None],
            Arc::new(TestMemoryExec::update_cache(&Arc::new(input))),
            state,
        )?);
        assert_eq!(
            plan.group_clustering_mode(),
            &GroupClusteringMode::Partial(vec![0])
        );

        // Pool is 1500 KB, smaller than the 2 MB incoming batch.
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(1500 * 1024)))
            .build_arc()?;
        let context = Arc::new(TaskContext::default().with_runtime(runtime));
        let output = collect(plan.execute(0, context)?).await?;
        assert!(plan.metrics().unwrap().spill_count().unwrap() > 0);
        let rows: usize = output.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, 64);
        let mut total = 0;
        for b in &output {
            total += arrow::compute::sum(
                b.column(2).as_any().downcast_ref::<Int64Array>().unwrap(),
            )
            .unwrap_or(0);
        }
        assert_eq!(total, 64);
        Ok(())
    }

    fn string_sum_final_plan() -> Result<(AggregateExec, SchemaRef)> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let group_by =
            PhysicalGroupBy::new_single(vec![(col("k", &schema)?, "k".into())]);
        let aggregate = Arc::new(
            AggregateExprBuilder::new(sum_udaf(), vec![col("v", &schema)?])
                .schema(Arc::clone(&schema))
                .alias("sum")
                .build()?,
        );
        let empty = TestMemoryExec::try_new_exec(&[vec![]], Arc::clone(&schema), None)?;
        let state = AggregateExec::try_new(
            AggregateMode::Partial,
            group_by.clone(),
            vec![Arc::clone(&aggregate)],
            vec![None],
            empty,
            Arc::clone(&schema),
        )?
        .schema();
        let plan = AggregateExec::try_new(
            AggregateMode::Final,
            group_by.as_final(),
            vec![aggregate],
            vec![None],
            TestMemoryExec::try_new_exec(&[vec![]], Arc::clone(&state), None)?,
            Arc::clone(&schema),
        )?;
        Ok((plan, state))
    }

    fn padded_state_batch(
        state: &SchemaRef,
        prefix: &str,
        start: usize,
        count: usize,
        pad_len: usize,
        val: i64,
    ) -> RecordBatch {
        let pad = "x".repeat(pad_len);
        let keys: ArrayRef = Arc::new(StringArray::from_iter_values(
            (start..start + count).map(|i| {
                if pad_len == 0 {
                    format!("{prefix}_{i:04}")
                } else {
                    format!("{prefix}_{i:04}_{pad}")
                }
            }),
        ));
        let vals: ArrayRef = Arc::new(Int64Array::from(vec![val; count]));
        RecordBatch::try_new(Arc::clone(state), vec![keys, vals]).unwrap()
    }

    fn collect_string_sums(batches: &[RecordBatch]) -> BTreeMap<String, i64> {
        let mut sums = BTreeMap::new();
        for batch in batches {
            let keys = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let vals = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            for row in 0..batch.num_rows() {
                let prev = sums.insert(keys.value(row).to_string(), vals.value(row));
                assert!(prev.is_none(), "duplicate output group {}", keys.value(row));
            }
        }
        sums
    }

    /// Reproduces #28122: during spill replay, a peer temporarily holds most of the
    /// `GreedyMemoryPool`, causing the replay stream's incoming-state charge to fail.
    /// Instead of aborting, replay must spill its state/batch, release its merge
    /// buffers, and succeed once memory is available.
    #[tokio::test]
    async fn spill_replay_spills_when_incoming_state_charge_is_refused() -> Result<()> {
        let (plan, state) = string_sum_final_plan()?;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(2400 * 1024));
        let context = Arc::new(
            TaskContext::default()
                .with_session_config(SessionConfig::new().with_batch_size(32))
                .with_runtime(
                    RuntimeEnvBuilder::new()
                        .with_memory_pool(Arc::clone(&pool))
                        .build_arc()?,
                ),
        );

        let spill_metrics = SpillMetrics::new(&plan.metrics, 0);
        let mut spill = AggregateSpill::try_new(
            "TestReplaySpill",
            &plan,
            &context,
            0,
            32,
            &GroupClusteringMode::None,
            &state,
            spill_metrics,
        )?;
        // Leading small keys initialize StreamingMerge while the pool has headroom;
        // a single unsplittable 512 KiB row then forces replay to spill, drop merge
        // buffers, and resume once the sibling reservation releases.
        spill.sort_and_spill(Some(padded_state_batch(&state, "a", 0, 32, 0, 1)))?;
        spill.sort_and_spill(Some(padded_state_batch(
            &state,
            "z",
            0,
            8,
            32 * 1024,
            1,
        )))?;
        spill.sort_and_spill(Some(padded_state_batch(
            &state,
            "zz",
            0,
            1,
            512 * 1024,
            1,
        )))?;

        let initial_spills = plan.metrics.clone_inner().spill_count().unwrap_or(0);
        assert_eq!(initial_spills, 3);

        let reservation = MemoryConsumer::new("FinalHashAggregateStream[0]")
            .with_can_spill(true)
            .register(&pool);
        let baseline = BaselineMetrics::new(&plan.metrics, 0);
        let table_metrics = ClusteredAggregateTableMetrics::new(&plan, 0);
        let mut stream =
            spill.into_replay_stream(&baseline, table_metrics, reservation)?;

        // Poll batch 0: StreamingMerge is initialized and has emitted "a_0000".."a_0030".
        let first = stream.next().await.expect("first replay batch")?;
        assert!(first.num_rows() > 0);
        let mut output = vec![first];

        // Sibling grabs memory leaving only 200 KiB free (< 512 KiB incoming row).
        let peer = MemoryConsumer::new("peer").register(&pool);
        let hold = (2400_usize * 1024).saturating_sub(pool.reserved() + 200 * 1024);
        peer.try_grow(hold)?;

        // Release peer only after replay has both written a new spill file and
        // released its merge/table reservations (`pool.reserved() <= hold`).
        let pool_watch = Arc::clone(&pool);
        let metrics_watch = plan.metrics.clone();
        let release_handle = datafusion_common_runtime::SpawnedTask::spawn(async move {
            let deadline = datafusion_common::instant::Instant::now()
                + std::time::Duration::from_secs(5);
            let mut observed_respill = false;
            while datafusion_common::instant::Instant::now() < deadline {
                let spilled = metrics_watch.clone_inner().spill_count().unwrap_or(0)
                    > initial_spills;
                if spilled && pool_watch.reserved() <= hold {
                    observed_respill = true;
                    break;
                }
                tokio::task::yield_now().await;
            }
            drop(peer);
            observed_respill
        });

        while let Some(batch) = stream.next().await.transpose()? {
            output.push(batch);
        }
        let observed_respill = release_handle.join().await.unwrap();
        assert!(
            observed_respill,
            "expected replay to re-spill and release merge buffers before peer drop"
        );
        assert!(
            plan.metrics.clone_inner().spill_count().unwrap_or(0) > initial_spills,
            "expected replay to create a new spill file"
        );
        let sums = collect_string_sums(&output);
        assert_eq!(sums.len(), 41);
        assert!(sums.values().all(|&v| v == 1));
        assert_eq!(pool.reserved(), 0);
        Ok(())
    }

    /// Even if a peer stays resident throughout replay (leaving less memory than a
    /// multi-run merge needs), coalescing re-spills into one sorted file with a
    /// halved batch target lets replay split multi-row batches, merge active
    /// boundary groups without duplicates, and finish cleanly.
    #[tokio::test]
    async fn spill_replay_shrinks_multi_row_batch_when_pool_stays_tight() -> Result<()> {
        let (plan, state) = string_sum_final_plan()?;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(2400 * 1024));
        let context = Arc::new(
            TaskContext::default()
                .with_session_config(SessionConfig::new().with_batch_size(32))
                .with_runtime(
                    RuntimeEnvBuilder::new()
                        .with_memory_pool(Arc::clone(&pool))
                        .build_arc()?,
                ),
        );

        let spill_metrics = SpillMetrics::new(&plan.metrics, 0);
        let mut spill = AggregateSpill::try_new(
            "TestReplayShrinkSpill",
            &plan,
            &context,
            0,
            32,
            &GroupClusteringMode::None,
            &state,
            spill_metrics,
        )?;
        // Include key "a_0031" (active in the table after batch 0 emits a_0000..a_0030)
        // in the second run too so replay must flush the active table group and merge
        // it with the refused batch across the re-spill boundary.
        spill.sort_and_spill(Some(padded_state_batch(&state, "a", 0, 32, 0, 1)))?;
        spill.sort_and_spill(Some(padded_state_batch(&state, "a", 31, 1, 0, 10)))?;
        spill.sort_and_spill(Some(padded_state_batch(
            &state,
            "z",
            0,
            16,
            32 * 1024,
            1,
        )))?;
        spill.sort_and_spill(Some(padded_state_batch(
            &state,
            "z",
            0,
            16,
            32 * 1024,
            2,
        )))?;

        let initial_spills = plan.metrics.clone_inner().spill_count().unwrap_or(0);
        assert_eq!(initial_spills, 4);

        let reservation = MemoryConsumer::new("FinalHashAggregateStream[0]")
            .with_can_spill(true)
            .register(&pool);
        let baseline = BaselineMetrics::new(&plan.metrics, 0);
        let table_metrics = ClusteredAggregateTableMetrics::new(&plan, 0);
        let mut stream =
            spill.into_replay_stream(&baseline, table_metrics, reservation)?;

        let first = stream.next().await.expect("first replay batch")?;
        let mut output = vec![first];

        // Peer stays parked leaving 250 KiB free: ~1024 KiB merged batch cannot fit,
        // so replay must coalesce into a single sorted spill with a halved batch target
        // and finish without waiting for the peer or needing multi-run merge buffers.
        let peer = MemoryConsumer::new("peer").register(&pool);
        let hold = (2400_usize * 1024).saturating_sub(pool.reserved() + 250 * 1024);
        peer.try_grow(hold)?;

        while let Some(batch) = stream.next().await.transpose()? {
            output.push(batch);
        }
        drop(peer);
        assert!(
            plan.metrics.clone_inner().spill_count().unwrap_or(0) > initial_spills,
            "expected replay to re-spill with a smaller batch target"
        );
        let sums = collect_string_sums(&output);
        assert_eq!(sums.len(), 48);
        assert_eq!(sums.get("a_0000"), Some(&1));
        assert_eq!(sums.get("a_0031"), Some(&11));
        let wide_pad = "x".repeat(32 * 1024);
        assert_eq!(sums.get(&format!("z_0000_{wide_pad}")), Some(&3));
        assert_eq!(sums.get(&format!("z_0015_{wide_pad}")), Some(&3));
        assert_eq!(pool.reserved(), 0);
        Ok(())
    }

    /// Replay must not loop forever when a single unsplittable row exceeds the pool
    /// (both with no peer and with a permanently parked peer).
    #[tokio::test]
    async fn spill_replay_terminates_when_unsplittable_batch_cannot_fit() -> Result<()> {
        use crate::aggregates::hash_stream::FinalHashAggregateStream;

        let (plan, state) = string_sum_final_plan()?;
        let batch = padded_state_batch(&state, "z", 0, 1, 512 * 1024, 1);

        for peer_bytes in [0_usize, 400 * 1024] {
            let pool_size = if peer_bytes == 0 {
                256 * 1024
            } else {
                600 * 1024
            };
            let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(pool_size));
            let context = Arc::new(
                TaskContext::default().with_runtime(
                    RuntimeEnvBuilder::new()
                        .with_memory_pool(Arc::clone(&pool))
                        .build_arc()?,
                ),
            );
            let peer = MemoryConsumer::new("peer").register(&pool);
            if peer_bytes > 0 {
                peer.try_grow(peer_bytes)?;
            }
            let (tx, rx) = mpsc::unbounded();
            let input = Box::pin(RecordBatchStreamAdapter::new(Arc::clone(&state), rx));
            let stream =
                FinalHashAggregateStream::new_with_input(&plan, &context, 0, input)?
                    .into_stream();
            tx.unbounded_send(Ok(batch.clone())).unwrap();
            tx.close_channel();

            let err = collect(stream).await.unwrap_err();
            assert!(
                matches!(err, DataFusionError::ResourcesExhausted(_)),
                "expected ResourcesExhausted, got {err}"
            );
            drop(peer);
            assert_eq!(pool.reserved(), 0);
        }
        Ok(())
    }

    /// Two single-row runs without any peer can still exceed the pool during a
    /// 2-way merge (~512 KiB merge buffers in a 600 KiB pool), causing incoming
    /// 128 KiB rows to be refused. Coalescing into one sorted spill file drops
    /// the merge buffers (`pool.reserved() == 0`), so the next pass must proceed
    /// instead of aborting early on zero pool usage.
    #[tokio::test]
    async fn spill_replay_recovers_after_releasing_merge_buffers_without_peer()
    -> Result<()> {
        let (plan, state) = string_sum_final_plan()?;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(600 * 1024));
        let context = Arc::new(
            TaskContext::default()
                .with_session_config(SessionConfig::new().with_batch_size(1))
                .with_runtime(
                    RuntimeEnvBuilder::new()
                        .with_memory_pool(Arc::clone(&pool))
                        .build_arc()?,
                ),
        );

        let spill_metrics = SpillMetrics::new(&plan.metrics, 0);
        let mut spill = AggregateSpill::try_new(
            "TestReplayMergeBufferRelease",
            &plan,
            &context,
            0,
            1,
            &GroupClusteringMode::None,
            &state,
            spill_metrics,
        )?;
        spill.sort_and_spill(Some(padded_state_batch(
            &state,
            "a",
            0,
            1,
            128 * 1024,
            2,
        )))?;
        spill.sort_and_spill(Some(padded_state_batch(
            &state,
            "b",
            0,
            1,
            128 * 1024,
            3,
        )))?;
        let initial_spills = plan.metrics.clone_inner().spill_count().unwrap_or(0);
        assert_eq!(initial_spills, 2);

        let reservation = MemoryConsumer::new("FinalHashAggregateStream[0]")
            .with_can_spill(true)
            .register(&pool);
        let baseline = BaselineMetrics::new(&plan.metrics, 0);
        let table_metrics = ClusteredAggregateTableMetrics::new(&plan, 0);
        let stream = spill.into_replay_stream(&baseline, table_metrics, reservation)?;

        let output = collect(stream).await?;
        let sums = collect_string_sums(&output);
        let pad = "x".repeat(128 * 1024);
        assert_eq!(sums.len(), 2);
        assert_eq!(sums.get(&format!("a_0000_{pad}")), Some(&2));
        assert_eq!(sums.get(&format!("b_0000_{pad}")), Some(&3));
        assert!(
            plan.metrics.clone_inner().spill_count().unwrap_or(0) > initial_spills,
            "expected replay to coalesce into a sorted spill before succeeding"
        );
        assert_eq!(pool.reserved(), 0);
        Ok(())
    }

    /// Refuses the requests numbered `refused`, and all that exceed `limit`.
    #[derive(Debug)]
    struct RefusingPool {
        reserved: AtomicUsize,
        requests: AtomicUsize,
        refused: Range<usize>,
        limit: AtomicUsize,
        /// Most bytes reserved since the last refusal.
        peak: AtomicUsize,
        respilled_rows: AtomicUsize,
    }

    impl Display for RefusingPool {
        fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
            write!(f, "{}", self.name())
        }
    }

    impl MemoryPool for RefusingPool {
        fn name(&self) -> &str {
            "refusing"
        }

        fn grow(&self, _reservation: &MemoryReservation, additional: usize) {
            let reserved =
                self.reserved.fetch_add(additional, Ordering::Relaxed) + additional;
            self.peak.fetch_max(reserved, Ordering::Relaxed);
        }

        fn shrink(&self, _reservation: &MemoryReservation, shrink: usize) {
            self.reserved.fetch_sub(shrink, Ordering::Relaxed);
        }

        fn try_grow(
            &self,
            reservation: &MemoryReservation,
            additional: usize,
        ) -> Result<()> {
            let request = self.requests.fetch_add(1, Ordering::Relaxed);
            if self.refused.contains(&request)
                || self.reserved() + additional > self.limit.load(Ordering::Relaxed)
            {
                self.peak.store(self.reserved(), Ordering::Relaxed);
                return resources_err!("refused request {request} of {additional} bytes");
            }
            self.grow(reservation, additional);
            Ok(())
        }

        fn reserved(&self) -> usize {
            self.reserved.load(Ordering::Relaxed)
        }
    }

    /// Replays `runs` in a pool that refuses the requests numbered `refused`, and
    /// whose limit drops to `limit` bytes after the first output batch. Returns
    /// the sums and the pool.
    async fn replay_with_refusals(
        runs: &[RecordBatch],
        batch_size: usize,
        refused: Range<usize>,
        limit: usize,
    ) -> Result<(BTreeMap<String, i64>, Arc<RefusingPool>)> {
        let (plan, state) = string_sum_final_plan()?;
        let pool = Arc::new(RefusingPool {
            reserved: AtomicUsize::new(0),
            requests: AtomicUsize::new(0),
            refused,
            limit: AtomicUsize::new(usize::MAX),
            peak: AtomicUsize::new(0),
            respilled_rows: AtomicUsize::new(0),
        });
        let memory_pool = Arc::clone(&pool) as Arc<dyn MemoryPool>;
        let context = Arc::new(
            TaskContext::default()
                .with_session_config(SessionConfig::new().with_batch_size(batch_size))
                .with_runtime(
                    RuntimeEnvBuilder::new()
                        .with_memory_pool(Arc::clone(&memory_pool))
                        .build_arc()?,
                ),
        );
        let mut spill = AggregateSpill::try_new(
            "TestReplayRefusals",
            &plan,
            &context,
            0,
            batch_size,
            &GroupClusteringMode::None,
            &state,
            SpillMetrics::new(&plan.metrics, 0),
        )?;
        for run in runs {
            spill.sort_and_spill(Some(run.clone()))?;
        }
        let mut stream = spill.into_replay_stream(
            &BaselineMetrics::new(&plan.metrics, 0),
            ClusteredAggregateTableMetrics::new(&plan, 0),
            MemoryConsumer::new("replay").register(&memory_pool),
        )?;
        let mut output = vec![];
        while let Some(batch) = stream.next().await.transpose()? {
            output.push(batch);
            pool.limit.store(limit, Ordering::Relaxed);
        }
        let input_rows = runs.iter().map(RecordBatch::num_rows).sum::<usize>();
        let spilled_rows = plan.metrics.clone_inner().spilled_rows().unwrap_or(0);
        pool.respilled_rows
            .store(spilled_rows - input_rows, Ordering::Relaxed);
        assert_eq!(pool.reserved(), 0);
        Ok((collect_string_sums(&output), pool))
    }

    /// Two refusals in a row, at any point of the replay, only cost another pass.
    #[tokio::test]
    async fn spill_replay_survives_refusal_of_any_request() -> Result<()> {
        let (_, state) = string_sum_final_plan()?;
        let many_rows_per_batch = vec![
            padded_state_batch(&state, "a", 0, 32, 0, 1),
            padded_state_batch(&state, "z", 0, 16, 32 * 1024, 1),
            padded_state_batch(&state, "z", 0, 16, 32 * 1024, 2),
        ];
        let one_row_per_batch = vec![
            padded_state_batch(&state, "a", 0, 3, 128 * 1024, 1),
            padded_state_batch(&state, "a", 1, 3, 128 * 1024, 2),
        ];
        let narrow_one_row = vec![padded_state_batch(&state, "a", 0, 1, 0, 1)];
        for (runs, batch_size) in [(many_rows_per_batch, 32), (one_row_per_batch, 1)] {
            let (expected, pool) =
                replay_with_refusals(&runs, batch_size, 0..0, usize::MAX).await?;
            for first in 0..pool.requests.load(Ordering::Relaxed) {
                let (sums, _) =
                    replay_with_refusals(&runs, batch_size, first..first + 2, usize::MAX)
                        .await?;
                assert_eq!(sums, expected, "refused request {first}");
            }
        }
        // Refusing the initial table reservation plus subsequent requests can make
        // the post-spill table resize a growth on a narrow batch.
        let (expected, _) =
            replay_with_refusals(&narrow_one_row, 1, 0..0, usize::MAX).await?;
        let (sums, _) =
            replay_with_refusals(&narrow_one_row, 1, 0..3, usize::MAX).await?;
        assert_eq!(sums, expected, "refused narrow initial requests 0..3");

        // Mixed row widths reach the resizes after a spill and after an output.
        let narrow = padded_state_batch(&state, "a", 0, 6, 0, 1);
        let wide = padded_state_batch(&state, "z", 0, 3, 128 * 1024, 1);
        for (batches, batch_size) in [([&narrow, &wide], 2), ([&wide, &narrow], 1)] {
            let runs = [concat_batches(&state, batches)?];
            let (expected, _) =
                replay_with_refusals(&runs, batch_size, 0..0, usize::MAX).await?;
            for refused in 1..=8 {
                let (sums, _) =
                    replay_with_refusals(&runs, batch_size, 0..refused, usize::MAX)
                        .await?;
                assert_eq!(sums, expected, "refused the first {refused} requests");
            }
        }
        Ok(())
    }

    /// 1 MiB batches of 32 KiB rows can only be replayed in 100 KiB once they are
    /// split, because the memory the merge releases does not come back.
    #[tokio::test]
    async fn spill_replay_splits_batches_while_pool_stays_tight() -> Result<()> {
        let (_, state) = string_sum_final_plan()?;
        let runs = [
            padded_state_batch(&state, "a", 0, 32, 0, 1),
            padded_state_batch(&state, "z", 0, 32, 32 * 1024, 1),
            padded_state_batch(&state, "z", 0, 32, 32 * 1024, 2),
        ];
        let (sums, _) = replay_with_refusals(&runs, 32, 0..0, 100 * 1024).await?;
        assert_eq!(sums.len(), 64);
        for (key, sum) in &sums {
            let expected = if key.starts_with("a_") { 1 } else { 3 };
            assert_eq!(*sum, expected, "unexpected sum for key {key}");
        }
        Ok(())
    }

    /// After a refusal the table holds one group, not every group that follows:
    /// `memory_size` runs per batch and its cost grows with the states it holds.
    #[tokio::test]
    async fn spill_replay_holds_one_group_after_refusal() -> Result<()> {
        let (_, state) = string_sum_final_plan()?;
        let runs = [padded_state_batch(&state, "a", 0, 32, 128 * 1024, 1)];
        let (sums, pool) = replay_with_refusals(&runs, 1, 1..3, usize::MAX).await?;
        assert_eq!(sums.len(), 32);
        let peak = pool.peak.load(Ordering::Relaxed);
        assert!(
            peak < 1024 * 1024,
            "{peak} bytes reserved after the refusal"
        );
        Ok(())
    }

    /// States of one group that arrive after a refusal are still merged, so the
    /// next pass reads one row instead of eleven.
    #[tokio::test]
    async fn spill_replay_merges_one_group_after_refusal() -> Result<()> {
        let (_, state) = string_sum_final_plan()?;
        let row = padded_state_batch(&state, "a", 0, 1, 128 * 1024, 1);
        let runs = [concat_batches(&state, &vec![row; 12])?];
        let (sums, pool) = replay_with_refusals(&runs, 1, 1..3, usize::MAX).await?;
        assert_eq!(sums.values().copied().collect::<Vec<_>>(), [12]);
        // The refused row and the merged rest.
        assert_eq!(pool.respilled_rows.load(Ordering::Relaxed), 2);
        Ok(())
    }
}
