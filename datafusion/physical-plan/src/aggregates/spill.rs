// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Spill and replay support shared by the grouped aggregation streams.

use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use datafusion_common::{Result, internal_err};
use datafusion_execution::TaskContext;
use datafusion_execution::memory_pool::MemoryReservation;
use datafusion_physical_expr::PhysicalSortExpr;
use datafusion_physical_expr::expressions::Column;
use datafusion_physical_expr_common::sort_expr::LexOrdering;
use futures::StreamExt;

use super::aggregate_hash_table::ClusteredAggregateTableMetrics;
use super::clustered_final_stream::{ClusteredFinalAggregateStream, ReplayProgress};
use super::order::GroupClusteringMode;
use super::{AggregateExec, AggregateMode};
use crate::SendableRecordBatchStream;
use crate::metrics::{BaselineMetrics, SpillMetrics};
use crate::sorts::IncrementalSortIterator;
use crate::sorts::streaming_merge::{SortedSpillFile, StreamingMergeBuilder};
use crate::spill::in_progress_spill_file::InProgressSpillFile;
use crate::spill::spill_manager::SpillManager;
use crate::spill::spilled_row_sizes::SpilledRowSizes;
use crate::spill::{gc_columns, gc_nested_arrays};
use crate::stream::RecordBatchStreamAdapter;

/// Target size in bytes of the batches that spilling writes and replay
/// merges. A batch can be larger when it holds a larger group.
///
/// Replay holds the groups of the batch it merges in memory, and merging
/// several spill files reserves memory for a few batches of each. A limit of
/// `batch_size` rows alone does not bound the size of a batch: a few groups
/// with large state, such as `array_agg` over a low-cardinality key, would fit
/// in a single batch.
const SPILL_BATCH_TARGET_BYTES: usize = 1024 * 1024;

/// Single in-progress sorted spill file populated across a replay pass.
struct ActiveSortedSpill {
    file: InProgressSpillFile,
    max_record_batch_memory: usize,
    max_batch_rows: usize,
}

/// Spill configuration and accumulated runs of one grouped aggregation stream.
///
/// Every aggregation stream that spills does so the same way. Each spill event
/// drains all currently buffered groups as intermediate state (see
/// `take_state_batch` on the aggregate tables), sorts them by the full group
/// key, and writes them to one spill file. After the original input ends, all
/// files are merged and replayed through a [`ClusteredFinalAggregateStream`],
/// which merges the states and evaluates the final aggregate values.
pub(super) struct AggregateSpill {
    /// Aggregate configuration used to construct the replay stream.
    ///
    /// Spilled rows already contain evaluated group keys and intermediate
    /// aggregate states. Replay must therefore use final aggregation semantics
    /// and column-based group expressions rather than evaluating the raw input
    /// expressions a second time, so single-stage aggregates are rewritten to
    /// their final counterpart here.
    ///
    /// # Example walkthrough
    ///
    /// This example walks through two key APIs of [`AggregateSpill`]:
    /// - [`AggregateSpill::sort_and_spill`]
    /// - [`AggregateSpill::into_replay_stream`]
    ///
    /// ```txt
    /// SELECT k, SUM(v) FROM t GROUP BY k
    ///
    /// --------------------
    /// Step 1: OOM round 1
    /// --------------------
    ///
    /// First OOM: sort by k and write spill file 1 using `AggregateSpill::sort_and_spill`.
    ///
    /// Buffered batch        Spill file 1 (sorted)
    /// k  partial_sum        k  partial_sum
    /// 1            3        1            3
    /// 3            4   ->   2            5
    /// 2            5        3            4
    ///
    /// --------------------
    /// Step 2: OOM round 2
    /// --------------------
    /// After more input, a second OOM occurs: sort and spill similarly.
    ///
    /// Buffered batch        Spill file 2 (sorted)
    /// k  partial_sum        k  partial_sum
    /// 3            6   ->   1            2
    /// 1            2        3            6
    ///
    /// ------------------------------------------
    /// Step 3: Global sort and final aggregation
    /// ------------------------------------------
    /// 1. Construct a globally sorted aggregate stream via `SortPreservingMergeStream`
    ///    using the two previously sorted spill files.
    /// 2. Build a final aggregation stream:
    ///     - The input is the SPM stream.
    ///     - It reuses `ClusteredFinalAggregateStream` for processing.
    ///     - It returns the final aggregation result directly.
    ///
    /// SPM output            Final aggregate output
    /// k  partial_sum        k  SUM(v)
    /// 1            3        1       5
    /// 1            2   ->   2       5
    /// 2            5        3      10
    /// 3            4
    /// 3            6
    /// ```
    replay_agg: AggregateExec,
    /// Task context.
    context: Arc<TaskContext>,
    /// Original partition index.
    partition: usize,
    /// Target batch size from configuration.
    batch_size: usize,
    /// Full group-key ordering kept by every spill file and the merged input.
    spill_expr: LexOrdering,
    /// Spill I/O and metrics manager.
    spill_manager: SpillManager,
    /// Spill runs waiting to be merged, all sorted by `spill_expr`.
    spills: Vec<SortedSpillFile>,
    /// Open in-progress file used during replay to coalesce spilled batches into
    /// one sorted run, avoiding multi-run merge memory on the next replay pass.
    active_sorted_spill: Option<ActiveSortedSpill>,
    /// Target byte budget per spilled/merged batch; halved when replay cannot admit
    /// a multi-row merged batch under memory pressure.
    spill_batch_target_bytes: usize,
    /// Total state rows spilled into `spills` across this pass.
    spilled_rows: usize,
    /// Minimum, across original runs, of each run's largest batch row count.
    min_spill_batch_rows: usize,
    /// Describes this stream's spill requests, and prefixes its internal errors.
    label: &'static str,
}

impl AggregateSpill {
    /// Creates the spill context of a stream, whose spill requests are described
    /// as `label`.
    ///
    /// `group_clustering_mode` determines which group columns are already
    /// contiguous. Spill files are sorted by those columns first, followed by
    /// the remaining ones. Existing output sort options are retained so replay
    /// preserves any advertised ordering as well as group clustering.
    /// Full group clustering aggregates in bounded memory and never spills.
    ///
    /// `spill_schema` is the schema of the intermediate state batches.
    #[expect(clippy::too_many_arguments)]
    pub(super) fn try_new(
        label: &'static str,
        agg: &AggregateExec,
        context: &Arc<TaskContext>,
        partition: usize,
        batch_size: usize,
        group_clustering_mode: &GroupClusteringMode,
        spill_schema: &SchemaRef,
        spill_metrics: SpillMetrics,
    ) -> Result<Self> {
        let mut replay_agg = agg.clone();
        replay_agg.group_clustering_mode = GroupClusteringMode::Full;
        let group_schema = match agg.mode {
            AggregateMode::Final | AggregateMode::FinalPartitioned => {
                agg.group_by().group_schema(spill_schema)?
            }
            AggregateMode::Single | AggregateMode::SinglePartitioned => {
                replay_agg.mode = if agg.mode == AggregateMode::Single {
                    AggregateMode::Final
                } else {
                    AggregateMode::FinalPartitioned
                };
                *replay_agg.group_by_mut() = Arc::new(agg.group_by().as_final());
                agg.group_by().group_schema(&agg.input().schema())?
            }
            mode => {
                return internal_err!("{label}: cannot replay aggregate mode {mode:?}");
            }
        };

        let num_group_columns = group_schema.fields().len();
        let contiguous_indices: &[usize] = match group_clustering_mode {
            GroupClusteringMode::None => &[],
            GroupClusteringMode::Partial(contiguous_indices) => contiguous_indices,
            GroupClusteringMode::Full => {
                return internal_err!("{label}: fully contiguous groups do not spill");
            }
        };
        let spill_indices = contiguous_indices.iter().copied().chain(
            (0..num_group_columns).filter(|idx| !contiguous_indices.contains(idx)),
        );
        let output_ordering = agg.cache.output_ordering();
        let spill_sort_exprs = spill_indices.map(|idx| {
            let output_expr = Column::new(group_schema.field(idx).name(), idx);
            let sort_options = output_ordering
                .and_then(|ordering| ordering.get_sort_options(&output_expr))
                .unwrap_or_default();
            PhysicalSortExpr::new(Arc::new(output_expr), sort_options)
        });
        let Some(spill_expr) = LexOrdering::new(spill_sort_exprs) else {
            return internal_err!("{label}: spill expression is empty");
        };

        let spill_manager = SpillManager::new(
            context.runtime_env(),
            spill_metrics,
            Arc::clone(spill_schema),
        )
        .with_compression_type(context.session_config().spill_compression());

        Ok(Self {
            replay_agg,
            context: Arc::clone(context),
            partition,
            batch_size,
            spill_expr,
            spill_manager,
            spills: vec![],
            active_sorted_spill: None,
            spill_batch_target_bytes: SPILL_BATCH_TARGET_BYTES,
            spilled_rows: 0,
            min_spill_batch_rows: batch_size,
            label,
        })
    }

    /// Creates a fresh empty spill context reusing this spill's ordering, schema,
    /// metrics, and current batch byte budget for a replay pass.
    fn new_empty_for_replay(&self) -> Self {
        let spill_manager = SpillManager::new(
            self.context.runtime_env(),
            self.spill_manager.metrics.clone(),
            Arc::clone(self.spill_manager.schema()),
        )
        .with_compression_type(self.spill_manager.compression);
        Self {
            replay_agg: self.replay_agg.clone(),
            context: Arc::clone(&self.context),
            partition: self.partition,
            batch_size: self.batch_size,
            spill_expr: self.spill_expr.clone(),
            spill_manager,
            spills: vec![],
            active_sorted_spill: None,
            spill_batch_target_bytes: self.spill_batch_target_bytes,
            spilled_rows: 0,
            min_spill_batch_rows: self.batch_size,
            label: self.label,
        }
    }

    pub(super) fn has_spills(&self) -> bool {
        !self.spills.is_empty() || self.active_sorted_spill.is_some()
    }

    pub(super) fn spilled_rows(&self) -> usize {
        self.spilled_rows
    }

    pub(super) fn max_record_batch_memory(&self) -> usize {
        self.spills
            .iter()
            .map(|s| s.max_record_batch_memory)
            .max()
            .unwrap_or(0)
    }

    /// Halve the target batch byte size after a multi-row replay batch is refused,
    /// so subsequent spill writes and merges split oversized batches smaller.
    pub(super) fn shrink_batch_target_bytes(&mut self, refused_batch_bytes: usize) {
        self.spill_batch_target_bytes = self
            .spill_batch_target_bytes
            .min((refused_batch_bytes / 2).max(1));
    }

    /// Sorts `state_batch`, the intermediate state of all currently buffered
    /// groups (`None` if there are no groups), and writes it as one spill file.
    /// Memory reservation should be updated by the caller.
    pub(super) fn sort_and_spill(
        &mut self,
        state_batch: Option<RecordBatch>,
    ) -> Result<()> {
        let Some(state_batch) = state_batch else {
            return Ok(());
        };
        let rows = state_batch.num_rows();

        let mut max_batch_rows = 0;
        let sorted_iter = IncrementalSortIterator::new(
            state_batch,
            self.spill_expr.clone(),
            self.batch_size,
        )
        .with_max_batch_bytes(self.spill_batch_target_bytes)
        .inspect(|batch| {
            if let Ok(batch) = batch {
                max_batch_rows = max_batch_rows.max(batch.num_rows());
            }
        });
        let spill_file = self
            .spill_manager
            .spill_record_batch_iter_and_return_max_batch_memory(
                sorted_iter,
                self.label,
            )?;

        let Some((file, max_record_batch_memory)) = spill_file else {
            return internal_err!("{}: produced an empty spill", self.label);
        };

        self.spills.push(SortedSpillFile {
            file,
            max_record_batch_memory,
        });
        self.spilled_rows = self.spilled_rows.saturating_add(rows);
        self.min_spill_batch_rows = self.min_spill_batch_rows.min(max_batch_rows);

        Ok(())
    }

    /// Appends `state_batch` (already sorted by `spill_expr`) into a single
    /// in-progress spill file for the current replay pass, splitting it into
    /// chunks bounded by `batch_size` and `spill_batch_target_bytes` without
    /// re-sorting or allocating a sort-index buffer.
    ///
    /// Replay consumes a globally sorted stream under [`GroupClusteringMode::Full`]
    /// and flushes its table before spilling any later incoming batch, so both
    /// table states and incoming batches are already ordered by `spill_expr`.
    /// Appending to one file preserves global order and lets the next replay
    /// pass stream directly from a single run without reserving multi-run merge
    /// memory.
    pub(super) fn append_sorted_spill(
        &mut self,
        state_batch: Option<RecordBatch>,
    ) -> Result<()> {
        let Some(state_batch) = state_batch else {
            return Ok(());
        };
        let rows = state_batch.num_rows();
        if rows == 0 {
            return Ok(());
        }

        let row_sizes = SpilledRowSizes::new(&state_batch);
        let active = match self.active_sorted_spill.as_mut() {
            Some(active) => active,
            None => {
                let file = self.spill_manager.create_in_progress_file(self.label)?;
                self.active_sorted_spill.insert(ActiveSortedSpill {
                    file,
                    max_record_batch_memory: 0,
                    max_batch_rows: 0,
                })
            }
        };

        let mut cursor = 0;
        while cursor < rows {
            let max_rows = self.batch_size.max(1).min(rows - cursor);
            let chunk_rows = if let Some(row_bytes) = row_sizes.fixed() {
                (self.spill_batch_target_bytes / row_bytes.max(1))
                    .max(1)
                    .min(max_rows)
            } else if row_sizes.max_row().saturating_mul(max_rows)
                <= self.spill_batch_target_bytes
            {
                max_rows
            } else {
                let mut bytes = 0usize;
                let mut count = 0;
                for offset in 0..max_rows {
                    bytes = bytes.saturating_add(row_sizes.row(cursor + offset));
                    if offset > 0 && bytes > self.spill_batch_target_bytes {
                        break;
                    }
                    count += 1;
                }
                count
            };

            let slice = state_batch.slice(cursor, chunk_rows);
            let chunk = if !row_sizes.compacted_columns().is_empty() {
                gc_columns(&slice, row_sizes.compacted_columns())?
            } else {
                slice
            };
            let gc_sliced_size = active.file.append_batch(&chunk)?;
            active.max_record_batch_memory =
                active.max_record_batch_memory.max(gc_sliced_size);
            active.max_batch_rows = active.max_batch_rows.max(chunk_rows);
            cursor += chunk_rows;
        }

        self.spilled_rows = self.spilled_rows.saturating_add(rows);
        Ok(())
    }

    /// Finalizes the single sorted replay spill file, if one was opened.
    pub(super) fn finish_sorted_spill(&mut self) -> Result<()> {
        let Some(mut active) = self.active_sorted_spill.take() else {
            return Ok(());
        };
        let Some(file) = active.file.finish()? else {
            return internal_err!("{}: produced an empty spill", self.label);
        };
        self.spills.push(SortedSpillFile {
            file,
            max_record_batch_memory: active.max_record_batch_memory,
        });
        self.min_spill_batch_rows = self.min_spill_batch_rows.min(active.max_batch_rows);
        Ok(())
    }

    /// Writes already evaluated output batches to one spill file and returns a
    /// stream that reads them back.
    pub(super) fn spill_output(
        &self,
        schema: SchemaRef,
        batches: impl Iterator<Item = Result<RecordBatch>>,
    ) -> Result<SendableRecordBatchStream> {
        let spill_manager = SpillManager::new(
            self.context.runtime_env(),
            self.spill_manager.metrics.clone(),
            schema,
        )
        .with_compression_type(self.spill_manager.compression);
        let spill_file = spill_manager
            .spill_record_batch_iter_and_return_max_batch_memory(batches, self.label)?;
        let Some((file, max_record_batch_memory)) = spill_file else {
            return internal_err!("{}: produced an empty output spill", self.label);
        };
        spill_manager.read_spill_as_stream(file, Some(max_record_batch_memory))
    }

    /// Merges every sorted run, and does the aggregate evaluation with
    /// [`ClusteredFinalAggregateStream`].
    pub(super) fn into_replay_stream(
        self,
        baseline_metrics: &BaselineMetrics,
        metrics: ClusteredAggregateTableMetrics,
        reservation: MemoryReservation,
    ) -> Result<SendableRecordBatchStream> {
        self.into_replay_stream_with_state(baseline_metrics, metrics, reservation, 0)
    }

    pub(super) fn into_replay_stream_with_state(
        self,
        baseline_metrics: &BaselineMetrics,
        metrics: ClusteredAggregateTableMetrics,
        reservation: MemoryReservation,
        stalled_replay_passes: usize,
    ) -> Result<SendableRecordBatchStream> {
        let prev_max_batch_memory = self.max_record_batch_memory();
        let replay_spill = self
            .context
            .runtime_env()
            .disk_manager
            .tmp_files_enabled()
            .then(|| Box::new(self.new_empty_for_replay()));
        let Self {
            replay_agg,
            context,
            partition,
            batch_size,
            spill_expr,
            spill_manager,
            spills,
            active_sorted_spill,
            spill_batch_target_bytes,
            spilled_rows: _,
            min_spill_batch_rows,
            label: _,
        } = self;
        debug_assert!(
            active_sorted_spill.is_none(),
            "active sorted spill must be finalized before replay"
        );

        let spill_schema = Arc::clone(spill_manager.schema());
        // The merge and replay table are two components of the same aggregate
        // operator. Keep them under one consumer registration so a fair memory
        // pool does not divide this operator's quota between its own phases.
        let merge_reservation = reservation.new_empty();
        let merged = StreamingMergeBuilder::new()
            .with_schema(spill_schema)
            .with_spill_manager(spill_manager)
            .with_sorted_spill_files(spills)
            .with_expressions(&spill_expr)
            .with_metrics(baseline_metrics.intermediate())
            .with_batch_size(batch_size)
            .with_max_batch_bytes(Some(spill_batch_target_bytes))
            .with_reservation(merge_reservation)
            .with_replay_headroom()
            .with_intermediate_merge_sizing(Some(min_spill_batch_rows))
            .build()?;
        // A merged batch references the whole data buffers of the spilled
        // batches its rows come from, and can hold all their dictionary
        // values. Replay keeps the list states of a group, such as those of
        // `array_agg`, until the group completes, so compact them to hold only
        // the bytes of their own rows.
        let merged: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
            merged.schema(),
            merged.map(|batch| gc_nested_arrays(&batch?)),
        ));
        let replay = ClusteredFinalAggregateStream::new_for_replay(
            &replay_agg,
            &context,
            partition,
            merged,
            baseline_metrics.clone(),
            metrics,
            replay_spill,
            ReplayProgress::new(prev_max_batch_memory, stalled_replay_passes),
            reservation,
        )?;
        Ok(replay.into_stream())
    }
}
