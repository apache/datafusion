// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Create a stream that do a multi level merge stream

use crate::metrics::BaselineMetrics;
use crate::{EmptyRecordBatchStream, SpillManager};
use arrow::array::RecordBatch;
use std::fmt::{Debug, Formatter};
use std::mem;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use arrow::datatypes::SchemaRef;
use datafusion_common::{Result, internal_err, resources_err};
use datafusion_execution::memory_pool::{
    MemoryLimit, MemoryPool, MemoryReservation, MergeMemoryPool,
};
use parking_lot::Mutex;

use crate::sorts::builder::try_grow_reservation_to_at_least;
use crate::sorts::sort::get_reserved_bytes_for_record_batch_size;
use crate::sorts::streaming_merge::{SortedSpillFile, StreamingMergeBuilder};
use crate::spill::gc_view_arrays;
use crate::spill::spill_manager::GetSlicedSize;
use crate::stream::{ObservedStream, RecordBatchStreamAdapter};
use datafusion_execution::{RecordBatchStream, SendableRecordBatchStream};
use datafusion_physical_expr_common::sort_expr::LexOrdering;
use futures::TryStreamExt;
use futures::{Stream, StreamExt};

#[derive(Debug, Default)]
struct ActivePartitionsState {
    /// Active partitions (not yet finished or dropped), emitting included.
    active: usize,
    /// Active partitions that have already seated their final output buffers
    /// and will not start another merge.
    emitting: usize,
    /// Bytes reserved by those emitting partitions in the execution pool.
    emitting_held: usize,
}

/// Tracks active and emitting partitions of a [`SortExec`](crate::sorts::sort::SortExec)
/// sharing an execution pool.
#[derive(Debug)]
pub(crate) struct ActivePartitions {
    state: Mutex<ActivePartitionsState>,
}

impl ActivePartitions {
    pub(crate) fn new(total_partitions: usize) -> Self {
        Self {
            state: Mutex::new(ActivePartitionsState {
                active: total_partitions,
                emitting: 0,
                emitting_held: 0,
            }),
        }
    }

    fn snapshot(&self) -> (usize, usize, usize) {
        let state = self.state.lock();
        (state.active, state.emitting, state.emitting_held)
    }
}

/// Removes one partition from [`ActivePartitions`] (and from the emitting
/// count/bytes once marked emitting) when its stream finishes, errors, or drops.
pub(crate) struct ActivePartitionGuard {
    active_partitions: Arc<ActivePartitions>,
    /// `Some(bytes)` once this partition is counted as emitting.
    emitting_held: Option<usize>,
}

impl ActivePartitionGuard {
    pub(crate) fn new(active_partitions: Arc<ActivePartitions>) -> Self {
        Self {
            active_partitions,
            emitting_held: None,
        }
    }

    /// Mark this partition as emitting with `held` bytes reserved in the
    /// execution pool. Calling this again updates the tracked bytes.
    pub(crate) fn mark_emitting(&mut self, held: usize) {
        let mut state = self.active_partitions.state.lock();
        match self.emitting_held {
            Some(prev) => {
                state.emitting_held = state
                    .emitting_held
                    .saturating_sub(prev)
                    .saturating_add(held);
                self.emitting_held = Some(held);
            }
            None if state.active > state.emitting => {
                state.emitting += 1;
                state.emitting_held = state.emitting_held.saturating_add(held);
                self.emitting_held = Some(held);
            }
            // Executing partitions again without `reset_state` can leave
            // `active` at zero or below the number of live callers.
            None => {}
        }
    }
}

impl Drop for ActivePartitionGuard {
    fn drop(&mut self) {
        let mut state = self.active_partitions.state.lock();
        if let Some(held) = self.emitting_held.take() {
            state.emitting = state.emitting.saturating_sub(1);
            state.emitting_held = state.emitting_held.saturating_sub(held);
        }
        // Executing partitions again without `reset_state` finds the count
        // already at zero and keeps it there.
        state.active = state.active.saturating_sub(1);
    }
}

/// Leave memory for others sharing the execution pool by limiting extra
/// read buffers and runs beyond the minimum.
#[derive(Debug, Clone)]
pub(crate) struct FanInHeadroom {
    /// The execution pool: the parent of the merge pool when there is one.
    pub(crate) pool: Arc<dyn MemoryPool>,
    /// Active and emitting partitions of the owning sort sharing `pool`,
    /// this one included.
    pub(crate) active_partitions: Arc<ActivePartitions>,
}

impl FanInHeadroom {
    /// Whether another consumer may need the pool: another active sibling
    /// partition exists, or the pool holds more than the `owned` bytes this
    /// merge holds in it.
    fn is_contended(&self, owned: usize) -> bool {
        self.active_partitions.snapshot().0 > 1 || self.pool.reserved() > owned
    }

    /// Cap extra read buffers and runs at this partition's share of a finite
    /// pool plus an equal slice (across waiting siblings) of any part of the
    /// emitting siblings' shares they do not hold, or `owned` if larger.
    /// Emitting siblings already have their final buffers, so only siblings
    /// that have not merged yet need their full `limit / active` share;
    /// dividing the unused remainder by `waiting = active - emitting` prevents
    /// concurrent pending merges from double-borrowing it while still letting
    /// the last waiting partition use the full remainder.
    fn per_partition_cap(&self, owned: usize) -> Option<usize> {
        let MemoryLimit::Finite(limit) = self.pool.memory_limit() else {
            return None;
        };
        let (active, emitting, emitting_held) = self.active_partitions.snapshot();
        if active <= 1 {
            return None;
        }
        let share = limit / active;
        let waiting = active.saturating_sub(emitting).max(1);
        let unused = emitting.saturating_mul(share).saturating_sub(emitting_held);
        Some(share.saturating_add(unused / waiting).max(owned))
    }
}

/// Fixed for one merge pass, including retries with fewer read buffers.
struct SpillMergeBudget {
    initial_reservation: usize,
    owned: usize,
    fan_in_contended: bool,
    per_partition_cap: Option<usize>,
}

/// Merges a stream of sorted cursors and record batches into a single sorted stream
///
/// This is a wrapper around [`SortPreservingMergeStream`](crate::sorts::merge::SortPreservingMergeStream)
/// that provide it the sorted streams/files to merge while making sure we can merge them in memory.
/// In case we can't merge all of them in a single pass we will spill the intermediate results to disk
/// and repeat the process.
///
/// ## High level Algorithm
/// 1. Get the maximum amount of sorted in-memory streams and spill files we can merge with the available memory
/// 2. Sort them to a sorted stream
/// 3. Do we have more spill files to merge?
///  - Yes: write that sorted stream to a spill file,
///    add that spill file back to the spill files to merge and
///    repeat the process
///
///  - No: return that sorted stream as the final output stream
///
/// ```text
/// Initial State: Multiple sorted streams + spill files
///      ┌───────────┐
///      │  Phase 1  │
///      └───────────┘
/// ┌──Can hold in memory─┐
/// │   ┌──────────────┐  │
/// │   │  In-memory   │
/// │   │sorted stream │──┼────────┐
/// │   │      1       │  │        │
///     └──────────────┘  │        │
/// │   ┌──────────────┐  │        │
/// │   │  In-memory   │           │
/// │   │sorted stream │──┼────────┤
/// │   │      2       │  │        │
///     └──────────────┘  │        │
/// │   ┌──────────────┐  │        │
/// │   │  In-memory   │           │
/// │   │sorted stream │──┼────────┤
/// │   │      3       │  │        │
///     └──────────────┘  │        │
/// │   ┌──────────────┐  │        │            ┌───────────┐
/// │   │ Sorted Spill │           │            │  Phase 2  │
/// │   │    file 1    │──┼────────┤            └───────────┘
/// │   └──────────────┘  │        │
///  ──── ──── ──── ──── ─┘        │       ┌──Can hold in memory─┐
///                                │       │                     │
///     ┌──────────────┐           │       │   ┌──────────────┐
///     │ Sorted Spill │           │       │   │ Sorted Spill │  │
///     │    file 2    │──────────────────────▶│    file 2    │──┼─────┐
///     └──────────────┘           │           └──────────────┘  │     │
///     ┌──────────────┐           │       │   ┌──────────────┐  │     │
///     │ Sorted Spill │           │       │   │ Sorted Spill │        │
///     │    file 3    │──────────────────────▶│    file 3    │──┼─────┤
///     └──────────────┘           │       │   └──────────────┘  │     │
///     ┌──────────────┐           │           ┌──────────────┐  │     │
///     │ Sorted Spill │           │       │   │ Sorted Spill │  │     │
///     │    file 4    │──────────────────────▶│    file 4    │────────┤          ┌───────────┐
///     └──────────────┘           │       │   └──────────────┘  │     │          │  Phase 3  │
///                                │       │                     │     │          └───────────┘
///                                │        ──── ──── ──── ──── ─┘     │     ┌──Can hold in memory─┐
///                                │                                   │     │                     │
///     ┌──────────────┐           │           ┌──────────────┐        │     │  ┌──────────────┐
///     │ Sorted Spill │           │           │ Sorted Spill │        │     │  │ Sorted Spill │   │
///     │    file 5    │──────────────────────▶│    file 5    │────────────────▶│    file 5    │───┼───┐
///     └──────────────┘           │           └──────────────┘        │     │  └──────────────┘   │   │
///                                │                                   │     │                     │   │
///                                │           ┌──────────────┐        │     │  ┌──────────────┐       │
///                                │           │ Sorted Spill │        │     │  │ Sorted Spill │   │   │       ┌── ─── ─── ─── ─── ─── ─── ──┐
///                                └──────────▶│    file 6    │────────────────▶│    file 6    │───┼───┼──────▶         Output Stream
///                                            └──────────────┘        │     │  └──────────────┘   │   │       └── ─── ─── ─── ─── ─── ─── ──┘
///                                                                    │     │                     │   │
///                                                                    │     │  ┌──────────────┐       │
///                                                                    │     │  │ Sorted Spill │   │   │
///                                                                    └───────▶│    file 7    │───┼───┘
///                                                                          │  └──────────────┘   │
///                                                                          │                     │
///                                                                          └─ ──── ──── ──── ────
/// ```
///
/// ## Memory Management Strategy
///
/// This multi-level merge make sure that we can handle any amount of data to sort as long as
/// we have enough memory to merge at least 2 streams at a time, even when individual record
/// batches are skewed (very wide).
///
/// 1. **Worst-Case Memory Reservation**: Reserves memory based on the largest
///    batch size encountered in each spill file to merge, ensuring sufficient memory is always
///    available during merge operations.
/// 2. **Adaptive Buffer Sizing**: Reduces buffer sizes when memory is constrained
/// 3. **Spill-to-Disk**: Spill to disk when we cannot merge all files in memory
/// 4. **Re-spilling Skewed Runs**: If even at the smallest read-buffer size we still cannot
///    reserve memory for the minimum of 2 streams - because a single run's largest batch is so
///    wide that two streams' worth of reservation exceeds the budget - the larger of the two
///    runs is re-spilled with each batch sliced in half. This shrinks its largest batch,
///    lowering the per-stream reservation, and the merge pass is retried. The re-spilled run
///    is tracked alongside a per-run batch-size limit equal to half the batch size it was
///    written with, so any later merge that includes it caps its output batch size to match -
///    otherwise the merged run could rebuild a full-size batch and reintroduce the skew.
///    Crucially the global merge batch size is *not* lowered, so re-spilling more than one run
///    does not compound the reduction. If a batch cannot be split any further (a single row
///    wider than the budget), the merge surfaces `ResourcesExhausted` instead of looping
///    forever.
pub(crate) struct MultiLevelMergeBuilder {
    spill_manager: SpillManager,
    schema: SchemaRef,
    /// Sorted runs still to be merged. Each run is paired with the batch-size limit a
    /// merge consuming it must cap its output at. Runs written at the full batch size
    /// carry `batch_size`. A run re-spilled smaller to resolve skew carries its halved
    /// limit (see [`Self::split_spill_file_in_half`]). Tracking it here keeps this limit
    /// out of the public [`SortedSpillFile`], so no external caller has to set it.
    sorted_spill_files: Vec<(SortedSpillFile, usize)>,
    sorted_streams: Vec<SendableRecordBatchStream>,
    expr: LexOrdering,
    metrics: BaselineMetrics,
    batch_size: usize,
    /// See [`StreamingMergeBuilder::with_max_batch_bytes`]
    max_batch_bytes: Option<usize>,
    reservation: MemoryReservation,
    /// Workspace retained across retries and intermediate spill passes.
    merge_pool: Option<Arc<MergeMemoryPool>>,
    /// Leave memory for the aggregate consuming the merged spill rows.
    reserve_replay_headroom: bool,
    /// When set and the pool is shared, seat runs beyond the minimum two only
    /// if the pool can admit their buffers plus as much again as they exceed
    /// the retained workspace, and while sibling partitions remain active also
    /// cap extra read buffers and runs at this partition's share of a finite
    /// pool (plus unused share from emitting siblings) or the retained
    /// workspace, whichever is larger.
    fan_in_headroom: Option<FanInHeadroom>,
    /// Tracks this partition in [`FanInHeadroom::active_partitions`] until the
    /// final stream finishes, errors, or drops.
    active_partition: Option<ActivePartitionGuard>,
    /// Avoid merging more runs than needed before the final replay pass.
    size_intermediate_merges: bool,
    fetch: Option<usize>,
    enable_round_robin_tie_breaker: bool,
}

impl Debug for MultiLevelMergeBuilder {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "MultiLevelMergeBuilder")
    }
}

impl MultiLevelMergeBuilder {
    #[expect(clippy::too_many_arguments)]
    pub(crate) fn new(
        spill_manager: SpillManager,
        schema: SchemaRef,
        sorted_spill_files: Vec<SortedSpillFile>,
        sorted_streams: Vec<SendableRecordBatchStream>,
        expr: LexOrdering,
        metrics: BaselineMetrics,
        batch_size: usize,
        reservation: MemoryReservation,
        fetch: Option<usize>,
        enable_round_robin_tie_breaker: bool,
    ) -> Self {
        Self {
            spill_manager,
            schema,
            // Initial runs are written at the full batch size, so they impose no cap
            // on later merges - record `batch_size` as their (unconstrained) limit.
            sorted_spill_files: sorted_spill_files
                .into_iter()
                .map(|file| (file, batch_size))
                .collect(),
            sorted_streams,
            expr,
            metrics,
            batch_size,
            max_batch_bytes: None,
            reservation,
            merge_pool: None,
            reserve_replay_headroom: false,
            fan_in_headroom: None,
            active_partition: None,
            size_intermediate_merges: false,
            enable_round_robin_tie_breaker,
            fetch,
        }
    }

    pub(super) fn with_merge_pool(mut self, pool: Option<Arc<MergeMemoryPool>>) -> Self {
        self.merge_pool = pool;
        self
    }

    /// Applies [`StreamingMergeBuilder::with_max_batch_bytes`] to every pass,
    /// including the passes whose output is spilled again.
    pub(super) fn with_max_batch_bytes(mut self, max_batch_bytes: Option<usize>) -> Self {
        self.max_batch_bytes = max_batch_bytes;
        self
    }

    /// Leave replay headroom while selecting merge buffers. Temporary splitting
    /// workspace can still use the full pool because replay has not started.
    pub(super) fn with_replay_headroom(mut self, reserve: bool) -> Self {
        self.reserve_replay_headroom = reserve;
        self
    }

    /// Limit extra read buffers and runs beyond the minimum while the pool is
    /// shared. The minimum merge with one read buffer per run needs only the
    /// pool's approval.
    pub(super) fn with_fan_in_headroom(
        mut self,
        headroom: Option<FanInHeadroom>,
    ) -> Self {
        self.fan_in_headroom = headroom;
        self
    }

    pub(super) fn with_active_partition(
        mut self,
        guard: Option<ActivePartitionGuard>,
    ) -> Self {
        self.active_partition = guard;
        self
    }

    pub(super) fn with_intermediate_merge_sizing(
        mut self,
        min_spill_batch_rows: Option<usize>,
    ) -> Self {
        // Short inputs can produce larger batches when merged, reducing the next
        // pass's fan-in. Fetch can also leave intermediate runs with short batches.
        self.size_intermediate_merges = self.fetch.is_none()
            && min_spill_batch_rows.is_some_and(|rows| rows >= self.batch_size);
        self
    }

    pub(crate) fn create_spillable_merge_stream(self) -> SendableRecordBatchStream {
        Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            futures::stream::once(self.create_stream()).try_flatten(),
        ))
    }

    async fn create_stream(mut self) -> Result<SendableRecordBatchStream> {
        let mut allow_minimum_without_headroom = false;
        loop {
            let (mut stream, batch_size_limit, reserved_bytes) = match self
                .merge_sorted_runs_within_mem_limit(allow_minimum_without_headroom)?
            {
                MergeStep::Stream {
                    stream,
                    batch_size_limit,
                    reserved_bytes,
                } => (stream, batch_size_limit, reserved_bytes),
                MergeStep::SplitThenRetry(index) => {
                    // Couldn't reserve memory for the minimum of 2 streams. Re-spill
                    // the larger of the two we're trying to merge with half its batch
                    // size so its largest batch shrinks, lowering the per-stream
                    // reservation, then retry. Makes the merge resilient to skewed
                    // (very wide) rows.
                    let retry_unsplittable =
                        self.reserve_replay_headroom && !allow_minimum_without_headroom;
                    if !self
                        .split_spill_file_in_half(index, retry_unsplittable)
                        .await?
                    {
                        // A single row may prevent leaving replay headroom while
                        // the minimum merge still fits the actual shared pool.
                        allow_minimum_without_headroom = true;
                    }
                    continue;
                }
            };
            allow_minimum_without_headroom = false;

            // TODO - add a threshold for number of files to disk even if empty and reading from disk so
            //        we can avoid the memory reservation

            // If no spill files are left, we can return the stream as this is the last sorted run
            // TODO - We can write to disk before reading it back to avoid having multiple streams in memory
            if self.sorted_spill_files.is_empty() {
                assert!(
                    self.sorted_streams.is_empty(),
                    "We should not have any sorted streams left"
                );

                // The final pass has its buffer budget and needs no future spill
                // workspace. Keep live reservations, but release the idle floor.
                if let Some(pool) = &self.merge_pool {
                    pool.release_unused();
                }

                if let Some(mut guard) = self.active_partition.take() {
                    guard.mark_emitting(reserved_bytes);
                    stream = Box::pin(RecordBatchStreamAdapter::new(
                        Arc::clone(&self.schema),
                        stream.inspect(move |_| {
                            let _ = &guard;
                        }),
                    ));
                }

                return Ok(stream);
            }

            // Need to sort to a spill file
            let Some((spill_file, max_record_batch_memory, max_batch_rows)) = self
                .spill_manager
                .spill_record_batch_stream_and_return_max_batch_stats(
                    &mut stream,
                    "MultiLevelMergeBuilder intermediate spill",
                )
                .await?
            else {
                continue;
            };

            // Offset overflow can flush partial batches even without a fetch limit.
            // Keep sizing disabled once a run cannot fill its output batch limit.
            self.size_intermediate_merges &= max_batch_rows >= batch_size_limit;

            // Add the spill file paired with the batch-size limit of the merge that
            // produced it: if that merge consumed a shrunk (skew-resolved) run, its
            // output was capped and this intermediate run is likewise capped, so a
            // later pass that re-merges it won't rebuild an oversized batch.
            self.sorted_spill_files.push((
                SortedSpillFile {
                    file: spill_file,
                    max_record_batch_memory,
                },
                batch_size_limit,
            ));
        }
    }

    /// This tries to create a stream that merges the most sorted streams and sorted spill files
    /// as possible within the memory limit.
    fn merge_sorted_runs_within_mem_limit(
        &mut self,
        allow_minimum_without_headroom: bool,
    ) -> Result<MergeStep> {
        match (self.sorted_spill_files.len(), self.sorted_streams.len()) {
            // No data so empty batch
            (0, 0) => {
                let empty_stream =
                    Box::pin(EmptyRecordBatchStream::new(Arc::clone(&self.schema)));
                Ok(MergeStep::Stream {
                    stream: self.observe_output(empty_stream),
                    batch_size_limit: self.batch_size,
                    reserved_bytes: 0,
                })
            }

            // Only in-memory stream, return that
            (0, 1) => {
                let output_stream = self.sorted_streams.remove(0);
                Ok(MergeStep::Stream {
                    stream: self.observe_output(output_stream),
                    batch_size_limit: self.batch_size,
                    reserved_bytes: 0,
                })
            }

            // Only single sorted spill file so return it
            (1, 0) => {
                let (spill_file, batch_size) = self.sorted_spill_files.remove(0);

                // Not reserving any memory for this disk as we are not holding it in memory
                let output_stream = self
                    .spill_manager
                    .read_spill_as_stream(spill_file.file, None)?;

                Ok(MergeStep::Stream {
                    stream: self.observe_output(output_stream),
                    batch_size_limit: batch_size,
                    reserved_bytes: 0,
                })
            }

            // Only in memory streams, so merge them all in a single pass. In-memory
            // runs are never shrunk for skew, so this merge runs at the full batch
            // size and its output carries no limit.
            (0, _) => {
                let reserved_bytes = self.reservation.size();
                let sorted_stream = mem::take(&mut self.sorted_streams);
                // No need to wrap with observed stream since merge sort will update the observed metrics
                Ok(MergeStep::Stream {
                    stream: self.create_new_merge_sort(
                        sorted_stream,
                        // If we have no sorted spill files left, this is the last run
                        true,
                        true,
                        self.batch_size,
                    )?,
                    batch_size_limit: self.batch_size,
                    reserved_bytes,
                })
            }

            // Need to merge multiple streams
            (_, _) => {
                // Transfer any pre-reserved bytes (from sort_spill_reservation_bytes)
                // to the merge memory reservation. This prevents starvation when
                // concurrent sort partitions compete for pool memory: the pre-reserved
                // bytes cover spill file buffer reservations without additional pool
                // allocation.
                let mut memory_reservation = self.reservation.take();

                // Compute the minimum before taking the in-memory streams so that, if we
                // need to re-spill and retry, `self.sorted_streams` is left untouched.
                let minimum_number_of_required_streams =
                    2_usize.saturating_sub(self.sorted_streams.len());

                let (mut sorted_spill_files, buffer_size) = match self
                    .get_sorted_spill_files_to_merge(
                        2,
                        // we must have at least 2 streams to merge
                        minimum_number_of_required_streams,
                        &mut memory_reservation,
                        allow_minimum_without_headroom,
                    )? {
                    SpillFilesToMerge::Ready(sorted_spill_files, buffer_size) => {
                        (sorted_spill_files, buffer_size)
                    }
                    // Not enough memory to seat 2 streams. Re-spill the blocking file
                    // smaller and retry. The local reservation drops here and
                    // `self.sorted_streams` is untouched.
                    SpillFilesToMerge::SplitThenRetry(index) => {
                        return Ok(MergeStep::SplitThenRetry(index));
                    }
                };

                if self.size_intermediate_merges
                    && self.sorted_streams.is_empty()
                    && !self.sorted_spill_files.is_empty()
                {
                    // The next admission starts with two read buffers per run.
                    // Fit both those buffers and any replay headroom in the
                    // existing grant: another partition may take every spare
                    // byte while this intermediate pass writes to disk.
                    let final_fan_in = sorted_spill_files.len() * buffer_size / 2;
                    let final_fan_in = if self.reserve_replay_headroom {
                        final_fan_in / 2
                    } else {
                        final_fan_in
                    };
                    let needed = self.sorted_spill_files.len() + sorted_spill_files.len()
                        - final_fan_in
                        + 1;
                    if needed < sorted_spill_files.len() {
                        let (first, first_limit) = &sorted_spill_files[0];
                        // A wider pending run or a smaller output batch limit can
                        // change the next pass's fan-in and add intermediate work.
                        // Apply this sizing heuristic only to uniform run budgets.
                        let uniform_runs = sorted_spill_files
                            .iter()
                            .chain(&self.sorted_spill_files)
                            .all(|(file, limit)| {
                                file.max_record_batch_memory
                                    == first.max_record_batch_memory
                                    && limit == first_limit
                            });
                        if uniform_runs {
                            let unused = sorted_spill_files.split_off(needed);
                            self.sorted_spill_files.splice(0..0, unused);
                            // Keep the grant through intermediate EOF and the
                            // spill write, then transfer it to the next admission.
                            // This does not reserve additional pool memory.
                            self.reservation = memory_reservation.take();
                        }
                    }
                }

                // Don't account for existing streams memory
                // as we are not holding the memory for them
                let mut sorted_streams = mem::take(&mut self.sorted_streams);

                let is_only_merging_memory_streams = sorted_spill_files.is_empty();

                // If no spill files were selected (e.g. all too large for
                // available memory but enough in-memory streams exist),
                // return the pre-reserved bytes to self.reservation so
                // create_new_merge_sort can transfer them to the merge
                // stream's BatchBuilder.
                if is_only_merging_memory_streams {
                    mem::swap(&mut self.reservation, &mut memory_reservation);
                }

                // Cap the merge output at the smallest limit among the runs we're
                // about to merge. Runs that were shrunk for skew carry a smaller limit,
                // if none do, every run carries `self.batch_size` and the merge runs at
                // the full batch size. The output stream is tagged with the same limit
                // (see the `MergeStep::Stream` returns below) so a re-spilled
                // intermediate run stays shrunk and won't rebuild an oversized batch on
                // a later pass.
                let mut output_batch_size = self.batch_size;
                for (spill, batch_size_limit) in sorted_spill_files {
                    let stream = self
                        .spill_manager
                        .clone()
                        .with_batch_read_buffer_capacity(buffer_size)
                        .read_spill_as_stream(
                            spill.file,
                            Some(spill.max_record_batch_memory),
                        )?;
                    output_batch_size = output_batch_size.min(batch_size_limit);
                    sorted_streams.push(stream);
                }
                let merge_sort_stream = self.create_new_merge_sort(
                    sorted_streams,
                    // If we have no sorted spill files left, this is the last run
                    self.sorted_spill_files.is_empty(),
                    is_only_merging_memory_streams,
                    output_batch_size,
                )?;

                // If we're only merging memory streams, we don't need to attach the memory reservation
                // as it's empty
                if is_only_merging_memory_streams {
                    assert_eq!(
                        memory_reservation.size(),
                        0,
                        "when only merging memory streams, we should not have any memory reservation and let the merge sort handle the memory"
                    );
                    let reserved_bytes = self.reservation.size();
                    Ok(MergeStep::Stream {
                        stream: merge_sort_stream,
                        batch_size_limit: output_batch_size,
                        reserved_bytes,
                    })
                } else {
                    let reserved_bytes = memory_reservation.size();
                    let active_partition = if self.sorted_spill_files.is_empty() {
                        if let Some(pool) = &self.merge_pool {
                            pool.release_unused();
                        }
                        self.active_partition.take().map(|mut guard| {
                            guard.mark_emitting(reserved_bytes);
                            guard
                        })
                    } else {
                        None
                    };
                    // Attach the memory reservation to the stream to make sure we have enough memory
                    // throughout the merge process as we bypassed the memory pool for the merge sort stream
                    Ok(MergeStep::Stream {
                        stream: Box::pin(StreamAttachedReservation::new(
                            merge_sort_stream,
                            memory_reservation,
                            active_partition,
                        )),
                        batch_size_limit: output_batch_size,
                        reserved_bytes,
                    })
                }
            }
        }
    }

    fn create_new_merge_sort(
        &mut self,
        streams: Vec<SendableRecordBatchStream>,
        is_output: bool,
        all_in_memory: bool,
        output_batch_size: usize,
    ) -> Result<SendableRecordBatchStream> {
        let mut builder = StreamingMergeBuilder::new()
            .with_schema(Arc::clone(&self.schema))
            .with_expressions(&self.expr)
            .with_batch_size(output_batch_size)
            .with_fetch(self.fetch)
            .with_metrics(if is_output {
                // Only add the metrics to the last run
                self.metrics.clone()
            } else {
                self.metrics.intermediate()
            })
            .with_round_robin_tie_breaker(self.enable_round_robin_tie_breaker)
            .with_streams(streams)
            .with_max_batch_bytes(self.max_batch_bytes);

        if !all_in_memory {
            // Don't track memory used by this stream as we reserve that memory by worst case sceneries
            // (reserving memory for the biggest batch in each stream)
            // TODO - avoid this hack as this can be broken easily when `SortPreservingMergeStream`
            //        changes the implementation to use more/less memory
            builder = builder.with_bypass_mempool();
        } else {
            // If we are only merging in-memory streams, we need to use the memory reservation
            // because we don't know the maximum size of the batches in the streams.
            // Use take() to transfer any pre-reserved bytes so the merge can use them
            // as its initial budget without additional pool allocation.
            builder = builder.with_reservation(self.reservation.take());
        }

        builder.build()
    }

    /// Select runs and a read buffer length for one merge pass.
    fn get_sorted_spill_files_to_merge(
        &mut self,
        buffer_len: usize,
        minimum_number_of_required_streams: usize,
        reservation: &mut MemoryReservation,
        allow_minimum_without_headroom: bool,
    ) -> Result<SpillFilesToMerge> {
        assert_ne!(buffer_len, 0, "Buffer length must be greater than 0");
        // A retry can reuse buffers already granted to this pass. Counting
        // them as retained workspace would understate the headroom it needs.
        let initial_reservation = reservation.size();
        let owned = self
            .merge_pool
            .as_ref()
            .map_or(initial_reservation, |pool| pool.reserved());
        let headroom = self
            .fan_in_headroom
            .as_ref()
            .filter(|headroom| headroom.is_contended(owned));
        let budget = SpillMergeBudget {
            initial_reservation,
            owned,
            fan_in_contended: headroom.is_some(),
            per_partition_cap: headroom.and_then(|h| h.per_partition_cap(owned)),
        };
        self.select_spill_files(
            buffer_len,
            minimum_number_of_required_streams,
            reservation,
            allow_minimum_without_headroom,
            &budget,
        )
    }

    fn select_spill_files(
        &mut self,
        buffer_len: usize,
        minimum_spills: usize,
        reservation: &mut MemoryReservation,
        allow_minimum_without_headroom: bool,
        budget: &SpillMergeBudget,
    ) -> Result<SpillFilesToMerge> {
        let mut admitted = 0;
        let configured_fan_in = self
            .spill_manager
            .env()
            .disk_manager
            .max_spill_merge_fan_in();
        let max_spill_files = effective_spill_merge_fan_in(configured_fan_in);
        let mut accepted_memory = 0;
        let mut retry = false;

        for (spill, _) in &self.sorted_spill_files {
            let minimum_met = admitted >= minimum_spills;
            if admitted >= max_spill_files
                || (allow_minimum_without_headroom && minimum_met)
            {
                break;
            }

            let per_spill = get_reserved_bytes_for_record_batch_size(
                spill.max_record_batch_memory,
                spill.max_record_batch_memory,
            ) * buffer_len;
            let total_needed = accepted_memory + per_spill;

            // Drop extra read buffers before rewriting runs in an extra pass.
            // With one read buffer per run, allow the minimum merge to exceed
            // the share for progress, but still require the pool to admit it.
            let over_cap = budget
                .per_partition_cap
                .is_some_and(|cap| total_needed > cap);
            if over_cap && (buffer_len > 1 || minimum_met) {
                retry = buffer_len > 1;
                break;
            }

            // If a run cannot shrink, allow only the minimum merge without
            // replay headroom. Use one read buffer per run and still ask the
            // pool for every byte used by the merge.
            let skip_headroom =
                allow_minimum_without_headroom && buffer_len == 1 && !minimum_met;
            let check_headroom = self.reserve_replay_headroom && !skip_headroom;
            let needed = if check_headroom {
                total_needed.checked_mul(2)
            } else if budget.fan_in_contended && minimum_met {
                total_needed.checked_add(total_needed.saturating_sub(budget.owned))
            } else {
                Some(total_needed)
            };
            let admission = match needed {
                Some(bytes) => try_grow_reservation_to_at_least(reservation, bytes),
                None => resources_err!("Spill merge headroom exceeds usize::MAX"),
            };
            match admission {
                Ok(()) => {
                    admitted += 1;
                    accepted_memory = total_needed;
                }
                Err(_) if minimum_met => break,
                Err(_) if buffer_len > 1 => {
                    retry = true;
                    break;
                }
                Err(err) => {
                    if admitted == 0 {
                        if check_headroom {
                            // Replay has not started, so splitting may use the
                            // full pool to leave room for replay afterward.
                            return Ok(SpillFilesToMerge::SplitThenRetry(0));
                        }
                        return Err(err);
                    }

                    // Only one run fits. Split the larger of the first two.
                    let split_index = usize::from(
                        self.sorted_spill_files[1].0.max_record_batch_memory
                            > self.sorted_spill_files[0].0.max_record_batch_memory,
                    );
                    return Ok(SpillFilesToMerge::SplitThenRetry(split_index));
                }
            }
        }

        // Keep the grant across retries so another consumer cannot take it
        // between attempts. An in-memory-only merge inherits its workspace.
        let keep = if retry || admitted == 0 {
            accepted_memory.max(budget.initial_reservation)
        } else {
            accepted_memory
        };
        if reservation.size() > keep {
            reservation.shrink(reservation.size() - keep);
        }
        if retry {
            return self.select_spill_files(
                buffer_len - 1,
                minimum_spills,
                reservation,
                allow_minimum_without_headroom,
                budget,
            );
        }

        let spills = self.sorted_spill_files.drain(..admitted).collect();
        Ok(SpillFilesToMerge::Ready(spills, buffer_len))
    }

    /// Re-spill the spill file at `index` with half its batch size, putting it back
    /// at the same position. We read the file back and re-spill it through the normal
    /// spill API (which owns batch layout), slicing every batch in two, which halves
    /// the largest written batch and so lowers the per-stream merge reservation enough
    /// for the next attempt to seat both streams. One stream's worth of memory is
    /// reserved for the duration and freed afterwards. Makes the merge resilient to skew.
    ///
    /// Instead of halving the *global* merge batch size (which would compound when more
    /// than one run is re-spilled), the shrunk run records its own smaller batch-size
    /// limit (tracked alongside the run in `sorted_spill_files`), so only merges that
    /// actually consume it pay the reduced batch size.
    ///
    /// Returns whether the largest batch shrank. If `retry_unsplittable` is true,
    /// restore an unchanged run for one minimum-merge admission attempt.
    async fn split_spill_file_in_half(
        &mut self,
        index: usize,
        retry_unsplittable: bool,
    ) -> Result<bool> {
        log::debug!(
            "2 spilled streams could not be loaded into memory for merge \
        (requires 2x of the largest batch from both), re-spilling the larger of the two with half \
        the batch size to reduce memory needs for the next merge attempt. the shrunk run carries \
        a halved batch-size limit so only merges consuming it use the smaller batch size"
        );

        // Extract the target in O(1) instead of `remove(index)`, which would shift
        // every following spill file. Swap it to the back and pop it; the matching
        // swap after re-spilling restores the original order, so the vec ends up
        // exactly as it started, just with the target file shrunk.
        // `old_batch_size` is the batch size this run was written with (the full merge
        // batch size unless it was already shrunk once). Halving it caps the next merge
        // that reads this run so the merged output can't rebuild a full-size batch.
        let last = self.sorted_spill_files.len() - 1;
        self.sorted_spill_files.swap(index, last);
        let (mut target, old_batch_size) = self
            .sorted_spill_files
            .pop()
            .expect("index is in bounds, so the vec is non-empty");
        let old_max = target.max_record_batch_memory;
        let mut max_batch_rows = old_batch_size;

        // Reserve enough to hold a single stream of this file while we re-spill it.
        let reservation = self.reservation.new_empty();
        reservation
            .try_grow(get_reserved_bytes_for_record_batch_size(old_max, old_max))?;

        if self.reserve_replay_headroom {
            // A maximum-sized singleton cannot shrink. Find it without writing
            // another file: the original runs may already fill the disk quota.
            // Use an unbuffered reader so no background read outlives this guard.
            let mut source = self.spill_manager.read_spill_as_stream_unbuffered(
                Arc::clone(&target.file),
                Some(old_max),
            )?;
            let mut all_singletons = true;
            let mut max_is_singleton = false;
            let mut decoded_max = 0;
            max_batch_rows = 0;
            while let Some(batch) = source.next().await {
                let batch = batch?;
                max_batch_rows = max_batch_rows.max(batch.num_rows());
                all_singletons &= batch.num_rows() == 1;
                decoded_max = decoded_max.max(batch.get_sliced_size()?);
                if batch.num_rows() == 1
                    && gc_view_arrays(&batch)?.get_sliced_size()? >= old_max
                {
                    max_is_singleton = true;
                    break;
                }
            }
            // IPC can discard spare view-buffer capacity included in `old_max`.
            // A complete scan can correct that estimate without rewriting the
            // file. Use decoded buffers without GC, as the merge retains them.
            let shrank = !max_is_singleton && decoded_max < old_max;
            if shrank || all_singletons || max_is_singleton {
                if !shrank && !retry_unsplittable {
                    return resources_err!(
                        "Cannot merge sorted runs: a single record batch of {old_max} bytes \
                         exceeds the available merge memory and cannot be split further"
                    );
                }
                if shrank {
                    target.max_record_batch_memory = decoded_max;
                }
                let batch_size_limit = if all_singletons || max_is_singleton {
                    1
                } else {
                    old_batch_size.min(max_batch_rows).max(1)
                };
                self.sorted_spill_files.push((target, batch_size_limit));
                self.sorted_spill_files.swap(index, last);
                return Ok(shrank);
            }
        }

        let source = self
            .spill_manager
            .read_spill_as_stream(target.file, Some(old_max))?;
        // Re-spill with half the batch size: slice every batch in two. The spill
        // writer owns the batch layout, we only change how many rows per batch.
        let mut halved: SendableRecordBatchStream =
            Box::pin(RecordBatchStreamAdapter::new(
                Arc::clone(&self.schema),
                source.flat_map(|batch| {
                    futures::stream::iter(match batch {
                        Ok(batch) => split_batch_in_half(batch)
                            .into_iter()
                            .map(Ok)
                            .collect::<Vec<_>>(),
                        Err(e) => vec![Err(e)],
                    })
                }),
            ));

        let result = self
            .spill_manager
            .spill_record_batch_stream_and_return_max_batch_stats(
                &mut halved,
                "MultiLevelMergeBuilder split skewed spill",
            )
            .await?;

        reservation.free();

        let Some((file, new_max, new_max_batch_rows)) = result else {
            return internal_err!("re-spilling a skewed spill file produced no data");
        };

        // If halving cannot reduce the largest batch, only a requested retry
        // against the actual pool can make progress. The caller permits that
        // retry once before surfacing this error.
        let shrank = new_max < old_max;
        if !shrank && !retry_unsplittable {
            return resources_err!(
                "Cannot merge sorted runs: a single record batch of {old_max} bytes \
                 exceeds the available merge memory and cannot be split further"
            );
        }

        // Record the halved batch size as a *per-run* limit rather than lowering the
        // global batch size. Merges that don't touch this run keep the full batch
        // size. a merge that reads it caps its output at this limit so the merged run
        // can't rebuild a full-size batch and reintroduce the skew. Actual batches
        // can be shorter than the configured limit; use their size so the merge
        // cannot accumulate extra split batches outside its reservation.
        let new_batch_size_limit = if shrank {
            (old_batch_size / 2).min(max_batch_rows.div_ceil(2)).max(1)
        } else {
            // Skipping headroom only covers indivisible input rows, not a
            // larger output batch formed by concatenating those rows.
            1
        };
        self.size_intermediate_merges &= new_max_batch_rows >= new_batch_size_limit;

        // Push the re-spilled (smaller) file and swap it back into `index`, undoing
        // the swap-to-back above so the order is preserved.
        self.sorted_spill_files.push((
            SortedSpillFile {
                file,
                max_record_batch_memory: new_max,
            },
            new_batch_size_limit,
        ));
        let last = self.sorted_spill_files.len() - 1;
        self.sorted_spill_files.swap(index, last);

        Ok(shrank)
    }

    fn observe_output(
        &self,
        stream: SendableRecordBatchStream,
    ) -> SendableRecordBatchStream {
        Box::pin(ObservedStream::new(stream, self.metrics.clone(), None))
    }
}

/// Outcome of trying to reserve memory for one multi-level merge pass.
enum SpillFilesToMerge {
    /// Enough memory: the spill files to read this pass (each paired with its
    /// batch-size limit) and the read-ahead buffer size.
    Ready(Vec<(SortedSpillFile, usize)>, usize),
    /// Could not seat the minimum of 2 streams. Re-spill the spill file at this index
    /// with a smaller (halved) batch size, then retry the pass.
    SplitThenRetry(usize),
}

/// What one iteration of the multi-level merge loop should do next.
enum MergeStep {
    /// A merged stream is ready to be consumed (and possibly spilled back).
    Stream {
        stream: SendableRecordBatchStream,
        /// The batch-size limit to stamp on the run if this stream is re-spilled as an
        /// intermediate result: the batch size its merge ran at. It equals the full
        /// merge batch size unless the merge consumed a skew-resolved run, in which
        /// case it is that run's smaller limit so the re-spilled result stays capped
        /// and can't rebuild an oversized batch.
        batch_size_limit: usize,
        /// Bytes held by this stream's reservation in the execution pool.
        reserved_bytes: usize,
    },
    /// Re-spill the spill file at this index smaller, then retry the merge step.
    SplitThenRetry(usize),
}

/// Slice `batch` into two row-halves so a re-spill writes batches half the size.
fn split_batch_in_half(batch: RecordBatch) -> Vec<RecordBatch> {
    let num_rows = batch.num_rows();
    if num_rows <= 1 {
        return vec![batch];
    }
    let mid = num_rows / 2;
    vec![batch.slice(0, mid), batch.slice(mid, num_rows - mid)]
}

fn effective_spill_merge_fan_in(configured_fan_in: usize) -> usize {
    if configured_fan_in == 0 {
        usize::MAX
    } else {
        configured_fan_in.max(2)
    }
}

struct StreamAttachedReservation {
    stream: SendableRecordBatchStream,
    reservation: MemoryReservation,
    /// Dropped only after `reservation` is freed (both on completion/error and
    /// on drop), so siblings never see the partition leave before its memory
    /// returns to the pool.
    active_partition: Option<ActivePartitionGuard>,
}

impl StreamAttachedReservation {
    fn new(
        stream: SendableRecordBatchStream,
        reservation: MemoryReservation,
        active_partition: Option<ActivePartitionGuard>,
    ) -> Self {
        Self {
            stream,
            reservation,
            active_partition,
        }
    }
}

impl Stream for StreamAttachedReservation {
    type Item = Result<RecordBatch>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        let res = self.stream.poll_next_unpin(cx);

        match res {
            Poll::Ready(res) => {
                match res {
                    Some(Ok(batch)) => Poll::Ready(Some(Ok(batch))),
                    Some(Err(err)) => {
                        // Had an error so drop the data
                        self.reservation.free();
                        self.active_partition.take();
                        Poll::Ready(Some(Err(err)))
                    }
                    None => {
                        // Stream is done so free the memory
                        self.reservation.free();
                        self.active_partition.take();

                        Poll::Ready(None)
                    }
                }
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl RecordBatchStream for StreamAttachedReservation {
    fn schema(&self) -> SchemaRef {
        self.stream.schema()
    }
}

#[cfg(test)]
#[path = "multi_level_merge/intermediate_sizing_tests.rs"]
mod intermediate_sizing_tests;

#[cfg(test)]
mod tests {
    use super::*;

    use crate::expressions::PhysicalSortExpr;
    use arrow::array::{AsArray, Int64Array};
    use arrow::compute::concat_batches;
    use arrow::datatypes::{DataType, Field, Int64Type, Schema};
    use datafusion_execution::memory_pool::{
        FairSpillPool, GreedyMemoryPool, MemoryConsumer, MemoryPool, UnboundedMemoryPool,
    };
    use datafusion_execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
    use datafusion_physical_expr::expressions::{Column, col};
    use datafusion_physical_expr_common::metrics::{
        ExecutionPlanMetricsSet, SpillMetrics,
    };

    pub(super) fn test_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]))
    }

    pub(super) fn build_spill_manager(
        env: &Arc<RuntimeEnv>,
        schema: &SchemaRef,
    ) -> SpillManager {
        SpillManager::new(
            Arc::clone(env),
            SpillMetrics::new(&ExecutionPlanMetricsSet::new(), 0),
            Arc::clone(schema),
        )
    }

    /// Spill `values` (which must already be sorted) as a single sorted run and
    /// return it as a `SortedSpillFile` carrying its recorded largest-batch memory.
    pub(super) fn make_sorted_spill_file(
        spill_manager: &SpillManager,
        schema: &SchemaRef,
        values: Vec<i64>,
    ) -> SortedSpillFile {
        let batch = RecordBatch::try_new(
            Arc::clone(schema),
            vec![Arc::new(Int64Array::from(values))],
        )
        .unwrap();
        let batches: Vec<Result<RecordBatch>> = vec![Ok(batch)];
        let (file, max_record_batch_memory) = spill_manager
            .spill_record_batch_iter_and_return_max_batch_memory(
                batches.into_iter(),
                "test input run",
            )
            .unwrap()
            .expect("spill should produce a file");
        SortedSpillFile {
            file,
            max_record_batch_memory,
        }
    }

    pub(super) fn build_merge_builder(
        spill_manager: SpillManager,
        schema: SchemaRef,
        sorted_spill_files: Vec<SortedSpillFile>,
        pool: &Arc<dyn MemoryPool>,
        batch_size: usize,
    ) -> MultiLevelMergeBuilder {
        let reservation = MemoryConsumer::new("test merge").register(pool);
        let expr: LexOrdering =
            [PhysicalSortExpr::new_default(Arc::new(Column::new("x", 0)))].into();
        MultiLevelMergeBuilder::new(
            spill_manager,
            schema,
            sorted_spill_files,
            vec![],
            expr,
            BaselineMetrics::new(&ExecutionPlanMetricsSet::new(), 0),
            batch_size,
            reservation,
            None,
            false,
        )
    }

    #[rstest::rstest]
    #[case::full_batches(8, 128, 6)]
    #[case::replay_headroom_limits_sizing(9, 128, 7)]
    #[case::unchanged_selection(13, 128, 7)]
    #[case::short_batches(9, 64, 7)]
    #[tokio::test]
    async fn intermediate_merge_sizing_preserves_final_output(
        #[values(false, true)] size_intermediate_merges: bool,
        #[case] runs: usize,
        #[case] rows: usize,
        #[case] sized_intermediate_inputs: usize,
    ) -> Result<()> {
        let env = Arc::new(RuntimeEnv::default());
        let schema = test_schema();
        let spill_manager = build_spill_manager(&env, &schema);
        let spilled_rows = spill_manager.metrics.spilled_rows.clone();
        let files: Vec<_> = (0..runs)
            .map(|run| {
                make_sorted_spill_file(
                    &spill_manager,
                    &schema,
                    (0..rows).map(|row| (row * runs + run) as i64).collect(),
                )
            })
            .collect();
        let batch_memory = files[0].max_record_batch_memory;
        // Ordinary admission seats seven inputs with read-ahead and equal replay
        // headroom. The retained buffer grant can admit three final inputs plus
        // their replay headroom, so eight runs need six merged inputs. Nine or
        // thirteen runs require all seven and exercise the unchanged selection.
        // Short input batches can grow when merged, so they must keep the original
        // selection to avoid adding a pass with the larger output batch budget.
        let pool: Arc<dyn MemoryPool> =
            Arc::new(GreedyMemoryPool::new(8 * 7 * batch_memory));
        let mut builder =
            build_merge_builder(spill_manager, Arc::clone(&schema), files, &pool, 128)
                .with_replay_headroom(true);
        if size_intermediate_merges {
            builder = builder.with_intermediate_merge_sizing(Some(rows));
        }
        let stream = builder.create_spillable_merge_stream();
        let batches: Vec<RecordBatch> = stream.try_collect().await?;
        let merged = concat_batches(&schema, &batches)?;
        let expected = Int64Array::from_iter_values(0..(runs * rows) as i64);
        assert_eq!(merged.column(0).as_primitive::<Int64Type>(), &expected);
        let intermediate_inputs = if size_intermediate_merges {
            sized_intermediate_inputs
        } else {
            7
        };
        assert_eq!(spilled_rows.value(), (runs + intermediate_inputs) * rows);
        assert_eq!(pool.reserved(), 0);
        assert_eq!(env.disk_manager.spilling_progress().active_files_count, 0);
        assert_eq!(env.disk_manager.used_disk_space(), 0);
        Ok(())
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn intermediate_merge_sizing_preserves_heterogeneous_runs(
        #[values(false, true)] size_intermediate_merges: bool,
    ) -> Result<()> {
        use arrow::array::StringArray;
        use arrow::buffer::{Buffer, OffsetBuffer};

        let env = Arc::new(RuntimeEnv::default());
        let schema = Arc::new(Schema::new(vec![
            Field::new("x", DataType::Int64, false),
            Field::new("payload", DataType::Utf8, false),
        ]));
        let spill_manager = build_spill_manager(&env, &schema);
        let spilled_rows = spill_manager.metrics.spilled_rows.clone();
        let rows = 128;
        let mut files = Vec::new();
        for run in 0..8 {
            let width = if run == 6 { 256 } else { 16 };
            let payload = StringArray::new(
                OffsetBuffer::new(
                    (0..=rows)
                        .map(|row| (row * width) as i32)
                        .collect::<Vec<_>>()
                        .into(),
                ),
                Buffer::from(vec![b'x'; rows * width]),
                None,
            );
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from_iter_values(
                        (run * rows..(run + 1) * rows).map(|value| value as i64),
                    )),
                    Arc::new(payload),
                ],
            )?;
            let (file, max_record_batch_memory) = spill_manager
                .spill_record_batch_iter_and_return_max_batch_memory(
                    std::iter::once(Ok(batch)),
                    "heterogeneous input run",
                )?
                .unwrap();
            files.push(SortedSpillFile {
                file,
                max_record_batch_memory,
            });
        }
        let small = files[0].max_record_batch_memory;
        let wide = files[6].max_record_batch_memory;
        // Admit six small inputs first, then the wide input and one small input.
        // Trimming the first merge to three wrongly assumes its fan-in will also
        // fit the wider suffix, adding a later rewrite of the small runs.
        let pool: Arc<dyn MemoryPool> =
            Arc::new(GreedyMemoryPool::new(8 * (wide + small + small / 2)));
        let builder =
            build_merge_builder(spill_manager, Arc::clone(&schema), files, &pool, rows)
                .with_replay_headroom(true)
                .with_intermediate_merge_sizing(size_intermediate_merges.then_some(rows));
        let batches: Vec<RecordBatch> = builder
            .create_spillable_merge_stream()
            .try_collect()
            .await?;
        let merged = concat_batches(&schema, &batches)?;
        let expected = Int64Array::from_iter_values(0..(8 * rows) as i64);
        assert_eq!(merged.column(0).as_primitive::<Int64Type>(), &expected);
        let small_payload = "x".repeat(16);
        let wide_payload = "x".repeat(256);
        let expected_payload = StringArray::from_iter_values((0..8).flat_map(|run| {
            std::iter::repeat_n(
                if run == 6 {
                    &wide_payload
                } else {
                    &small_payload
                },
                rows,
            )
        }));
        assert_eq!(merged.column(1).as_string::<i32>(), &expected_payload);
        assert_eq!(spilled_rows.value(), 16 * rows);
        assert_eq!(pool.reserved(), 0);
        assert_eq!(env.disk_manager.spilling_progress().active_files_count, 0);
        assert_eq!(env.disk_manager.used_disk_space(), 0);
        Ok(())
    }

    /// Two sorted runs whose largest batches are too big to both
    /// be seated in the merge budget at once are re-spilled (halved) until they
    /// fit, and the merge then completes with fully sorted, complete output.
    #[tokio::test]
    async fn skewed_runs_reuse_retained_workspace_across_retries() -> Result<()> {
        // These budgets require one and two re-spills, respectively.
        for (budget_halves, expected_splits) in [(7, 1), (5, 2)] {
            let capacity = 1024 * 1024;
            let parent: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(capacity));
            let env = RuntimeEnvBuilder::new()
                .with_memory_pool(Arc::clone(&parent))
                .build_arc()?;
            let schema = test_schema();
            let spill_manager = build_spill_manager(&env, &schema);
            let spill_count = spill_manager.metrics.spill_file_count.clone();
            let n: i64 = 16384;
            let f0 = make_sorted_spill_file(&spill_manager, &schema, (0..n).collect());
            let f1 = make_sorted_spill_file(&spill_manager, &schema, (0..n).collect());
            let m = f0.max_record_batch_memory.max(f1.max_record_batch_memory);
            let workspace = m * budget_halves / 2;
            assert!(workspace < capacity);
            let merge_pool = Arc::new(MergeMemoryPool::new(
                Arc::clone(&parent),
                MemoryConsumer::new("merge workspace"),
            ));
            let pool: Arc<dyn MemoryPool> =
                Arc::clone(&merge_pool) as Arc<dyn MemoryPool>;
            let batch_size = 8192;
            let mut builder = build_merge_builder(
                spill_manager,
                Arc::clone(&schema),
                vec![f0, f1],
                &pool,
                batch_size,
            )
            .with_merge_pool(Some(Arc::clone(&merge_pool)));
            builder.reservation.try_grow(workspace)?;
            merge_pool.retain(workspace);
            let contender = MemoryConsumer::new("contender").register(&parent);
            contender.try_grow(capacity - workspace)?;

            // Drive each retry so its freed child reservation cannot silently
            // release the workspace and reacquire it from the parent pool.
            for _ in 0..expected_splits {
                let MergeStep::SplitThenRetry(index) =
                    builder.merge_sorted_runs_within_mem_limit(false)?
                else {
                    panic!("the merge must re-spill a skewed run");
                };
                assert_eq!(parent.reserved(), capacity);
                assert!(contender.try_grow(1).is_err());
                builder.split_spill_file_in_half(index, false).await?;
                assert_eq!(parent.reserved(), capacity);
                assert!(contender.try_grow(1).is_err());
            }

            let final_bytes: usize = builder
                .sorted_spill_files
                .iter()
                .map(|(file, _)| {
                    get_reserved_bytes_for_record_batch_size(
                        file.max_record_batch_memory,
                        file.max_record_batch_memory,
                    )
                })
                .sum();
            assert!(final_bytes < workspace && workspace < 2 * final_bytes);

            let mut stream = builder.create_spillable_merge_stream();
            let first = stream.try_next().await?.expect("nonempty merge");
            assert_eq!(spill_count.value(), 2 + expected_splits);
            assert_eq!(merge_pool.reserved(), final_bytes);
            assert_eq!(parent.reserved(), contender.size() + final_bytes);

            let mut batches = vec![first];
            while let Some(batch) = stream.try_next().await? {
                batches.push(batch);
            }
            assert_eq!(
                batches.iter().map(|batch| batch.num_rows()).max(),
                Some(batch_size / 2),
                "splitting both runs must halve, not quarter, the output batch size"
            );
            let merged = concat_batches(&schema, &batches)?;
            let expected =
                Int64Array::from_iter_values((0..n).flat_map(|value| [value, value]));
            assert_eq!(merged.column(0).as_primitive::<Int64Type>(), &expected);

            // The pool stays alive: EOF must release live bytes and the idle floor.
            assert_eq!(merge_pool.reserved(), 0);
            assert_eq!(parent.reserved(), contender.size());
            drop(stream);
            assert_eq!(env.disk_manager.spilling_progress().active_files_count, 0);
            assert_eq!(env.disk_manager.used_disk_space(), 0);
            drop(contender);
            assert_eq!(parent.reserved(), 0);
        }
        Ok(())
    }

    #[tokio::test]
    async fn skewed_runs_are_respilled_so_the_merge_fits() -> Result<()> {
        let env = Arc::new(RuntimeEnv::default());
        let schema = test_schema();
        let spill_manager = build_spill_manager(&env, &schema);

        let n: i64 = 16384;
        let f0 = make_sorted_spill_file(&spill_manager, &schema, (0..n).collect());
        let f1 = make_sorted_spill_file(&spill_manager, &schema, (0..n).collect());
        let m = f0.max_record_batch_memory.max(f1.max_record_batch_memory);

        // Seating two streams needs ~4*m (2*m each), which does NOT fit, but the
        // budget is large enough once a run is halved. The rescue keeps halving
        // the blocking run until two streams fit (here, after one halving).
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(m * 7 / 2));

        let builder = build_merge_builder(
            spill_manager,
            Arc::clone(&schema),
            vec![f0, f1],
            &pool,
            8192,
        );
        let stream = builder.create_spillable_merge_stream();
        let batches: Vec<RecordBatch> = stream.try_collect().await?;

        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(
            total_rows,
            (2 * n) as usize,
            "the merge must emit every input row"
        );

        let merged = concat_batches(&schema, &batches)?;
        let col = merged.column(0).as_primitive::<Int64Type>();
        for i in 1..col.len() {
            assert!(
                col.value(i - 1) <= col.value(i),
                "merge output must be sorted: {} > {} at {i}",
                col.value(i - 1),
                col.value(i),
            );
        }

        Ok(())
    }

    /// A run can fit the pool during splitting but leave no room for replay.
    /// Splitting must shrink the merge buffers to half the available memory.
    #[rstest::rstest]
    #[tokio::test]
    async fn replay_headroom_splits_an_oversized_first_run(
        #[values(128, 129, 4096)] rows: i64,
    ) -> Result<()> {
        let env = Arc::new(RuntimeEnv::default());
        let schema = test_schema();
        let spill_manager = build_spill_manager(&env, &schema);
        let first = make_sorted_spill_file(&spill_manager, &schema, (0..rows).collect());
        let second =
            make_sorted_spill_file(&spill_manager, &schema, (rows..2 * rows).collect());
        let merge_limit = first.max_record_batch_memory;
        // One original run fills the pool. Splitting may use that space before
        // replay starts, but the final merge must leave half the pool for replay.
        let pool_size = 2 * merge_limit;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(pool_size));
        let builder = build_merge_builder(
            spill_manager,
            Arc::clone(&schema),
            vec![first, second],
            &pool,
            8192,
        )
        .with_replay_headroom(true);
        let mut stream = builder.create_spillable_merge_stream();
        let mut batches = vec![];
        while let Some(batch) = stream.next().await {
            let batch = batch?;
            // Short input runs must not rebuild a larger output batch than
            // the attached merge reservation can hold.
            assert!(
                crate::spill::get_record_batch_memory_size(&batch) <= pool.reserved()
            );
            batches.push(batch);
            assert!(pool.reserved() <= merge_limit);
        }
        let merged = concat_batches(&schema, &batches)?;
        let values = merged.column(0).as_primitive::<Int64Type>();
        assert_eq!(values.len(), (2 * rows) as usize);
        for (expected, value) in values.values().iter().enumerate() {
            assert_eq!(*value, expected as i64);
        }
        drop(stream);
        assert_eq!(pool.reserved(), 0);
        assert_eq!(env.disk_manager.spilling_progress().current_bytes, 0);
        assert_eq!(env.disk_manager.spilling_progress().active_files_count, 0);
        Ok(())
    }

    #[tokio::test]
    async fn replay_headroom_allows_only_an_indivisible_minimum() -> Result<()> {
        let env = Arc::new(RuntimeEnv::default());
        let schema = test_schema();
        let spill_manager = build_spill_manager(&env, &schema);
        let spills = (0..3)
            .map(|value| make_sorted_spill_file(&spill_manager, &schema, vec![value]))
            .collect::<Vec<_>>();
        let batch_memory = spills[0].max_record_batch_memory;
        let pool_size = 6 * batch_memory;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(pool_size));
        let mut builder =
            build_merge_builder(spill_manager, Arc::clone(&schema), spills, &pool, 8192)
                .with_replay_headroom(true);

        assert!(!builder.split_spill_file_in_half(0, true).await?);
        assert_eq!(builder.sorted_spill_files.len(), 3);
        // Actual batches contain one row even though the nominal size is 8192.
        assert_eq!(builder.sorted_spill_files[0].1, 1);
        let mut reservation = builder.reservation.new_empty();
        let SpillFilesToMerge::Ready(spills, buffer_len) =
            builder.get_sorted_spill_files_to_merge(2, 2, &mut reservation, true)?
        else {
            panic!("minimum merge should fit the pool");
        };
        assert_eq!(buffer_len, 1);
        assert_eq!(spills.len(), 2);
        assert_eq!(builder.sorted_spill_files.len(), 1);
        assert_eq!(reservation.size(), 4 * batch_memory);
        builder.sorted_spill_files.splice(0..0, spills);
        reservation.free();

        let mut stream = builder.create_spillable_merge_stream();
        let mut values = Vec::new();
        while let Some(batch) = stream.next().await {
            let batch = batch?;
            assert_eq!(batch.num_rows(), 1);
            values.push(batch.column(0).as_primitive::<Int64Type>().value(0));
        }
        assert_eq!(values, vec![0, 1, 2]);
        drop(stream);
        assert_eq!(pool.reserved(), 0);
        assert_eq!(env.disk_manager.spilling_progress().current_bytes, 0);
        assert_eq!(env.disk_manager.spilling_progress().active_files_count, 0);
        Ok(())
    }

    #[test]
    fn replay_headroom_is_released_after_rejected_candidate() -> Result<()> {
        let env = Arc::new(RuntimeEnv::default());
        let schema = test_schema();
        let spill_manager = build_spill_manager(&env, &schema);
        let spills = (0..3)
            .map(|value| make_sorted_spill_file(&spill_manager, &schema, vec![value]))
            .collect::<Vec<_>>();
        let batch_memory = spills[0].max_record_batch_memory;
        let pool: Arc<dyn MemoryPool> =
            Arc::new(GreedyMemoryPool::new(10 * batch_memory));
        let mut builder = build_merge_builder(spill_manager, schema, spills, &pool, 1)
            .with_replay_headroom(true);
        let mut reservation = builder.reservation.new_empty();
        let SpillFilesToMerge::Ready(spills, buffer_len) =
            builder.get_sorted_spill_files_to_merge(1, 2, &mut reservation, false)?
        else {
            panic!("two streams and replay headroom should fit the pool");
        };
        assert_eq!(buffer_len, 1);
        assert_eq!(spills.len(), 2);
        assert_eq!(builder.sorted_spill_files.len(), 1);
        // The third candidate failed its 12-batch reservation. Release the
        // successful probe's spare four batches, retaining only two inputs.
        assert_eq!(reservation.size(), 4 * batch_memory);
        let replay = builder.reservation.new_empty();
        replay.try_grow(6 * batch_memory)?;
        assert_eq!(pool.reserved(), 10 * batch_memory);
        drop((replay, reservation, spills, builder));
        assert_eq!(pool.reserved(), 0);
        assert_eq!(env.disk_manager.spilling_progress().current_bytes, 0);
        assert_eq!(env.disk_manager.spilling_progress().active_files_count, 0);
        Ok(())
    }

    /// Registers a consumer holding `size` bytes of `pool`, so a merge sharing
    /// it sees another user and leaves headroom.
    fn hold(pool: &Arc<dyn MemoryPool>, size: usize) -> Result<MemoryReservation> {
        let other = MemoryConsumer::new("other consumer").register(pool);
        other.try_grow(size)?;
        Ok(other)
    }

    /// Headroom for others sharing `pool`, with or without sibling partitions.
    fn headroom(pool: &Arc<dyn MemoryPool>, siblings: bool) -> FanInHeadroom {
        FanInHeadroom {
            pool: Arc::clone(pool),
            active_partitions: Arc::new(ActivePartitions::new(1 + usize::from(siblings))),
        }
    }

    #[rstest::rstest]
    #[case::without_headroom(false, true, false, 4, 8)]
    #[case::headroom_without_others(true, false, false, 4, 8)]
    #[case::headroom_with_others(true, true, false, 3, 6)]
    #[case::headroom_with_idle_siblings(true, false, true, 3, 6)]
    fn fan_in_headroom_limits_runs_beyond_the_minimum(
        #[case] with_headroom: bool,
        #[case] others: bool,
        #[case] siblings: bool,
        #[case] seated: usize,
        #[case] retained_batches: usize,
    ) -> Result<()> {
        let env = Arc::new(RuntimeEnv::default());
        let schema = test_schema();
        let spill_manager = build_spill_manager(&env, &schema);
        let spills = (0..4)
            .map(|value| make_sorted_spill_file(&spill_manager, &schema, vec![value]))
            .collect::<Vec<_>>();
        let batch_memory = spills[0].max_record_batch_memory;
        let pool: Arc<dyn MemoryPool> =
            Arc::new(GreedyMemoryPool::new(13 * batch_memory));
        let other = others.then(|| hold(&pool, 1)).transpose()?;
        let mut builder = build_merge_builder(spill_manager, schema, spills, &pool, 1)
            .with_fan_in_headroom(with_headroom.then(|| headroom(&pool, siblings)));
        let mut reservation = builder.reservation.new_empty();
        let SpillFilesToMerge::Ready(spills, buffer_len) =
            builder.get_sorted_spill_files_to_merge(1, 2, &mut reservation, false)?
        else {
            panic!("the minimum merge should fit the pool");
        };
        assert_eq!(buffer_len, 1);
        // Each run takes two batches. With headroom, the third run needs 12
        // batches and is seated; the fourth needs 16 and is not. When nobody
        // else holds memory and there are no sibling partitions, all four are
        // seated, as without headroom.
        assert_eq!(spills.len(), seated);
        assert_eq!(reservation.size(), retained_batches * batch_memory);
        drop((reservation, spills, builder, other));
        assert_eq!(pool.reserved(), 0);
        Ok(())
    }

    /// The minimum two runs are admitted against the pool alone, even when
    /// their buffers plus headroom would not fit.
    #[test]
    fn fan_in_headroom_admits_the_minimum_merge_without_headroom() -> Result<()> {
        let env = Arc::new(RuntimeEnv::default());
        let schema = test_schema();
        let spill_manager = build_spill_manager(&env, &schema);
        let spills = (0..3)
            .map(|value| make_sorted_spill_file(&spill_manager, &schema, vec![value]))
            .collect::<Vec<_>>();
        let batch_memory = spills[0].max_record_batch_memory;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(5 * batch_memory));
        let other = hold(&pool, 1)?;
        let mut builder = build_merge_builder(spill_manager, schema, spills, &pool, 1)
            .with_fan_in_headroom(Some(headroom(&pool, false)));
        let mut reservation = builder.reservation.new_empty();
        let SpillFilesToMerge::Ready(spills, _) =
            builder.get_sorted_spill_files_to_merge(1, 2, &mut reservation, false)?
        else {
            panic!("the minimum merge should fit the pool");
        };
        // Two runs take four batches; with headroom they would take eight. The
        // third would take twelve.
        assert_eq!(spills.len(), 2);
        assert_eq!(reservation.size(), 4 * batch_memory);
        drop((reservation, spills, builder, other));
        assert_eq!(pool.reserved(), 0);
        Ok(())
    }

    /// Pool wrapper that immediately lets a competing consumer grab any bytes
    /// released by `shrink`, ensuring retry logic cannot release and reacquire
    /// its grant mid-pass.
    #[derive(Debug)]
    struct StealOnShrinkPool {
        inner: Arc<dyn MemoryPool>,
        contender: MemoryReservation,
    }

    impl std::fmt::Display for StealOnShrinkPool {
        fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
            write!(f, "StealOnShrinkPool({})", self.inner)
        }
    }

    impl MemoryPool for StealOnShrinkPool {
        fn name(&self) -> &str {
            "steal_on_shrink"
        }

        fn grow(&self, reservation: &MemoryReservation, additional: usize) {
            self.inner.grow(reservation, additional);
        }

        fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
            self.inner.shrink(reservation, shrink);
            if shrink > 0 {
                let _ = self.contender.try_grow(shrink);
            }
        }

        fn try_grow(
            &self,
            reservation: &MemoryReservation,
            additional: usize,
        ) -> Result<()> {
            self.inner.try_grow(reservation, additional)
        }

        fn reserved(&self) -> usize {
            self.inner.reserved()
        }

        fn memory_limit(&self) -> MemoryLimit {
            self.inner.memory_limit()
        }
    }

    /// Active partitions sharing a finite pool. Each run has one batch.
    /// Pool and workspace sizes are multiples of the first batch's size.
    fn partitioned_merge_with_pool(
        rows_per_run: &[usize],
        parent: Arc<dyn MemoryPool>,
        active_partitions: usize,
        workspace_in_batches: usize,
    ) -> Result<(MultiLevelMergeBuilder, usize)> {
        let env = Arc::new(RuntimeEnv::default());
        let schema = test_schema();
        let manager = build_spill_manager(&env, &schema);
        let spills = rows_per_run
            .iter()
            .map(|&rows| make_sorted_spill_file(&manager, &schema, vec![0; rows]))
            .collect::<Vec<_>>();
        let batch = spills[0].max_record_batch_memory;
        let merge_pool = Arc::new(MergeMemoryPool::new(
            Arc::clone(&parent),
            MemoryConsumer::new("merge workspace"),
        ));
        let pool = Arc::clone(&merge_pool) as Arc<dyn MemoryPool>;
        let batch_size = *rows_per_run.iter().max().unwrap();
        let builder = build_merge_builder(manager, schema, spills, &pool, batch_size)
            .with_merge_pool(Some(Arc::clone(&merge_pool)))
            .with_fan_in_headroom(Some(FanInHeadroom {
                pool: Arc::clone(&parent),
                active_partitions: Arc::new(ActivePartitions::new(active_partitions)),
            }));
        builder.reservation.try_grow(workspace_in_batches * batch)?;
        merge_pool.retain(builder.reservation.size());
        Ok((builder, batch))
    }

    fn partitioned_merge(
        rows_per_run: &[usize],
        limit_in_batches: usize,
        workspace_in_batches: usize,
    ) -> Result<(MultiLevelMergeBuilder, Arc<dyn MemoryPool>, usize)> {
        let env = Arc::new(RuntimeEnv::default());
        let schema = test_schema();
        let manager = build_spill_manager(&env, &schema);
        let batch = make_sorted_spill_file(&manager, &schema, vec![0; rows_per_run[0]])
            .max_record_batch_memory;
        let parent: Arc<dyn MemoryPool> =
            Arc::new(FairSpillPool::new(limit_in_batches * batch));
        let (builder, batch) = partitioned_merge_with_pool(
            rows_per_run,
            Arc::clone(&parent),
            4,
            workspace_in_batches,
        )?;
        Ok((builder, parent, batch))
    }

    #[rstest::rstest]
    #[case::within_share(28)]
    #[case::minimum_exceeds_share(12)]
    fn per_partition_cap_degrades_minimum_merge_read_buffers(
        #[case] limit: usize,
    ) -> Result<()> {
        let (mut builder, pool, batch) = partitioned_merge(&[1, 1], limit, 0)?;
        let mut reservation = builder.reservation.take();
        let SpillFilesToMerge::Ready(spills, buffer_len) =
            builder.get_sorted_spill_files_to_merge(2, 2, &mut reservation, false)?
        else {
            panic!("the minimum merge should fit");
        };
        assert_eq!((spills.len(), buffer_len), (2, 1));
        assert_eq!(reservation.size(), 4 * batch);
        drop((reservation, builder));
        assert_eq!(pool.reserved(), 0);
        Ok(())
    }

    #[test]
    fn per_partition_cap_reuses_emitting_siblings_unused_share() -> Result<()> {
        let env = Arc::new(RuntimeEnv::default());
        let schema = test_schema();
        let manager = build_spill_manager(&env, &schema);
        let batch =
            make_sorted_spill_file(&manager, &schema, vec![0]).max_record_batch_memory;
        // Four active partitions, limit = 40 batches (share = 10 batches).
        // Two emitting siblings hold 2 batches each (16 unused), split across
        // the two waiting siblings so neither double-borrows: 10 + 16/2 = 18.
        let active = Arc::new(ActivePartitions::new(4));
        let mut s1 = ActivePartitionGuard::new(Arc::clone(&active));
        let mut s2 = ActivePartitionGuard::new(Arc::clone(&active));
        s1.mark_emitting(2 * batch);
        s2.mark_emitting(2 * batch);

        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(40 * batch));
        let headroom = FanInHeadroom {
            pool: Arc::clone(&pool),
            active_partitions: Arc::clone(&active),
        };
        assert_eq!(headroom.per_partition_cap(0), Some(18 * batch));

        // Once the third sibling is emitting with 2 batches too (24 unused),
        // the sole remaining waiting partition receives the full remainder.
        {
            let mut s3 = ActivePartitionGuard::new(Arc::clone(&active));
            s3.mark_emitting(2 * batch);
            assert_eq!(headroom.per_partition_cap(0), Some(34 * batch));
        }

        // Fresh 4-partition check for overrun clamping: if one emitting
        // sibling exceeds its share (16 batches) and the other holds 2, unused
        // is clamped in aggregate to 20 - 18 = 2 and split across the two
        // waiting siblings (cap = 10 + 1 = 11), leaving each unmerged sibling
        // its full 10-batch share.
        let active = Arc::new(ActivePartitions::new(4));
        let mut s1 = ActivePartitionGuard::new(Arc::clone(&active));
        let mut s2 = ActivePartitionGuard::new(Arc::clone(&active));
        let headroom = FanInHeadroom {
            pool: Arc::clone(&pool),
            active_partitions: Arc::clone(&active),
        };
        s1.mark_emitting(16 * batch);
        s2.mark_emitting(2 * batch);
        assert_eq!(headroom.per_partition_cap(0), Some(11 * batch));

        // If emitting siblings hold more than their combined shares, unused
        // saturates at 0 without underflowing below the base share.
        s2.mark_emitting(8 * batch);
        assert_eq!(headroom.per_partition_cap(0), Some(10 * batch));

        drop((s1, s2));
        assert_eq!(active.snapshot(), (2, 0, 0));
        assert_eq!(headroom.per_partition_cap(0), Some(20 * batch));
        Ok(())
    }

    #[test]
    fn per_partition_cap_degrades_read_buffers_before_extra_merge_pass() -> Result<()> {
        let (mut builder, pool, batch) = partitioned_merge(&[1, 1, 1], 40, 2)?;
        let mut reservation = builder.reservation.take();
        let SpillFilesToMerge::Ready(spills, buffer_len) =
            builder.get_sorted_spill_files_to_merge(2, 2, &mut reservation, false)?
        else {
            panic!("all three runs should fit in one pass");
        };
        assert_eq!((spills.len(), buffer_len), (3, 1));
        assert!(builder.sorted_spill_files.is_empty());
        assert_eq!(reservation.size(), 6 * batch);
        assert_eq!(pool.reserved(), 6 * batch);
        drop((reservation, builder));
        assert_eq!(pool.reserved(), 0);
        Ok(())
    }

    #[test]
    fn per_partition_cap_retry_preserves_initial_owned_headroom_and_grant() -> Result<()>
    {
        let env = Arc::new(RuntimeEnv::default());
        let schema = test_schema();
        let manager = build_spill_manager(&env, &schema);
        let batch =
            make_sorted_spill_file(&manager, &schema, vec![0]).max_record_batch_memory;
        let inner: Arc<dyn MemoryPool> = Arc::new(FairSpillPool::new(40 * batch));
        let other = hold(&inner, 32 * batch)?;
        let stealing_pool = Arc::new(StealOnShrinkPool {
            inner: Arc::clone(&inner),
            contender: MemoryConsumer::new("thief").register(&inner),
        });
        let parent: Arc<dyn MemoryPool> = Arc::clone(&stealing_pool) as _;
        let (mut builder, batch) = partitioned_merge_with_pool(&[1, 1, 1], parent, 4, 2)?;
        let mut reservation = builder.reservation.take();
        // With two buffers per run the first two runs take eight batches, and
        // the third exceeds the ten-batch cap. Keeping those eight batches
        // across the retry prevents `thief` from stealing them before the
        // one-buffer attempt; only the final excess four batches are released
        // afterward, preserving headroom over the original two-batch workspace.
        let SpillFilesToMerge::Ready(spills, buffer_len) =
            builder.get_sorted_spill_files_to_merge(2, 2, &mut reservation, false)?
        else {
            panic!("two runs should fit without losing the grant during retry");
        };
        assert_eq!((spills.len(), buffer_len), (2, 1));
        assert_eq!(reservation.size(), 4 * batch);
        assert_eq!(stealing_pool.contender.size(), 4 * batch);
        assert_eq!(inner.reserved(), 40 * batch);
        drop((reservation, builder, other, stealing_pool));
        assert_eq!(inner.reserved(), 0);
        Ok(())
    }

    #[test]
    fn per_partition_cap_inactive_when_sole_active_partition() -> Result<()> {
        let env = Arc::new(RuntimeEnv::default());
        let schema = test_schema();
        let manager = build_spill_manager(&env, &schema);
        let batch =
            make_sorted_spill_file(&manager, &schema, vec![0]).max_record_batch_memory;
        // 63 of 64 sibling partitions have finished (`active_partitions == 1`).
        // An unrelated consumer holding 1 B keeps fan-in headroom active, but
        // must not impose a 1/64 per-partition cap that forces six rewrites.
        let parent: Arc<dyn MemoryPool> = Arc::new(FairSpillPool::new(64 * batch));
        let other = hold(&parent, 1)?;
        let (mut builder, batch) =
            partitioned_merge_with_pool(&[1; 8], Arc::clone(&parent), 1, 1)?;
        let mut reservation = builder.reservation.take();
        let SpillFilesToMerge::Ready(spills, buffer_len) =
            builder.get_sorted_spill_files_to_merge(2, 2, &mut reservation, false)?
        else {
            panic!("all eight runs should fit in one pass");
        };
        assert_eq!((spills.len(), buffer_len), (8, 2));
        assert!(builder.sorted_spill_files.is_empty());
        assert_eq!(reservation.size(), 32 * batch);
        assert_eq!(parent.reserved(), 32 * batch + 1);
        drop((reservation, builder, other));
        assert_eq!(parent.reserved(), 0);
        Ok(())
    }

    #[rstest::rstest]
    fn per_partition_cap_allows_retained_workspace_above_share(
        #[values(false, true)] empty_child: bool,
    ) -> Result<()> {
        let (mut builder, pool, batch) = partitioned_merge(&[1, 1, 1], 20, 7)?;
        // The parent retains seven batches even with an empty child. Six
        // fit in that workspace despite the five-batch share and full pool.
        if empty_child {
            builder.reservation.free();
        }
        let other = hold(&pool, 13 * batch)?;
        let mut reservation = builder.reservation.take();
        let SpillFilesToMerge::Ready(spills, buffer_len) =
            builder.get_sorted_spill_files_to_merge(2, 2, &mut reservation, false)?
        else {
            panic!("the retained workspace should cover all runs");
        };
        assert_eq!((spills.len(), buffer_len), (3, 1));
        assert_eq!(reservation.size(), 6 * batch);
        assert_eq!(pool.reserved(), 20 * batch);
        drop((reservation, builder, other));
        assert_eq!(pool.reserved(), 0);
        Ok(())
    }

    #[test]
    fn per_partition_cap_retry_restores_workspace_without_a_merge() -> Result<()> {
        let (mut builder, pool, batch) = partitioned_merge(&[1, 2], 28, 1)?;
        // The first run fits with two buffers. The second is twice as wide
        // and hits the cap, then fails to fit even with one buffer per run.
        // Dropping the local reservation frees the temporary grant while the
        // merge pool keeps the retained workspace on the parent pool.
        let other = hold(&pool, 24 * batch)?;
        assert!(matches!(
            builder.merge_sorted_runs_within_mem_limit(false)?,
            MergeStep::SplitThenRetry(1)
        ));
        assert_eq!(pool.reserved(), 25 * batch);

        // No room for the first run. Caller still frees any temporary grant on
        // error, and an in-memory-only pass preserves the initial workspace.
        other.try_grow(3 * batch)?;
        assert!(matches!(
            builder.merge_sorted_runs_within_mem_limit(false),
            Err(datafusion_common::DataFusionError::ResourcesExhausted(_))
        ));
        assert_eq!(pool.reserved(), 28 * batch);

        let mut reservation = builder.reservation.take();
        reservation.try_grow(batch)?;
        assert!(matches!(
            builder.get_sorted_spill_files_to_merge(2, 0, &mut reservation, false)?,
            SpillFilesToMerge::Ready(spills, _) if spills.is_empty()
        ));
        assert_eq!(reservation.size(), batch);
        assert_eq!(builder.sorted_spill_files.len(), 2);
        drop((reservation, builder, other));
        assert_eq!(pool.reserved(), 0);
        Ok(())
    }

    /// With a retained workspace `W`, seating the third run, for buffers `T`
    /// in all, asks the parent for `2 * (T - W)` more, and nothing when
    /// `T <= W`. Afterwards the child holds `T` and the parent is charged
    /// `max(W, T)`.
    #[rstest::rstest]
    #[case::runs_within_workspace(6, 0, 0, 3)]
    #[case::runs_below_workspace(8, 0, 0, 3)]
    #[case::exactly_the_headroom(2, 8, 0, 3)]
    #[case::just_below_the_headroom(2, 8, 1, 2)]
    fn fan_in_headroom_counts_the_retained_workspace(
        #[case] workspace_batches: usize,
        #[case] free_batches: usize,
        #[case] short_by_bytes: usize,
        #[case] seated: usize,
    ) -> Result<()> {
        let env = Arc::new(RuntimeEnv::default());
        let schema = test_schema();
        let spill_manager = build_spill_manager(&env, &schema);
        let spills = (0..3)
            .map(|value| make_sorted_spill_file(&spill_manager, &schema, vec![value]))
            .collect::<Vec<_>>();
        let batch_memory = spills[0].max_record_batch_memory;
        let per_run =
            get_reserved_bytes_for_record_batch_size(batch_memory, batch_memory);
        assert_eq!(per_run, 2 * batch_memory);
        let workspace = workspace_batches * batch_memory;
        let free = free_batches * batch_memory - short_by_bytes;
        let capacity = 32 * batch_memory;
        let parent: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(capacity));
        let merge_pool = Arc::new(MergeMemoryPool::new(
            Arc::clone(&parent),
            MemoryConsumer::new("merge workspace"),
        ));
        let pool: Arc<dyn MemoryPool> = Arc::clone(&merge_pool) as Arc<dyn MemoryPool>;
        let mut builder = build_merge_builder(spill_manager, schema, spills, &pool, 1)
            .with_merge_pool(Some(Arc::clone(&merge_pool)))
            .with_fan_in_headroom(Some(headroom(&parent, false)));
        builder.reservation.try_grow(workspace)?;
        merge_pool.retain(workspace);
        builder.reservation.free();
        assert_eq!(merge_pool.reserved(), workspace);
        let other = hold(&parent, capacity - workspace - free)?;

        let mut reservation = builder.reservation.new_empty();
        let SpillFilesToMerge::Ready(spills, _) =
            builder.get_sorted_spill_files_to_merge(1, 2, &mut reservation, false)?
        else {
            panic!("the minimum merge should fit the pool");
        };
        assert_eq!(spills.len(), seated);
        let total = seated * per_run;
        assert_eq!(reservation.size(), total);
        assert_eq!(merge_pool.reserved(), workspace.max(total));
        assert_eq!(parent.reserved(), other.size() + workspace.max(total));
        drop((reservation, spills, builder, other));
        merge_pool.release_unused();
        assert_eq!(parent.reserved(), 0);
        Ok(())
    }

    #[test]
    fn fan_in_headroom_beyond_usize_stops_seating_runs() -> Result<()> {
        let env = Arc::new(RuntimeEnv::default());
        let schema = test_schema();
        let spill_manager = build_spill_manager(&env, &schema);
        // Three runs whose buffers fit in a usize, but whose headroom for the
        // third does not.
        let batch_memory = usize::MAX / 10;
        let spills = (0..3)
            .map(|value| SortedSpillFile {
                max_record_batch_memory: batch_memory,
                ..make_sorted_spill_file(&spill_manager, &schema, vec![value])
            })
            .collect::<Vec<_>>();
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let other = hold(&pool, 1)?;
        let mut builder = build_merge_builder(spill_manager, schema, spills, &pool, 1)
            .with_fan_in_headroom(Some(headroom(&pool, false)));
        let mut reservation = builder.reservation.new_empty();
        let SpillFilesToMerge::Ready(spills, _) =
            builder.get_sorted_spill_files_to_merge(1, 2, &mut reservation, false)?
        else {
            panic!("the minimum merge should fit an unbounded pool");
        };
        assert_eq!(spills.len(), 2);
        assert_eq!(reservation.size(), 4 * batch_memory);
        drop((reservation, spills, builder, other));
        assert_eq!(pool.reserved(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn replay_headroom_still_enforces_the_actual_pool() -> Result<()> {
        let env = Arc::new(RuntimeEnv::default());
        let schema = test_schema();
        let spill_manager = build_spill_manager(&env, &schema);
        let first = make_sorted_spill_file(&spill_manager, &schema, vec![1]);
        let second = make_sorted_spill_file(&spill_manager, &schema, vec![2]);
        let batch_memory = first.max_record_batch_memory;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(3 * batch_memory));
        let builder =
            build_merge_builder(spill_manager, schema, vec![first, second], &pool, 8192)
                .with_replay_headroom(true);
        let mut stream = builder.create_spillable_merge_stream();
        let error = stream.next().await.unwrap().unwrap_err();
        assert!(error.to_string().contains("cannot be split further"));
        drop(stream);
        assert_eq!(pool.reserved(), 0);
        assert_eq!(env.disk_manager.spilling_progress().current_bytes, 0);
        assert_eq!(env.disk_manager.spilling_progress().active_files_count, 0);
        Ok(())
    }

    #[rstest::rstest]
    #[case(1, false, DataType::Utf8)]
    #[case(8192, true, DataType::Utf8)]
    #[case(8192, true, DataType::Utf8View)]
    #[tokio::test]
    async fn indivisible_spill_merge_needs_no_extra_disk_space(
        #[case] batch_size: usize,
        #[case] mixed_batches: bool,
        #[case] data_type: DataType,
    ) -> Result<()> {
        use arrow::array::{ArrayRef, StringArray, StringViewArray};

        const KEY_BYTES: usize = 300_000;
        const POOL_BYTES: usize = 2 * 1024 * 1024;
        let schema = Arc::new(Schema::new(vec![Field::new("x", data_type, false)]));
        let make_runs = |manager: &SpillManager| -> Result<Vec<SortedSpillFile>> {
            (0..2)
                .map(|run| {
                    let batches = (0..8).map(|batch| {
                        // A small two-row batch before the large singleton
                        // prevents treating the first batch as representative.
                        let keys = if mixed_batches && batch == 0 {
                            vec![format!("{run:04}"), format!("{:04}", run + 2)]
                        } else {
                            let key = run + 2 * (batch + usize::from(mixed_batches));
                            vec![format!("{key:04}{}", "x".repeat(KEY_BYTES - 4))]
                        };
                        let values: ArrayRef = match schema.field(0).data_type() {
                            DataType::Utf8 => Arc::new(StringArray::from(keys)),
                            DataType::Utf8View => Arc::new(StringViewArray::from(keys)),
                            _ => unreachable!(),
                        };
                        RecordBatch::try_new(Arc::clone(&schema), vec![values])
                            .map_err(Into::into)
                    });
                    let (file, max_record_batch_memory) = manager
                        .spill_record_batch_iter_and_return_max_batch_memory(
                            batches,
                            "indivisible input run",
                        )?
                        .unwrap();
                    Ok(SortedSpillFile {
                        file,
                        max_record_batch_memory,
                    })
                })
                .collect()
        };

        // Calibrate the quota to exactly the original IPC files, with no room
        // for even a replacement header. Keep several batches in each run so
        // read-ahead cannot retire the original before the unnecessary write.
        let calibration = Arc::new(RuntimeEnv::default());
        let runs = make_runs(&build_spill_manager(&calibration, &schema))?;
        let quota = runs.iter().map(|run| run.file.size().unwrap()).sum();
        drop(runs);
        let env = RuntimeEnvBuilder::new()
            .with_max_temp_directory_size(quota)
            .build_arc()?;
        let manager = build_spill_manager(&env, &schema);
        let runs = make_runs(&manager)?;
        assert_eq!(env.disk_manager.spilling_progress().current_bytes, quota);
        assert!(4 * runs[0].max_record_batch_memory > POOL_BYTES / 2);
        assert!(4 * runs[0].max_record_batch_memory <= POOL_BYTES);
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(POOL_BYTES));
        let builder = build_merge_builder(manager, schema, runs, &pool, batch_size)
            .with_replay_headroom(true);
        let mut stream = builder.create_spillable_merge_stream();
        let mut expected = 0;
        while let Some(batch) = stream.next().await {
            let batch = batch?;
            assert_eq!(batch.num_rows(), 1);
            let values = arrow::compute::cast(batch.column(0), &DataType::Utf8)?;
            let key = values.as_string::<i32>().value(0);
            assert_eq!(key[..4].parse::<usize>().unwrap(), expected);
            expected += 1;
        }
        assert_eq!(expected, if mixed_batches { 18 } else { 16 });
        drop(stream);
        assert_eq!(pool.reserved(), 0);
        let progress = env.disk_manager.spilling_progress();
        assert_eq!(progress.current_bytes, 0);
        assert_eq!(progress.active_files_count, 0);
        Ok(())
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn small_view_spill_merge_needs_no_extra_disk_space(
        #[values(3, 6)] pool_batches: usize,
        #[values(false, true)] mixed_batches: bool,
    ) -> Result<()> {
        use arrow::array::StringViewBuilder;

        let schema = Arc::new(Schema::new(vec![Field::new(
            "x",
            DataType::Utf8View,
            false,
        )]));
        let make_runs = |manager: &SpillManager| -> Result<Vec<SortedSpillFile>> {
            (0..2)
                .map(|run| {
                    let batches = (0..8).map(|batch| {
                        // A non-inline value retains the builder's 8 KiB block,
                        // but IPC stores only its used bytes. Small view buffers
                        // are below the spill writer's compaction threshold.
                        let key = format!("{:04}xxxxxxxxx", run + 2 * batch);
                        let mut values = StringViewBuilder::with_capacity(1)
                            .with_fixed_block_size(8192);
                        values.append_value(key);
                        // A larger final batch requires scanning the entire run
                        // before replacing its maximum decoded size.
                        if mixed_batches && batch == 7 {
                            values.append_value(format!(
                                "{:04}xxxxxxxxx",
                                run + 2 * (batch + 1)
                            ));
                        }
                        RecordBatch::try_new(
                            Arc::clone(&schema),
                            vec![Arc::new(values.finish())],
                        )
                        .map_err(Into::into)
                    });
                    let (file, max_record_batch_memory) = manager
                        .spill_record_batch_iter_and_return_max_batch_memory(
                            batches,
                            "small view singleton run",
                        )?
                        .unwrap();
                    Ok(SortedSpillFile {
                        file,
                        max_record_batch_memory,
                    })
                })
                .collect()
        };

        // Fill the quota with the original runs. Multiple batches prevent
        // read-ahead from retiring a run before an unnecessary replacement write.
        let calibration = Arc::new(RuntimeEnv::default());
        let runs = make_runs(&build_spill_manager(&calibration, &schema))?;
        let quota = runs.iter().map(|run| run.file.size().unwrap()).sum();
        drop(runs);
        let env = RuntimeEnvBuilder::new()
            .with_max_temp_directory_size(quota)
            .build_arc()?;
        let manager = build_spill_manager(&env, &schema);
        let runs = make_runs(&manager)?;
        assert_eq!(env.disk_manager.spilling_progress().current_bytes, quota);
        let stored_max = runs[0].max_record_batch_memory;
        let mut source = manager.read_spill_as_stream_unbuffered(
            Arc::clone(&runs[0].file),
            Some(stored_max),
        )?;
        let batch = source.next().await.unwrap()?;
        assert_eq!(batch.num_rows(), 1);
        assert!(gc_view_arrays(&batch)?.get_sliced_size()? < stored_max);
        drop((source, batch));

        // The stale estimate needs four batches for the minimum merge. Test
        // limits below and above that estimate: both can fit the decoded rows.
        let pool_bytes = pool_batches * stored_max;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(pool_bytes));
        let builder = build_merge_builder(manager, schema, runs, &pool, 8192)
            .with_replay_headroom(true);
        let mut stream = builder.create_spillable_merge_stream();
        let mut expected = 0;
        while let Some(batch) = stream.next().await {
            let batch = batch?;
            if mixed_batches {
                assert!(batch.num_rows() <= 2);
            } else {
                assert_eq!(batch.num_rows(), 1);
            }
            for key in batch.column(0).as_string_view().iter() {
                assert_eq!(key.unwrap(), format!("{expected:04}xxxxxxxxx"));
                expected += 1;
            }
        }
        assert_eq!(expected, if mixed_batches { 18 } else { 16 });
        drop(stream);
        assert_eq!(pool.reserved(), 0);
        let progress = env.disk_manager.spilling_progress();
        assert_eq!(progress.current_bytes, 0);
        assert_eq!(progress.active_files_count, 0);
        Ok(())
    }

    /// Tests the `new_max >= old_max` guard: a single-row run cannot be split
    /// any smaller, so re-spilling it does not shrink the largest batch and the
    /// rescue surfaces `ResourcesExhausted` rather than looping forever.
    #[tokio::test]
    async fn respilling_an_unsplittable_run_surfaces_resources_exhausted() -> Result<()> {
        let env = Arc::new(RuntimeEnv::default());
        let schema = test_schema();
        let spill_manager = build_spill_manager(&env, &schema);

        // A one-row run: `split_batch_in_half` returns it unchanged, so the
        // re-spilled file's largest batch cannot drop below the original.
        let f0 = make_sorted_spill_file(&spill_manager, &schema, vec![42]);

        // Ample budget so the only possible failure is the un-splittable guard,
        // not the single-stream reservation itself.
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024 * 1024));
        let mut builder =
            build_merge_builder(spill_manager, schema, vec![f0], &pool, 1024);

        let err = builder
            .split_spill_file_in_half(0, false)
            .await
            .expect_err("re-spilling a one-row run cannot shrink it");
        assert!(
            err.to_string().contains("cannot be split further"),
            "expected the un-splittable guard error, got: {err}"
        );

        Ok(())
    }

    /// Proves the re-spill also halves the merge output batch size: after one
    /// re-spill the merged run is emitted in 4096-row batches (not the original
    /// 8192), so it cannot rebuild a full-size batch and reintroduce the skew.
    #[tokio::test]
    async fn respill_halves_the_merge_output_batch_size() -> Result<()> {
        let env = Arc::new(RuntimeEnv::default());
        let schema = test_schema();
        let spill_manager = build_spill_manager(&env, &schema);

        let n: i64 = 16384;
        let f0 = make_sorted_spill_file(&spill_manager, &schema, (0..n).collect());
        let f1 = make_sorted_spill_file(&spill_manager, &schema, (0..n).collect());
        let m = f0.max_record_batch_memory.max(f1.max_record_batch_memory);

        // 3.5*m forces exactly one re-spill (split one run, then both fit), which
        // halves the merge output batch size.
        let initial_batch_size = 8192;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(m * 7 / 2));

        let builder = build_merge_builder(
            spill_manager,
            Arc::clone(&schema),
            vec![f0, f1],
            &pool,
            initial_batch_size,
        );
        let stream = builder.create_spillable_merge_stream();
        let batches: Vec<RecordBatch> = stream.try_collect().await?;

        // All rows are still present.
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, (2 * n) as usize);

        // The largest emitted batch is the halved size, not the original 8192: the
        // shrunk run carries a halved batch-size limit, and the final pass consumes
        // it, so the merge output is capped there. Without the per-run limit the merge
        // would rebuild 8192-row batches.
        let expected_batch_size = initial_batch_size / 2;
        let max_batch_rows = batches.iter().map(|b| b.num_rows()).max().unwrap_or(0);
        assert_eq!(
            max_batch_rows, expected_batch_size,
            "after one re-spill the merge must emit {expected_batch_size}-row \
             batches, got a largest batch of {max_batch_rows} rows"
        );

        Ok(())
    }

    /// Same as [`respill_halves_the_merge_output_batch_size`], but under a budget tight
    /// enough that *both* runs must be re-spilled before the merge fits - the scenario
    /// where the batch-size reduction could compound. Because the reduction is tracked
    /// per-run (each run capped at half) rather than by halving the global batch size on
    /// every split, the merged output is emitted in 4096-row batches - half, not a
    /// quarter. A global-halving implementation would have halved once per re-spill and
    /// emitted 2048-row batches.
    #[tokio::test]
    async fn respilling_two_skewed_runs_halves_the_output_without_compounding()
    -> Result<()> {
        let env = Arc::new(RuntimeEnv::default());
        let schema = test_schema();
        let spill_manager = build_spill_manager(&env, &schema);

        let n: i64 = 16384;
        let f0 = make_sorted_spill_file(&spill_manager, &schema, (0..n).collect());
        let f1 = make_sorted_spill_file(&spill_manager, &schema, (0..n).collect());
        let m = f0.max_record_batch_memory.max(f1.max_record_batch_memory);

        // 2.5*m is tight enough that even after halving one run the two still don't
        // fit, so *both* runs are re-spilled once before the merge succeeds. (3.5*m,
        // as in the single-split test, would let the pair fit after one split.) This
        // is exactly the scenario where a compounding, global-halving implementation
        // would drive the output batch size down to a quarter.
        let initial_batch_size = 8192;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(m * 5 / 2));

        let builder = build_merge_builder(
            spill_manager,
            Arc::clone(&schema),
            vec![f0, f1],
            &pool,
            initial_batch_size,
        );
        let stream = builder.create_spillable_merge_stream();
        let batches: Vec<RecordBatch> = stream.try_collect().await?;

        // All rows are still present.
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, (2 * n) as usize);

        // Each run was re-spilled once, so each is capped at half the original batch
        // size and the merge caps its output at that half - NOT a quarter. A global
        // halving-per-split implementation would have emitted 2048-row batches here.
        let expected_batch_size = initial_batch_size / 2;
        let max_batch_rows = batches.iter().map(|b| b.num_rows()).max().unwrap_or(0);
        assert_eq!(
            max_batch_rows, expected_batch_size,
            "two re-spills must halve (not quarter) the output: expected \
             {expected_batch_size}-row batches, got a largest batch of \
             {max_batch_rows} rows"
        );

        Ok(())
    }

    #[test]
    fn spill_merge_fan_in_is_unlimited_by_default() {
        assert_eq!(effective_spill_merge_fan_in(0), usize::MAX);
    }

    #[test]
    fn spill_merge_fan_in_preserves_merge_progress() {
        assert_eq!(effective_spill_merge_fan_in(1), 2);
        assert_eq!(effective_spill_merge_fan_in(2), 2);
        assert_eq!(effective_spill_merge_fan_in(8), 8);
    }

    #[test]
    fn spill_merge_phase_respects_configured_fan_in() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let runtime = RuntimeEnvBuilder::new()
            .with_max_spill_merge_fan_in(2)
            .build_arc()?;
        let spill_manager = SpillManager::new(
            Arc::clone(&runtime),
            SpillMetrics::new(&ExecutionPlanMetricsSet::new(), 0),
            Arc::clone(&schema),
        );
        let sorted_spill_files = (0..4)
            .map(|idx| {
                Ok(SortedSpillFile {
                    file: runtime
                        .disk_manager
                        .create_tmp_file(&format!("spill fan-in test {idx}"))?,
                    max_record_batch_memory: 1,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let expr = LexOrdering::new([PhysicalSortExpr::new_default(col("a", &schema)?)])
            .unwrap();
        let reservation =
            MemoryConsumer::new("spill_merge_phase_respects_configured_fan_in")
                .register(&runtime.memory_pool);
        let metrics = BaselineMetrics::new(&ExecutionPlanMetricsSet::new(), 0);
        let mut builder = MultiLevelMergeBuilder::new(
            spill_manager,
            schema,
            sorted_spill_files,
            vec![],
            expr,
            metrics,
            1024,
            reservation,
            None,
            false,
        );
        let mut merge_reservation = MemoryConsumer::new("spill_merge_fan_in_phase")
            .register(&runtime.memory_pool);

        let (spills, buffer_len) = match builder.get_sorted_spill_files_to_merge(
            1,
            2,
            &mut merge_reservation,
            false,
        )? {
            SpillFilesToMerge::Ready(spills, buffer_len) => (spills, buffer_len),
            SpillFilesToMerge::SplitThenRetry(index) => {
                panic!("expected ready spill files, got retry for index {index}")
            }
        };

        assert_eq!(spills.len(), 2);
        assert_eq!(buffer_len, 1);
        assert_eq!(builder.sorted_spill_files.len(), 2);

        Ok(())
    }
}
