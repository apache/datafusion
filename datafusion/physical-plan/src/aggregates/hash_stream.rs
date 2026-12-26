// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! 2-stage hash aggregation stream implementation.
//!
//! See comments in [`PartialHashAggregateStream`] and [`FinalHashAggregateStream`]
//! for details.

use std::mem::size_of;
use std::sync::Arc;

use arrow::array::ArrayRef;
use arrow::datatypes::{DataType, SchemaRef};
use arrow::record_batch::RecordBatch;
use datafusion_common::hash_utils::create_hashes;
use datafusion_common::{DataFusionError, Result, internal_datafusion_err};
use datafusion_execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion_execution::{TaskContext, TryEmitter, async_try_stream};
use futures::stream::{Stream, StreamExt};

use super::aggregate_hash_table::{
    AggregateHashTable, ClusteredAggregateTableMetrics, FinalMarker, PartialMarker,
    PartialSkipMarker, compact_dictionaries,
};
use super::order::GroupClusteringMode;
use super::skip_partial::SkipAggregationProbe;
use super::spill::AggregateSpill;
use super::{
    AGGREGATION_HASH_SEED, AggregateExec, incoming_state_batch_reservation_bytes,
};
use crate::metrics::{
    BaselineMetrics, MetricBuilder, MetricCategory, RecordOutput, SpillMetrics,
};
use crate::stream::{EmptyRecordBatchStream, RecordBatchStreamAdapter};
use crate::{SendableRecordBatchStream, metrics};

/// Initial group count threshold at which [`PartialHashAggregateStream`]
/// considers flushing accumulated partial states so the hash table stays within
/// private L2 cache (~160–256 KiB for primitive keys) and fits within a single
/// default output batch without slicing.
const INITIAL_PARTIAL_FLUSH_GROUPS: usize = 4_096;

/// Upper bound for adaptive cache-sized flushing. Beyond this size a single
/// partition's hash table no longer fits in CPU cache, so cache-sized flushing
/// disables itself and defers to memory backpressure or skip-aggregation.
const MAX_PARTIAL_FLUSH_GROUPS: usize = 1 << 17;

/// Minimum input-rows-to-groups reduction required before a cache-sized flush
/// is allowed. Below 2x reduction, flushing emits more than half of the input
/// rows, so keeping a larger table to capture cross-batch duplicates (or letting
/// [`SkipAggregationProbe`] take over) is preferable.
const MIN_PARTIAL_FLUSH_REDUCTION: u64 = 2;

/// Open-addressing slot count for the cumulative cross-flush key sample table
/// (`2,048 * 8 = 16 KiB`, L1d-resident). Load factor is capped at `<= 0.5`
/// (`<= 1,024` 62-bit hash fingerprints) without any `unsafe` code.
const OVERLAP_TABLE_SLOTS: usize = 2_048;
const OVERLAP_TABLE_MASK: usize = OVERLAP_TABLE_SLOTS - 1;
const OVERLAP_MAX_ENTRIES: usize = OVERLAP_TABLE_SLOTS / 2;

/// Maximum rows hashed per chunk when probing emitted group keys for overlap
/// (`1,024 * 8 = 8 KiB` reusable scratch buffer).
const OVERLAP_HASH_CHUNK_ROWS: usize = 1_024;

/// Maximum nesting depth of `Struct` / `RunEndEncoded` group keys permitted
/// for cache-sized partial flushing. Each level adds at most one
/// `OVERLAP_HASH_CHUNK_ROWS * 8` B (8 KiB) temporary child-hash buffer inside
/// `create_hashes`.
const MAX_OVERLAP_NESTING_DEPTH: usize = 4;

/// Maximum total schema nodes (top-level group columns plus all recursive
/// `Struct` fields and `RunEndEncoded` value children) permitted for
/// cache-sized partial flushing. Bounds Arrow slice-wrapper metadata
/// allocations during chunked overlap hashing.
const MAX_OVERLAP_SCHEMA_NODES: usize = 64;

/// Conservative upper bound (in bytes) on per-node Arrow slice wrapper and
/// `ArrayRef` slot metadata allocated while slicing a chunk of group columns
/// (including `RunEndEncoded`'s inner values slice during hashing).
const OVERLAP_SLICE_METADATA_BYTES_PER_NODE: usize = 256;

/// Initial top-bit sampling mask (`1 / 8` of keys, ~512 samples on a 4,096-key
/// flush) for Gibbons-style cumulative distinct sampling.
const OVERLAP_INITIAL_SAMPLE_MASK: u64 = 7;

/// Maximum top-24-bit sampling mask (`(1 << 24) - 1`), covering up to ~16B
/// distinct keys per partition while keeping the top 24 sampling bits disjoint
/// from the lower slot-index bits.
const OVERLAP_MAX_SAMPLE_MASK: u64 = (1u64 << 24) - 1;

/// Minimum accumulated sampled keys required before acting on cross-flush
/// overlap to avoid noise on small samples.
const OVERLAP_MIN_SAMPLE_KEYS: usize = 32;

/// Consecutive flushes with zero sampled keys allowed before growing
/// `flush_limit`. Prevents a periodic working set that falls entirely into a
/// sampling blind spot (adversarial or after high-cardinality thinning) from
/// thrashing indefinitely without sample hits.
const OVERLAP_MAX_ZERO_SAMPLE_FLUSHES: u8 = 3;

/// Cross-flush overlap threshold (`1 / 16 = 6.25%`) indicating a bounded
/// working set is repeating across flushes, triggering a 2x threshold growth.
const OVERLAP_GROW_DIVISOR: usize = 16;

/// High cross-flush overlap (`1 / 4 = 25%`) indicating the working set is
/// heavily overlapping across flushes, triggering a 4x jump to converge quickly.
const OVERLAP_FAST_GROW_DIVISOR: usize = 4;

/// Walks `dt` and returns the proven upper bound (in bytes) on temporary
/// child-hash buffers allocated by `create_hashes` per
/// [`OVERLAP_HASH_CHUNK_ROWS`]-row chunk while decrementing `node_budget` for
/// every schema node visited. Returns `None` if `dt` can allocate memory not
/// bounded by the chunk row count (`Dictionary`, `Union`, `List*`, `Map`),
/// nests deeper than [`MAX_OVERLAP_NESTING_DEPTH`], or exhausts `node_budget`.
fn overlap_hash_type_bounds(
    dt: &DataType,
    depth: usize,
    node_budget: &mut usize,
) -> Option<usize> {
    if *node_budget == 0 {
        return None;
    }
    *node_budget -= 1;

    if dt.is_primitive()
        || matches!(
            dt,
            DataType::Null
                | DataType::Boolean
                | DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Utf8View
                | DataType::Binary
                | DataType::LargeBinary
                | DataType::BinaryView
                | DataType::FixedSizeBinary(_)
        )
    {
        return Some(0);
    }

    if depth >= MAX_OVERLAP_NESTING_DEPTH {
        return None;
    }

    let level_bytes = OVERLAP_HASH_CHUNK_ROWS * size_of::<u64>();
    match dt {
        DataType::Struct(fields) => {
            // `hash_struct_array` allocates one `vec![0u64; chunk_len]` per
            // struct level and hashes child fields sequentially into it.
            let mut max_child = 0usize;
            for field in fields {
                let child =
                    overlap_hash_type_bounds(field.data_type(), depth + 1, node_budget)?;
                max_child = max_child.max(child);
            }
            Some(level_bytes + max_child)
        }
        DataType::RunEndEncoded(_, values) => {
            // Strictly increasing run ends guarantee at most `chunk_len`
            // physical runs in any `chunk_len`-row slice, bounding
            // `hash_run_array`'s temporary buffer to `vec![0u64; chunk_len]`.
            let child =
                overlap_hash_type_bounds(values.data_type(), depth + 1, node_budget)?;
            Some(level_bytes + child)
        }
        _ => None,
    }
}

/// Computes the extra reservation bytes required beyond
/// [`FlushOverlapTracker::BASE_MEMORY_SIZE`] for a group-key schema:
/// `peak_child_hash_scratch_bytes + total_schema_nodes * OVERLAP_SLICE_METADATA_BYTES_PER_NODE`.
/// Returns `None` if any column lacks a chunk-bounded hash proof or the schema
/// exceeds [`MAX_OVERLAP_SCHEMA_NODES`].
fn group_keys_overlap_extra_bytes(
    fields: &[Arc<arrow::datatypes::Field>],
) -> Option<usize> {
    let mut remaining = MAX_OVERLAP_SCHEMA_NODES;
    let mut max_child_scratch = 0usize;
    for field in fields {
        let child = overlap_hash_type_bounds(field.data_type(), 0, &mut remaining)?;
        max_child_scratch = max_child_scratch.max(child);
    }
    let total_nodes = MAX_OVERLAP_SCHEMA_NODES - remaining;
    Some(max_child_scratch + total_nodes * OVERLAP_SLICE_METADATA_BYTES_PER_NODE)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OverlapAction {
    Keep,
    Grow2x,
    Grow4x,
    Disable,
}

/// Per-flush read-only probing snapshot so overlap decisions are invariant to
/// row ordering within the flush and never mix counts across a mid-flush thin.
#[derive(Clone, Copy)]
struct FlushProbeState {
    frozen_mask: u64,
    insert_mask: u64,
    flush_sampled: usize,
    flush_hits: usize,
    saturated_overflow: bool,
}

/// Fixed-size cumulative thinning 62-bit hash fingerprint sampler (Gibbons
/// distinct sampling) with its own RAII [`MemoryReservation`].
///
/// Retains `32 KiB` of fixed buffers (`16 KiB` open-addressing sample table +
/// `8 KiB` chunked hash scratch + `8 KiB` pending-insert staging buffer) plus
/// the proven upper bound on temporary child-hash scratch and chunk-slice
/// metadata for the group schema. Dropping the tracker releases its reservation
/// immediately.
///
/// Historical samples are retained across all flushes (thinning in-place by
/// advancing `sample_mask` whenever the table reaches 1,024 entries), so
/// non-adjacent recurring patterns (such as repeated sorted chunks across
/// multiple files) and large bounded tails are detected with conditional
/// per-pair collision probability `2^-(62 - k)` among keys already eligible at
/// a `k`-bit sample mask, and zero per-input-row hot-path overhead. If the
/// 24-bit mask cap is reached and a qualifying novel fingerprint can no longer
/// be retained, the tracker deterministically disables cache-sized flushing so
/// saturated streams stay order-independent and cannot miss periodic suffixes.
struct FlushOverlapTracker {
    /// Child reservation owned directly by this tracker so `disable()`, `OOM`,
    /// stream completion, or early drop immediately releases its full charge.
    _reservation: MemoryReservation,
    /// Open-addressing table of encoded 62-bit hash fingerprints.
    ///
    /// Encoding: `0` = empty; live placed entry stores bits `2..64` of the
    /// hash with bit `1` set and bit `0` clear (`(h & !1) | 2`); during
    /// in-place thinning, bit `0` temporarily marks surviving entries awaiting
    /// reinsertion.
    slots: Box<[u64; OVERLAP_TABLE_SLOTS]>,
    /// Reusable chunked hash scratch buffer (`OVERLAP_HASH_CHUNK_ROWS` u64s).
    hash_scratch: Vec<u64>,
    /// Fixed-capacity (`OVERLAP_MAX_ENTRIES` u64s) staging buffer for novel
    /// sampled fingerprints so Phase 1 probes against a frozen `(slots, mask)`
    /// snapshot before Phase 2 commits inserts and thins.
    pending_inserts: Vec<u64>,
    /// Reusable buffer for per-chunk sliced group columns; always cleared
    /// before `observe_group_columns` returns so no `ArrayRef` is retained.
    sliced_cols: Vec<ArrayRef>,
    /// Number of live entries currently stored in `slots` (`<= OVERLAP_MAX_ENTRIES`).
    len: usize,
    /// Deterministic top-24-bit mask `(entry >> 40) & sample_mask == 0`.
    sample_mask: u64,
    /// Accumulated sampled keys across flushes since the last overlap decision.
    pending_sampled: usize,
    /// Accumulated hits in `slots` among `pending_sampled`.
    pending_hits: usize,
    /// Consecutive flushes that produced zero sampled keys under `sample_mask`.
    consecutive_zero_sample_flushes: u8,
}

impl FlushOverlapTracker {
    const BASE_MEMORY_SIZE: usize = OVERLAP_TABLE_SLOTS * size_of::<u64>()
        + OVERLAP_HASH_CHUNK_ROWS * size_of::<u64>()
        + OVERLAP_MAX_ENTRIES * size_of::<u64>();

    const fn reserved_bytes(schema_extra_bytes: usize) -> usize {
        Self::BASE_MEMORY_SIZE + schema_extra_bytes
    }

    /// Reserves `BASE_MEMORY_SIZE + schema_extra_bytes` in a child reservation
    /// attached to `parent_reservation`. Returns `Ok(None)` if the memory pool
    /// rejects the optional tracker so callers can disable cache flushing
    /// gracefully without failing the query.
    fn try_new(
        parent_reservation: &MemoryReservation,
        schema_extra_bytes: usize,
        num_group_cols: usize,
    ) -> Result<Option<Self>> {
        let reservation = parent_reservation.new_empty();
        match reservation.try_grow(Self::reserved_bytes(schema_extra_bytes)) {
            Ok(()) => Ok(Some(Self {
                _reservation: reservation,
                slots: Box::new([0u64; OVERLAP_TABLE_SLOTS]),
                hash_scratch: vec![0u64; OVERLAP_HASH_CHUNK_ROWS],
                pending_inserts: Vec::with_capacity(OVERLAP_MAX_ENTRIES),
                sliced_cols: Vec::with_capacity(num_group_cols),
                len: 0,
                sample_mask: OVERLAP_INITIAL_SAMPLE_MASK,
                pending_sampled: 0,
                pending_hits: 0,
                consecutive_zero_sample_flushes: 0,
            })),
            Err(DataFusionError::ResourcesExhausted(_)) => Ok(None),
            Err(e) => Err(e),
        }
    }

    #[inline]
    fn encode_hash(hash: u64) -> u64 {
        (hash & !1) | 2
    }

    #[inline]
    fn passes_sample(entry: u64, sample_mask: u64) -> bool {
        ((entry >> 40) & sample_mask) == 0
    }

    #[inline]
    fn slot_for(entry: u64) -> usize {
        ((entry >> 2) as usize) & OVERLAP_TABLE_MASK
    }

    fn contains(&self, entry: u64) -> bool {
        let mut idx = Self::slot_for(entry);
        loop {
            let slot = self.slots[idx];
            if slot == 0 {
                return false;
            }
            if slot == entry {
                return true;
            }
            idx = (idx + 1) & OVERLAP_TABLE_MASK;
        }
    }

    fn insert_unique(&mut self, entry: u64) {
        debug_assert!(self.len < OVERLAP_TABLE_SLOTS);
        let mut idx = Self::slot_for(entry);
        loop {
            let slot = self.slots[idx];
            if slot == 0 {
                self.slots[idx] = entry;
                self.len += 1;
                return;
            }
            if slot == entry {
                return;
            }
            idx = (idx + 1) & OVERLAP_TABLE_MASK;
        }
    }

    /// Tightens `sample_mask` by one bit and compacts surviving entries in-place
    /// without allocating heap or large stack buffers.
    fn thin(&mut self) {
        self.sample_mask = (self.sample_mask << 1) | 1;
        for slot in self.slots.iter_mut() {
            let v = *slot;
            if v != 0 {
                if Self::passes_sample(v, self.sample_mask) {
                    *slot = v | 1;
                } else {
                    *slot = 0;
                }
            }
        }
        // Reinsert every dirty surviving entry into its earliest non-clean slot.
        // Because clean entries never skip over dirty entries, vacating a dirty
        // slot never breaks any already-placed clean entry's probe chain.
        self.len = 0;
        for i in 0..OVERLAP_TABLE_SLOTS {
            if (self.slots[i] & 1) == 0 {
                continue;
            }
            let mut cur = self.slots[i] & !1;
            self.slots[i] = 0;
            loop {
                let mut idx = Self::slot_for(cur);
                while self.slots[idx] != 0 && (self.slots[idx] & 1) == 0 {
                    idx = (idx + 1) & OVERLAP_TABLE_MASK;
                }
                let displaced = self.slots[idx];
                self.slots[idx] = cur;
                self.len += 1;
                if displaced == 0 {
                    break;
                }
                cur = displaced & !1;
            }
        }
    }

    fn begin_flush(&mut self) -> FlushProbeState {
        self.pending_inserts.clear();
        FlushProbeState {
            frozen_mask: self.sample_mask,
            insert_mask: self.sample_mask,
            flush_sampled: 0,
            flush_hits: 0,
            saturated_overflow: false,
        }
    }

    /// Phase 1: probes `hashes` read-only against the frozen `(slots, frozen_mask)`
    /// snapshot while staging novel sampled fingerprints into `pending_inserts`.
    fn probe_hash_slice(&mut self, state: &mut FlushProbeState, hashes: &[u64]) {
        for &h in hashes {
            let entry = Self::encode_hash(h);
            if !Self::passes_sample(entry, state.frozen_mask) {
                continue;
            }
            state.flush_sampled += 1;
            if self.contains(entry) {
                state.flush_hits += 1;
                continue;
            }
            if state.saturated_overflow || !Self::passes_sample(entry, state.insert_mask)
            {
                continue;
            }
            if self.pending_inserts.len() >= OVERLAP_MAX_ENTRIES {
                // Deduplicate before thinning so identical fingerprints within
                // one flush cannot trigger order-dependent thinning or spurious
                // saturation overflow.
                self.pending_inserts.sort_unstable();
                self.pending_inserts.dedup();
                if self.pending_inserts.len() >= OVERLAP_MAX_ENTRIES
                    && self.pending_inserts.binary_search(&entry).is_ok()
                {
                    continue;
                }
            }
            while self.pending_inserts.len() >= OVERLAP_MAX_ENTRIES
                && Self::passes_sample(entry, state.insert_mask)
                && state.insert_mask < OVERLAP_MAX_SAMPLE_MASK
            {
                state.insert_mask = (state.insert_mask << 1) | 1;
                let mask = state.insert_mask;
                self.pending_inserts
                    .retain(|&e| Self::passes_sample(e, mask));
            }
            if !Self::passes_sample(entry, state.insert_mask) {
                continue;
            }
            if self.pending_inserts.len() < OVERLAP_MAX_ENTRIES {
                self.pending_inserts.push(entry);
            } else {
                // At OVERLAP_MAX_SAMPLE_MASK we cannot thin further to retain
                // this distinct qualifying fingerprint; disable cache flushing
                // deterministically so saturated streams stay order-independent
                // and cannot miss periodic working sets.
                state.saturated_overflow = true;
            }
        }
    }

    /// Phase 2: commits staged novel fingerprints (thinning in-place as needed)
    /// and returns the overlap decision computed strictly from Phase 1 counts.
    fn finish_flush(&mut self, state: FlushProbeState) -> OverlapAction {
        if state.saturated_overflow {
            self.pending_inserts.clear();
            return OverlapAction::Disable;
        }
        while self.sample_mask < state.insert_mask {
            self.thin();
        }
        let mut pending = std::mem::take(&mut self.pending_inserts);
        let mut saturated_overflow = false;
        for &entry in &pending {
            if !Self::passes_sample(entry, self.sample_mask) {
                continue;
            }
            if self.contains(entry) {
                continue;
            }
            while self.len >= OVERLAP_MAX_ENTRIES
                && Self::passes_sample(entry, self.sample_mask)
                && self.sample_mask < OVERLAP_MAX_SAMPLE_MASK
            {
                self.thin();
            }
            if !Self::passes_sample(entry, self.sample_mask) {
                continue;
            }
            if self.len < OVERLAP_MAX_ENTRIES {
                self.insert_unique(entry);
            } else {
                saturated_overflow = true;
                break;
            }
        }
        pending.clear();
        self.pending_inserts = pending;
        if saturated_overflow {
            return OverlapAction::Disable;
        }

        if state.flush_sampled == 0 {
            self.consecutive_zero_sample_flushes =
                self.consecutive_zero_sample_flushes.saturating_add(1);
            if self.consecutive_zero_sample_flushes >= OVERLAP_MAX_ZERO_SAMPLE_FLUSHES {
                self.consecutive_zero_sample_flushes = 0;
                self.pending_sampled = 0;
                self.pending_hits = 0;
                return OverlapAction::Grow2x;
            }
            return OverlapAction::Keep;
        }

        self.consecutive_zero_sample_flushes = 0;
        self.pending_sampled = self.pending_sampled.saturating_add(state.flush_sampled);
        self.pending_hits = self.pending_hits.saturating_add(state.flush_hits);

        if self.pending_sampled < OVERLAP_MIN_SAMPLE_KEYS {
            return OverlapAction::Keep;
        }
        let sampled = self.pending_sampled as u128;
        let hits = self.pending_hits as u128;
        self.pending_sampled = 0;
        self.pending_hits = 0;

        if hits * (OVERLAP_FAST_GROW_DIVISOR as u128) >= sampled {
            OverlapAction::Grow4x
        } else if hits * (OVERLAP_GROW_DIVISOR as u128) >= sampled {
            OverlapAction::Grow2x
        } else {
            OverlapAction::Keep
        }
    }

    #[cfg(test)]
    fn new_untracked_for_test() -> Self {
        let pool: Arc<dyn datafusion_execution::memory_pool::MemoryPool> =
            Arc::new(datafusion_execution::memory_pool::UnboundedMemoryPool::default());
        let res = MemoryConsumer::new("test_overlap_tracker").register(&pool);
        Self::try_new(&res, OVERLAP_SLICE_METADATA_BYTES_PER_NODE, 1)
            .expect("unbounded reservation succeeds")
            .expect("unbounded reservation admits tracker")
    }

    #[cfg(test)]
    fn observe_flush_hashes(&mut self, hashes: &[u64]) -> OverlapAction {
        let mut state = self.begin_flush();
        self.probe_hash_slice(&mut state, hashes);
        self.finish_flush(state)
    }

    /// Hashes `group_cols` in bounded `OVERLAP_HASH_CHUNK_ROWS` slices using
    /// `self.hash_scratch` (zeroed before every call because `Struct`, nullable
    /// primitives, and `RunEndEncoded` arrays combine with or skip slots),
    /// updates cumulative distinct samples, and returns the overlap action.
    fn observe_group_columns(
        &mut self,
        group_cols: &[ArrayRef],
        total_rows: usize,
    ) -> Result<OverlapAction> {
        let mut state = self.begin_flush();
        let mut offset = 0;
        // Temporarily take reusable buffers out of `self` to satisfy the borrow
        // checker while calling `probe_hash_slice`; always restore & clear
        // `sliced_cols` so no `ArrayRef` is retained past this call.
        let mut sliced_cols = std::mem::take(&mut self.sliced_cols);
        let mut scratch = std::mem::take(&mut self.hash_scratch);
        let mut hash_res = Ok(());
        while offset < total_rows {
            let chunk_len = (total_rows - offset).min(OVERLAP_HASH_CHUNK_ROWS);
            sliced_cols.clear();
            for col in group_cols {
                sliced_cols.push(col.slice(offset, chunk_len));
            }
            scratch[..chunk_len].fill(0);
            hash_res = create_hashes(
                &sliced_cols,
                &AGGREGATION_HASH_SEED,
                &mut scratch[..chunk_len],
            )
            .map(|_| ());
            if hash_res.is_err() {
                break;
            }
            self.probe_hash_slice(&mut state, &scratch[..chunk_len]);
            offset += chunk_len;
        }
        sliced_cols.clear();
        self.sliced_cols = sliced_cols;
        self.hash_scratch = scratch;
        hash_res?;
        Ok(self.finish_flush(state))
    }
}

/// Adaptive controller that keeps [`PartialHashAggregateStream`]'s hash table
/// cache-sized for clustered or long-tail inputs while avoiding shuffle
/// amplification on bounded uniform, skewed, Zipf, repeated-chunk, or
/// high-cardinality random key distributions.
///
/// `flush_limit` grows monotonically and never shrinks back within a stream to
/// prevent oscillation on mixed workloads.
struct PartialFlushController {
    /// Group count at which flushing is evaluated; `usize::MAX` when disabled.
    flush_limit: usize,
    /// Input rows aggregated since the hash table was last emptied (`u64` to
    /// avoid 32-bit `usize` saturation on long-running streams).
    rows_since_flush: u64,
    /// `(rows_since_flush, groups)` snapshot taken when `groups` first reaches
    /// `flush_limit / 2` in the current cycle. Comparing the second-half group
    /// discovery rate against the first half distinguishes clustered inputs
    /// (steady discovery rate ~1.0x) from bounded uniform random key domains
    /// that are actively saturating (discovery rate <= 0.47x once reduction
    /// reaches 2x).
    midpoint: Option<(u64, usize)>,
    /// Proven upper bound on temporary child-hash scratch plus chunk-slice
    /// metadata bytes for the group schema.
    schema_extra_bytes: usize,
    /// Lazily allocated cumulative overlap tracker owning its own RAII
    /// [`MemoryReservation`].
    overlap_tracker: Option<FlushOverlapTracker>,
}

impl PartialFlushController {
    fn new(schema_extra_bytes: usize) -> Self {
        Self {
            flush_limit: INITIAL_PARTIAL_FLUSH_GROUPS,
            rows_since_flush: 0,
            midpoint: None,
            schema_extra_bytes,
            overlap_tracker: None,
        }
    }

    fn is_disabled(&self) -> bool {
        self.flush_limit == usize::MAX
    }

    fn disable(&mut self) {
        self.flush_limit = usize::MAX;
        self.midpoint = None;
        self.overlap_tracker = None;
    }

    /// Resets per-cycle counters after a cache-sized flush.
    fn on_table_cleared(&mut self) {
        self.rows_since_flush = 0;
        self.midpoint = None;
    }

    /// Resets per-cycle counters and drops the overlap tracker on OOM so its
    /// RAII reservation is released immediately under memory pressure.
    fn on_oom_cleared(&mut self) {
        self.on_table_cleared();
        self.overlap_tracker = None;
    }

    /// Doubles `flush_limit` until it exceeds `groups` with at least 25%
    /// headroom so the expanded cycle always observes a meaningful second
    /// interval before re-evaluating saturation. Disables cache-sized flushing
    /// once `flush_limit` surpasses [`MAX_PARTIAL_FLUSH_GROUPS`].
    fn grow_limit(&mut self, groups: usize) {
        let mut next = self.flush_limit;
        while next <= groups || next - groups < next / 4 {
            next = next.saturating_mul(2);
            if next > MAX_PARTIAL_FLUSH_GROUPS {
                self.disable();
                return;
            }
        }
        self.flush_limit = next;
        self.midpoint = Some((self.rows_since_flush, groups));
    }

    /// Evaluates whether the partial hash table should flush after aggregating
    /// a batch of `input_rows` that leaves `groups` distinct groups in the table.
    fn should_flush(&mut self, input_rows: usize, groups: usize) -> bool {
        if self.is_disabled() || input_rows == 0 {
            return false;
        }
        if groups > MAX_PARTIAL_FLUSH_GROUPS {
            self.disable();
            return false;
        }
        self.rows_since_flush = self.rows_since_flush.saturating_add(input_rows as u64);

        if groups < self.flush_limit {
            if self.midpoint.is_none() && groups >= self.flush_limit / 2 {
                self.midpoint = Some((self.rows_since_flush, groups));
            }
            return false;
        }

        if self.rows_since_flush
            < MIN_PARTIAL_FLUSH_REDUCTION.saturating_mul(groups as u64)
        {
            self.grow_limit(groups);
            return false;
        }

        let Some((mid_rows, mid_groups)) = self.midpoint else {
            // A single batch crossed from < flush_limit/2 straight to >= flush_limit.
            // Snapshot this point and wait for a full second-interval sample.
            self.midpoint = Some((self.rows_since_flush, groups));
            return false;
        };

        let second_rows = self.rows_since_flush.saturating_sub(mid_rows);
        let min_second_rows = (self.flush_limit / 2) as u64;
        if second_rows == 0 || second_rows < min_second_rows {
            return false;
        }
        let second_groups = groups.saturating_sub(mid_groups);

        // Require the second-half discovery rate to be at least 0.6x the
        // first-half rate:
        //   (second_groups / second_rows) >= 0.6 * (mid_groups / mid_rows)
        // Cross-multiplied in u128 to avoid floating-point inaccuracy and overflow.
        let not_saturating = 5u128 * (second_groups as u128) * (mid_rows as u128)
            >= 3u128 * (mid_groups as u128) * (second_rows as u128);

        if !not_saturating {
            self.grow_limit(groups);
            return false;
        }

        true
    }

    fn apply_overlap_action(&mut self, action: OverlapAction) {
        let growth_steps = match action {
            OverlapAction::Keep => 0,
            OverlapAction::Grow2x => 1,
            OverlapAction::Grow4x => 2,
            OverlapAction::Disable => {
                self.disable();
                return;
            }
        };
        if growth_steps > 0 {
            let mut next = self.flush_limit;
            for _ in 0..growth_steps {
                next = next.saturating_mul(2);
                if next > MAX_PARTIAL_FLUSH_GROUPS {
                    self.disable();
                    return;
                }
            }
            self.flush_limit = next;
        }
    }

    /// Lazily admits the overlap tracker's child [`MemoryReservation`], hashes
    /// `group_cols` in bounded chunks, and grows `flush_limit` when historical
    /// key overlap or consecutive blind-spot flushes are detected.
    fn observe_flushed_keys(
        &mut self,
        group_cols: &[ArrayRef],
        total_rows: usize,
        parent_reservation: &MemoryReservation,
    ) -> Result<()> {
        self.on_table_cleared();
        if self.is_disabled() || total_rows == 0 {
            return Ok(());
        }
        if self.overlap_tracker.is_none() {
            match FlushOverlapTracker::try_new(
                parent_reservation,
                self.schema_extra_bytes,
                group_cols.len(),
            )? {
                Some(tracker) => self.overlap_tracker = Some(tracker),
                None => {
                    // Tight pool: disable optional cache flushing gracefully
                    // without failing the query.
                    self.disable();
                    return Ok(());
                }
            }
        }
        let action = self
            .overlap_tracker
            .as_mut()
            .expect("overlap_tracker initialized above")
            .observe_group_columns(group_cols, total_rows)?;
        self.apply_overlap_action(action);
        Ok(())
    }
}

/// Hash aggregation is implemented in two stages: partial and final. This
/// stream implements the partial stage.
///
/// # Example
///
/// SELECT k, AVG(v) FROM t GROUP BY k;
///
/// ## Plan
/// AggregateExec(stage=final)
/// -- RepartitionExec(hash(k))
/// ---- AggregateExec(stage=partial)
///
/// ## Partial Stage Behavior
/// Input: raw rows
/// Output: partial states for all groups (for example, `AVG(x)` emits `SUM(x)`
/// and `COUNT(x)`)
///
/// ## Final Stage Behavior
/// Input: partial states
/// Output: results for all groups (for example, `AVG(x)` calculated from the
/// state)
///
/// # Optimization: DISTINCT LIMIT Soft Limit
///
/// This optimization applies to both [`PartialHashAggregateStream`] and
/// [`FinalHashAggregateStream`].
///
/// Unordered distinct queries such as:
///
/// ```sql
/// SELECT DISTINCT x FROM t LIMIT 10;
/// ```
///
/// are optimized into a two-stage aggregate like:
///
/// ```txt
/// LimitExec, limit=10
/// --AggregateExec(Final), group_by=[x], aggr=[], soft_limit=10
/// ---- RepartitionExec, partitioning=hash(x)
/// ------ AggregateExec(Partial), group_by=[x], aggr=[], soft_limit=10
/// -------- Scan(t)
/// ```
///
/// After each input batch, the stream checks whether the soft limit has been
/// reached. If so, it emits the accumulated groups and stops reading input.
///
/// This operator does not guarantee an exact limit because a single batch can
/// cross the threshold. The downstream limit operator enforces the exact result
/// size.
///
/// # Optimization: Partial Aggregation Skip
///
/// Partial aggregation can be counterproductive for high-cardinality inputs,
/// where most rows create distinct groups. The stream probes the ratio of
/// accumulated groups to input rows while it is still aggregating. If the ratio
/// crosses the configured threshold and all aggregate accumulators can convert
/// raw inputs directly to partial state, the stream emits any already
/// accumulated groups, then switches to a skip state. In that state, each
/// remaining input batch is converted directly to partial aggregate state rows
/// without inserting the rows into the grouped hash table.
///
/// # Optimization: Cache-Sized Partial Flushing
///
/// High-cardinality inputs that still achieve substantial reduction (for
/// example, clustered keys without declared ordering metadata or skewed
/// long-tail keys) do not trigger partial aggregation skip, allowing the
/// partial hash table to grow far past L2/L3 cache. [`PartialFlushController`]
/// flushes intermediate states once the table reaches a cache-friendly group
/// threshold (starting at 4,096 groups) while retaining warm table allocations
/// via [`AggregateHashTable::emit_state_batch`].
///
/// To avoid shuffle amplification on non-clustered inputs, flushing requires
/// at least 2x reduction and a non-saturating second-half group discovery rate,
/// and a lazily allocated cumulative 62-bit hash fingerprint sampler (owning
/// its own RAII [`MemoryReservation`] covering 32 KiB of fixed buffers plus the
/// proven upper bound on bounded `Struct`/`RunEndEncoded` child-hash scratch
/// and chunk-slice metadata) detects recurring keys across both adjacent and
/// non-adjacent flushes as well as consecutive zero-sample blind-spot flushes.
/// When any guard detects non-clustered keys, an oversized batch exceeds
/// 131,072 groups, or the 24-bit mask cap saturates without room to retain a
/// novel qualifying fingerprint, the threshold grows monotonically or disables
/// cache-sized flushing for the remainder of the stream (for example, a
/// low-reduction prefix permanently disables it to prevent oscillation). Large
/// input batches can overshoot the nominal 4,096-group target within a batch or
/// during midpoint verification. This optimization is disabled for grouping
/// sets, soft-limited `DISTINCT` queries, schemas exceeding 64 total group-key
/// nodes, and group key types whose hashing is not provably chunk-bounded
/// (`Dictionary`, `Union`, `List*`, `Map`, or nesting deeper than 4);
/// memory-pressure early emits take precedence.
///
/// # Feature: Grouping Sets
///
/// `GROUPING SETS`, `CUBE` and `ROLLUP` are expanded in the partial stage: every
/// grouping set of an input batch is evaluated (with the grouping expressions
/// that are not part of the set replaced by `NULL`, plus an internal
/// `__grouping_id` column) and interned into the same hash table. The final
/// stage then merges the expanded keys as a plain group by.
///
/// The partial aggregation skip optimization is disabled for grouping sets.
///
/// # Feature: Memory-limited Execution
///
/// ## Partial Aggregation
///
/// Partial aggregation can emit incomplete results because the final stage merges
/// all intermediate states for the same group. If the memory reservation exceeds
/// its limit after aggregating an input batch, this stream emits all accumulated
/// states and continues aggregating the remaining input with an empty table.
///
/// ## Final Aggregation
///
/// During final aggregation, group keys and states accumulate. If memory usage
/// exceeds the budget, spilling is triggered as follows:
/// 1. After aggregating a new input batch, if the memory reservation exceeds its
///    limit, spill all accumulated groups and states.
///    - Sort all groups by the group keys before spilling.
/// 2. Repeat until the input is exhausted.
/// 3. Perform a sort-preserving merge of all spill files and feed the merged output
///    into an ordered streaming aggregation, which ensures bounded memory usage and
///    evaluates the final result.
///    - [`ClusteredFinalAggregateStream`](super::clustered_final_stream::ClusteredFinalAggregateStream) is reused for the streaming aggregation.
pub(crate) struct PartialHashAggregateStream {
    /// Output schema: group columns followed by partial aggregate state columns.
    schema: SchemaRef,

    /// Input batches containing raw rows, not partial aggregate state.
    input: SendableRecordBatchStream,

    /// Target output batch size from configuration.
    batch_size: usize,

    /// Memory reservation for group keys and accumulators.
    reservation: MemoryReservation,

    /// Execution metrics shared with the aggregate plan node.
    baseline_metrics: BaselineMetrics,

    reduction_factor: metrics::RatioMetrics,

    /// Number of times accumulated states were emitted due to memory pressure.
    early_emit_count: metrics::Count,

    /// Number of times accumulated states were flushed to keep the partial hash
    /// table cache-sized.
    cache_flush_count: metrics::Count,

    /// Tracks whether partial aggregation should switch to direct state conversion.
    skip_aggregation_probe: Option<SkipAggregationProbe>,

    /// Number of grouping key columns at the front of each emitted state batch.
    num_group_cols: usize,

    /// Adaptive [`PartialFlushController`] for cache-sized partial flushes.
    /// Disabled for grouping sets and soft-limited DISTINCT queries.
    partial_flush: Option<PartialFlushController>,

    /// Optional soft limit on the number of groups to accumulate before output.
    ///
    /// Invariant: when this is `Some(..)`, the accumulators inside `hash_table` must
    /// be empty. See struct comments for details.
    group_values_soft_limit: Option<usize>,

    /// The hash table owns the lower-level state for emitting output batches.
    hash_table: Option<AggregateHashTable<PartialMarker>>,
}

/// Hash aggregation is implemented in two stages: partial and final. This
/// stream implements the final stage.
///
/// See [`PartialHashAggregateStream`] for details.
pub(crate) struct FinalHashAggregateStream {
    /// Output schema: group columns followed by final aggregate value columns.
    schema: SchemaRef,

    /// Input batches containing partial aggregate state rows.
    input: SendableRecordBatchStream,

    /// Execution metrics shared with the aggregate plan node.
    baseline_metrics: BaselineMetrics,

    /// Memory reservation for group keys, accumulators, and spill sorting.
    reservation: MemoryReservation,

    /// See comments for the same variable in [`PartialHashAggregateStream`].
    group_values_soft_limit: Option<usize>,

    /// The hash table owns the lower-level
    /// state for emitting output batches.
    ///
    /// This will be None when creating the stream
    hash_table: Option<AggregateHashTable<FinalMarker>>,
    /// `None` if spilling is not supported by the configured `DiskManager`.
    spill_context: Option<Box<AggregateSpill>>,
}

#[derive(PartialEq)]
enum HandleInputResult {
    ProcessNext,
    ReachedLimit,
    #[expect(clippy::upper_case_acronyms)]
    OOM,
    CacheFlush,
    SwitchToSkipAggregation,
}

impl PartialHashAggregateStream {
    pub fn new(
        agg: &AggregateExec,
        context: &Arc<TaskContext>,
        partition: usize,
    ) -> Result<Self> {
        debug_assert_eq!(agg.mode, super::AggregateMode::Partial);
        debug_assert_eq!(agg.group_clustering_mode, GroupClusteringMode::None);

        let schema = Arc::clone(&agg.schema);
        let input = agg.input.execute(partition, Arc::clone(context))?;
        let batch_size = context.session_config().batch_size();
        let baseline_metrics = BaselineMetrics::new(&agg.metrics, partition);

        // Preserve the existing aggregate metric surface for this plan node.
        let _spill_metrics = SpillMetrics::new(&agg.metrics, partition);
        let reduction_factor = MetricBuilder::new(&agg.metrics)
            .with_type(metrics::MetricType::Summary)
            .ratio_metrics("reduction_factor", partition);
        let early_emit_count =
            MetricBuilder::new(&agg.metrics).counter("early_emit_count", partition);
        let cache_flush_count =
            MetricBuilder::new(&agg.metrics).counter("cache_flush_count", partition);

        let hash_table = AggregateHashTable::<PartialMarker>::new(
            agg,
            partition,
            Arc::clone(&schema),
            batch_size,
        )?;
        let skip_aggregation_probe = if agg.group_by().is_single() {
            let options = &context.session_config().options().execution;
            let probe_ratio_threshold =
                options.skip_partial_aggregation_probe_ratio_threshold;
            // A threshold >= 1.0 means the ratio (num_groups / input_rows) can
            // never exceed it, so the feature is effectively disabled.
            if probe_ratio_threshold >= 1.0 {
                None
            } else {
                let skipped_aggregation_rows = MetricBuilder::new(&agg.metrics)
                    .with_category(MetricCategory::Rows)
                    .counter("skipped_aggregation_rows", partition);
                Some(SkipAggregationProbe::new(
                    options.skip_partial_aggregation_probe_rows_threshold,
                    probe_ratio_threshold,
                    skipped_aggregation_rows,
                ))
            }
        } else {
            None
        };

        let reservation =
            MemoryConsumer::new(format!("PartialHashAggregateStream[{partition}]"))
                // We interpret 'can spill' as 'can handle memory back pressure'.
                // This value needs to be set to true for the default memory pool implementations
                // to ensure fair application of back pressure amongst the memory consumers.
                .with_can_spill(true)
                .register(context.memory_pool());

        // Reserve memory for the initial hash table. that we hold for the lifetime of the stream.
        reservation.try_grow(hash_table.memory_size())?;

        let group_values_soft_limit = agg.limit_options().map(|config| config.limit());
        let group_schema = agg.group_by().group_schema(&agg.input().schema())?;
        let partial_flush = if agg.group_by().is_single()
            && group_values_soft_limit.is_none()
            && let Some(schema_extra_bytes) =
                group_keys_overlap_extra_bytes(group_schema.fields())
        {
            Some(PartialFlushController::new(schema_extra_bytes))
        } else {
            None
        };

        Ok(Self {
            schema,
            input,
            batch_size,
            baseline_metrics,
            reservation,
            reduction_factor,
            early_emit_count,
            cache_flush_count,
            skip_aggregation_probe,
            num_group_cols: agg.group_by().num_group_exprs(),
            partial_flush,
            group_values_soft_limit,
            hash_table: Some(hash_table),
        })
    }

    pub(crate) fn into_stream(self) -> SendableRecordBatchStream {
        let schema = Arc::clone(&self.schema);

        Box::pin(RecordBatchStreamAdapter::new(schema, self.create_stream()))
    }

    /// Entry point for the partial hash aggregate state machine.
    ///
    /// See comments in [`PartialHashAggregateStream`] for high-level ideas.
    fn create_stream(mut self) -> impl Stream<Item = Result<RecordBatch>> {
        async_try_stream(|mut emitter| async move {
            let mut hash_table = self
                .hash_table
                .take()
                .expect("hash_table should not be None");

            debug_assert!(hash_table.is_building());
            let elapsed_compute = self.baseline_metrics.elapsed_compute().clone();

            let mut last_state = HandleInputResult::ProcessNext;
            while let Some(batch) = self.input.next().await.transpose()? {
                let timer = elapsed_compute.timer();
                last_state = self.handle_input_batch(&batch, &mut hash_table)?;

                match last_state {
                    HandleInputResult::ProcessNext => {}
                    HandleInputResult::ReachedLimit
                    | HandleInputResult::SwitchToSkipAggregation => {
                        break;
                    }
                    HandleInputResult::OOM => {
                        let materialized_group_states = hash_table.take_state_batch()?.ok_or_else(|| {
                            internal_datafusion_err!(
                                "Partial hash aggregate ran out of memory with no aggregated groups"
                            )
                        })?;

                        if let Some(controller) = self.partial_flush.as_mut() {
                            controller.on_oom_cleared();
                        }
                        self.early_emit_count.add(1);
                        timer.done();
                        self.emit_partial_batch(
                            materialized_group_states,
                            &mut emitter,
                            hash_table.memory_size(),
                        )
                        .await?;
                    }
                    HandleInputResult::CacheFlush => {
                        let materialized_group_states = hash_table.emit_state_batch()?.ok_or_else(|| {
                            internal_datafusion_err!(
                                "Partial hash aggregate triggered cache flush with no aggregated groups"
                            )
                        })?;

                        // Shrink reservation to post-drain table size before lazily
                        // admitting the tracker's RAII child reservation.
                        self.reservation.try_resize(hash_table.memory_size())?;

                        if let Some(controller) = self.partial_flush.as_mut() {
                            let group_cols = &materialized_group_states.columns()
                                [..self.num_group_cols];
                            controller.observe_flushed_keys(
                                group_cols,
                                materialized_group_states.num_rows(),
                                &self.reservation,
                            )?;
                        }

                        self.cache_flush_count.add(1);
                        timer.done();
                        self.emit_partial_batch(
                            materialized_group_states,
                            &mut emitter,
                            hash_table.memory_size(),
                        )
                        .await?;
                    }
                }
            }

            let timer = elapsed_compute.timer();

            // Release the optional overlap tracker before transitioning to output
            // so `produce_output` accounts solely for the table's own footprint.
            self.partial_flush = None;

            let skip_hash_table =
                if last_state == HandleInputResult::SwitchToSkipAggregation {
                    Some(hash_table.partial_skip_table()?)
                } else {
                    self.close_input();

                    None
                };
            hash_table.start_output()?;

            timer.done();

            self.produce_output(hash_table, &mut emitter).await?;

            if let Some(hash_table) = skip_hash_table {
                self.skip_rest_of_aggregation(hash_table, emitter).await?;
            }

            Ok(())
        })
    }

    /// See comments in [`Self::group_values_soft_limit`] for details.
    fn hit_soft_group_limit(
        &self,
        hash_table: &AggregateHashTable<PartialMarker>,
    ) -> bool {
        self.group_values_soft_limit
            .is_some_and(|limit| limit <= hash_table.building_group_count())
    }

    /// Updates skip aggregation probe state.
    fn update_skip_aggregation_probe(&mut self, input_rows: usize, new_groups: usize) {
        if let Some(probe) = self.skip_aggregation_probe.as_mut() {
            probe.update_state(input_rows, new_groups);
        }
    }

    /// Returns true if the aggregation probe indicates that aggregation
    /// should be skipped.
    fn should_skip_aggregation(&self) -> bool {
        self.skip_aggregation_probe
            .as_ref()
            .is_some_and(|probe| probe.should_skip())
    }

    fn close_input(&mut self) {
        let input_schema = self.input.schema();
        self.input = Box::pin(EmptyRecordBatchStream::new(input_schema));
    }

    /// Aggregate input batch into the hash table
    fn handle_input_batch(
        &mut self,
        batch: &RecordBatch,
        hash_table: &mut AggregateHashTable<PartialMarker>,
    ) -> Result<HandleInputResult> {
        // ----------------------------------
        // Step 1: Aggregate the input batch
        // ----------------------------------
        let input_rows = batch.num_rows();
        self.reduction_factor.add_total(input_rows);
        let groups_before = hash_table.building_group_count();
        hash_table.aggregate_batch(batch)?;

        // --------------------------------
        // Step 2: Soft limit optimization
        // --------------------------------
        if self.hit_soft_group_limit(hash_table) {
            return Ok(HandleInputResult::ReachedLimit);
        }

        // ----------------------------------------------
        // Step 3: Skip partial aggregation optimization
        // ----------------------------------------------
        let new_groups = hash_table.building_group_count() - groups_before;
        self.update_skip_aggregation_probe(input_rows, new_groups);

        // True branch: a decision has been made to skip partial aggregation.
        if self.should_skip_aggregation() {
            return Ok(HandleInputResult::SwitchToSkipAggregation);
        }

        // -------------------------------------------------
        // Step 4: Larger-than-memory execution (early emit)
        // -------------------------------------------------
        let resize_result = self.reservation.try_resize(hash_table.memory_size());
        match resize_result {
            Ok(()) => {}
            Err(DataFusionError::ResourcesExhausted(_)) => {
                return Ok(HandleInputResult::OOM);
            }
            Err(e) => return Err(e),
        }

        // ----------------------------------------------------
        // Step 5: Cache-sized adaptive partial table flushing
        // ----------------------------------------------------
        if let Some(controller) = self.partial_flush.as_mut()
            && controller.should_flush(input_rows, hash_table.building_group_count())
        {
            return Ok(HandleInputResult::CacheFlush);
        }

        Ok(HandleInputResult::ProcessNext)
    }

    /// Emit a materialized partial-state batch in `batch_size` slices.
    async fn emit_partial_batch(
        &mut self,
        mut remaining_groups: RecordBatch,
        emitter: &mut TryEmitter<RecordBatch, DataFusionError>,
        hash_table_mem_size: usize,
    ) -> Result<()> {
        if remaining_groups.num_rows() <= self.batch_size {
            self.reservation.try_resize(hash_table_mem_size)?;
            self.reduction_factor.add_part(remaining_groups.num_rows());
            emitter
                .emit(remaining_groups.record_output(&self.baseline_metrics))
                .await;
            return Ok(());
        }
        let remaining_groups_memory = remaining_groups.get_array_memory_size();

        // The slices below share this batch's buffers: record rows and bytes
        // once here, and count each emitted slice in `output_batches`.
        self.baseline_metrics.record_output_bytes(&remaining_groups);

        match self
            .reservation
            .try_resize(hash_table_mem_size + remaining_groups_memory)
        {
            Ok(()) => {}
            Err(DataFusionError::ResourcesExhausted(_)) => {
                self.reservation.try_resize(hash_table_mem_size)?;
                self.reduction_factor.add_part(remaining_groups.num_rows());
                self.baseline_metrics.record_output_batch();
                emitter.emit(remaining_groups).await;
                return Ok(());
            }
            Err(error) => return Err(error),
        }

        while remaining_groups.num_rows() > self.batch_size {
            let output =
                compact_dictionaries(remaining_groups.slice(0, self.batch_size))?;
            remaining_groups = remaining_groups.slice(
                self.batch_size,
                remaining_groups.num_rows() - self.batch_size,
            );
            self.reduction_factor.add_part(output.num_rows());
            self.baseline_metrics.record_output_batch();
            emitter.emit(output).await;
        }

        let remaining_groups = compact_dictionaries(remaining_groups)?;
        self.reduction_factor.add_part(remaining_groups.num_rows());
        self.reservation.try_shrink(remaining_groups_memory)?;
        self.baseline_metrics.record_output_batch();
        emitter.emit(remaining_groups).await;
        Ok(())
    }

    /// emit partial aggregate state batches.
    async fn produce_output(
        &mut self,
        mut hash_table: AggregateHashTable<PartialMarker>,
        emitter: &mut TryEmitter<RecordBatch, DataFusionError>,
    ) -> Result<()> {
        debug_assert!(!hash_table.is_building());

        let elapsed_compute = self.baseline_metrics.elapsed_compute().clone();
        let mut timer = elapsed_compute.timer();

        loop {
            // The table records output metrics itself: rows and bytes once
            // per materialization, batch count once per slice.
            let Some(batch) = hash_table.next_output_batch(&self.baseline_metrics)?
            else {
                // Only reachable when the table held no groups at all: a
                // non-empty table always reports its last batch together with
                // the `Done` state, which the `try_resize` below already zeroes.
                self.reservation.try_resize(0)?;
                return Ok(());
            };

            debug_assert!(batch.num_rows() > 0);

            // The table hands over its groups as they are materialized and
            // reports a size of 0 once it reaches `Done`, so this releases the
            // reservation before the final batch goes downstream.
            let _ = self.reservation.try_resize(hash_table.memory_size());
            self.reduction_factor.add_part(batch.num_rows());

            timer.done();
            emitter.emit(batch).await;
            timer = elapsed_compute.timer();
        }
    }

    /// convert raw input directly to partial states.
    async fn skip_rest_of_aggregation(
        &mut self,
        mut hash_table: AggregateHashTable<PartialSkipMarker>,
        mut emitter: TryEmitter<RecordBatch, DataFusionError>,
    ) -> Result<()> {
        let elapsed_compute = self.baseline_metrics.elapsed_compute().clone();

        while let Some(batch) = self.input.next().await.transpose()? {
            if let Some(probe) = self.skip_aggregation_probe.as_mut() {
                probe.record_skipped(&batch);
            }

            let result = {
                let _timer = elapsed_compute.timer();
                hash_table.convert_batch_to_state(&batch)?
            };

            emitter
                .emit(result.record_output(&self.baseline_metrics))
                .await;
        }

        self.close_input();

        Ok(())
    }
}

impl FinalHashAggregateStream {
    pub fn new(
        agg: &AggregateExec,
        context: &Arc<TaskContext>,
        partition: usize,
    ) -> Result<Self> {
        debug_assert!(matches!(
            agg.mode,
            super::AggregateMode::Final | super::AggregateMode::FinalPartitioned
        ));
        debug_assert_eq!(agg.group_clustering_mode, GroupClusteringMode::None);

        let input = agg.input.execute(partition, Arc::clone(context))?;
        Self::new_with_input(agg, context, partition, input)
    }

    /// Builds the stream over `input` instead of executing the plan's input.
    pub(in crate::aggregates) fn new_with_input(
        agg: &AggregateExec,
        context: &Arc<TaskContext>,
        partition: usize,
        input: SendableRecordBatchStream,
    ) -> Result<Self> {
        let schema = Arc::clone(&agg.schema);
        let input_schema = input.schema();
        let batch_size = context.session_config().batch_size();
        let baseline_metrics = BaselineMetrics::new(&agg.metrics, partition);
        let spill_metrics = SpillMetrics::new(&agg.metrics, partition);

        let hash_table = AggregateHashTable::<FinalMarker>::new(
            agg,
            partition,
            Arc::clone(&schema),
            batch_size,
        )?;

        let can_spill = context.runtime_env().disk_manager.tmp_files_enabled();
        let spill_context = if can_spill {
            Some(Box::new(AggregateSpill::try_new(
                "FinalHashAggregateSpill",
                agg,
                context,
                partition,
                batch_size,
                &GroupClusteringMode::None,
                &input_schema,
                spill_metrics,
            )?))
        } else {
            None
        };

        let reservation =
            MemoryConsumer::new(format!("FinalHashAggregateStream[{partition}]"))
                .with_can_spill(can_spill)
                .register(context.memory_pool());

        // Reserve memory for the initial hash table. that we hold for the lifetime of the stream.
        reservation.try_grow(hash_table.memory_size())?;

        Ok(Self {
            schema,
            input,
            baseline_metrics,
            reservation,
            group_values_soft_limit: agg.limit_options().map(|config| config.limit()),
            hash_table: Some(hash_table),
            spill_context,
        })
    }

    pub(crate) fn into_stream(self) -> SendableRecordBatchStream {
        let schema = Arc::clone(&self.schema);

        Box::pin(RecordBatchStreamAdapter::new(schema, self.create_stream()))
    }

    /// Entry point for the final hash aggregate flow
    ///
    /// See comments in [`FinalHashAggregateStream`] for high-level ideas.
    fn create_stream(mut self) -> impl Stream<Item = Result<RecordBatch>> {
        async_try_stream(|emitter| async move {
            let mut hash_table = self
                .hash_table
                .take()
                .expect("hash_table should not be None");

            let mut spill_context = self.spill_context.take();

            self.consume_input(&mut hash_table, &mut spill_context)
                .await?;
            self.close_input();

            match spill_context {
                // - If spilled before, perform merging spill runs
                Some(spill_context) if spill_context.has_spills() => {
                    self.produce_output_from_spills(hash_table, spill_context, emitter)
                        .await?
                }
                // Either all the input fit in memory or hit soft group limit with no spilling
                spill_context => {
                    self.produce_output_from_memory(hash_table, spill_context, emitter)
                        .await?
                }
            }

            Ok(())
        })
    }

    fn close_input(&mut self) {
        let input_schema = self.input.schema();
        self.input = Box::pin(EmptyRecordBatchStream::new(input_schema));
    }

    /// See comments in [`Self::group_values_soft_limit`] for details.
    fn hit_soft_group_limit(&self, hash_table: &AggregateHashTable<FinalMarker>) -> bool {
        self.group_values_soft_limit
            .is_some_and(|limit| limit <= hash_table.building_group_count())
    }

    /// Reserve memory for the current aggregate table.
    fn reservation_size_for_table(
        hash_table: &AggregateHashTable<FinalMarker>,
        spill_context: Option<&AggregateSpill>,
    ) -> usize {
        let table_size = hash_table.memory_size();
        if spill_context.is_some() {
            // Count extra space needed for in-memory sorting and spilling. Only
            // count memory for indices, the payload will be materialize incrementally
            // in smaller chunks.
            table_size.saturating_add(
                hash_table
                    .building_group_count()
                    .saturating_mul(size_of::<u32>()),
            )
        } else {
            table_size
        }
    }

    fn spill_table(
        hash_table: &mut AggregateHashTable<FinalMarker>,
        spill_context: &mut AggregateSpill,
        reservation: &MemoryReservation,
    ) -> Result<()> {
        if hash_table.building_group_count() == 0 {
            return Ok(());
        }
        let result = hash_table
            .take_state_batch()
            .and_then(|state| spill_context.sort_and_spill(state));
        reservation
            .try_resize(hash_table.memory_size())
            .map_err(|e| {
                e.context("Decreasing allocation after spilling should succeed")
            })?;
        result
    }

    /// Read input stream, if no memory, then spill and continue reading - aggregate partial state batches into the hash table.
    ///
    /// Spilling: The table cannot reserve enough memory.
    ///           Move all current states into one fully group-key-sorted spill run.
    async fn consume_input(
        &mut self,
        hash_table: &mut AggregateHashTable<FinalMarker>,
        spill_context: &mut Option<Box<AggregateSpill>>,
    ) -> Result<()> {
        let elapsed_compute = self.baseline_metrics.elapsed_compute().clone();

        while let Some(batch) = self.input.next().await.transpose()? {
            let _timer = elapsed_compute.timer();
            // Partial states may retain input-sized buffers. Account for the
            // incoming batch before merging it into the table.
            let batch_memory = incoming_state_batch_reservation_bytes(&batch);
            let admission = if batch_memory > 0 {
                self.reservation.try_grow(batch_memory)
            } else {
                Ok(())
            };
            match admission {
                Ok(()) => {}
                Err(e @ DataFusionError::ResourcesExhausted(_)) => {
                    let Some(spill_ctx) = spill_context.as_mut() else {
                        return Err(e.context(
                            "Final hash aggregate cannot spill because temporary files are not enabled in the DiskManager",
                        ));
                    };
                    Self::spill_table(hash_table, spill_ctx.as_mut(), &self.reservation)?;
                    if self.reservation.try_grow(batch_memory).is_err() {
                        // The batch itself cannot fit into the pool even with an empty table.
                        // Spill the incoming state batch directly so execution can proceed via
                        // spill replay.
                        spill_ctx.sort_and_spill(Some(batch))?;
                        continue;
                    }
                }
                Err(e) => return Err(e),
            }
            hash_table.aggregate_batch(&batch)?;

            // Soft group limits are usually small and rarely coincide with
            // spilling. Once spilling has occurred, skip this optimization to
            // make the internal logic simpler.
            let spilled = spill_context
                .as_ref()
                .is_some_and(|context| context.has_spills());
            if self.hit_soft_group_limit(hash_table) && !spilled {
                break;
            }

            // Replace the input-batch reservation with the table footprint,
            // spilling if the table cannot be reserved.
            let resize_result =
                self.reservation
                    .try_resize(Self::reservation_size_for_table(
                        hash_table,
                        spill_context.as_deref(),
                    ));

            match resize_result {
                Ok(()) => {}

                // The table cannot reserve enough memory.
                // Move all current states into one fully group-key-sorted spill run.
                Err(e @ DataFusionError::ResourcesExhausted(_)) => {
                    let Some(spill_ctx) = spill_context.as_mut() else {
                        return Err(e.context(
                            "Final hash aggregate cannot spill because temporary files are not enabled in the DiskManager",
                        ));
                    };
                    Self::spill_table(hash_table, spill_ctx.as_mut(), &self.reservation)?;
                }
                Err(e) => return Err(e),
            }
        }

        Ok(())
    }

    /// Produce output from spills
    /// 1. Spill in progress in-memory hash table
    /// 2. Switch to clustered final stream
    /// 3. passthrough stream output
    async fn produce_output_from_spills(
        &mut self,
        mut hash_table: AggregateHashTable<FinalMarker>,
        mut spill_context: Box<AggregateSpill>,
        mut emitter: TryEmitter<RecordBatch, DataFusionError>,
    ) -> Result<()> {
        let elapsed_compute = self.baseline_metrics.elapsed_compute().clone();
        let timer = elapsed_compute.timer();

        // Input was exhausted after spilling. Spill the last in-memory run
        hash_table
            .take_state_batch()
            .and_then(|batch| spill_context.sort_and_spill(batch))?;

        // Construct the ordered input used to merge all spill files.
        let mut output_stream =
            self.switch_to_clustered_final_stream(hash_table, spill_context)?;

        timer.done();

        // The clustered final stream records elapsed time and output batches
        // while consuming the merged spill runs, so forwarding does not record them.
        while let Some(batch) = output_stream.next().await.transpose()? {
            emitter.emit(batch).await;
        }

        Ok(())
    }

    /// 1. Constructs a globally ordered input stream by applying a sort-preserving
    ///    merge to all spills.
    /// 2. Constructs a replay stream: a clustered final aggregate stream over the
    ///    fully ordered input constructed from the spills.
    ///
    /// Returns the replay stream
    fn switch_to_clustered_final_stream(
        &mut self,
        hash_table: AggregateHashTable<FinalMarker>,
        spill_context: Box<AggregateSpill>,
    ) -> Result<SendableRecordBatchStream> {
        let metrics = ClusteredAggregateTableMetrics::from_hash_table(&hash_table);
        drop(hash_table);
        self.reservation.try_resize(0)?;
        spill_context.into_replay_stream(
            &self.baseline_metrics,
            metrics,
            self.reservation.new_empty(),
        )
    }

    /// Emit final aggregate value batches:
    /// Input was exhausted without spilling, or the soft group limit was reached.
    async fn produce_output_from_memory(
        &mut self,
        mut hash_table: AggregateHashTable<FinalMarker>,
        spill_context: Option<Box<AggregateSpill>>,
        mut emitter: TryEmitter<RecordBatch, DataFusionError>,
    ) -> Result<()> {
        let elapsed_compute = self.baseline_metrics.elapsed_compute().clone();

        let mut timer = elapsed_compute.timer();
        hash_table.start_output()?;

        loop {
            // The table records output metrics itself: rows and bytes once
            // per materialization, batch count once per slice.
            let Some(batch) = hash_table.next_output_batch(&self.baseline_metrics)?
            else {
                // Only reachable when the table held no groups at all: a
                // non-empty table always reports its last batch together with
                // the `Done` state, which the `try_resize` below already zeroes.
                self.reservation.try_resize(0)?;
                return Ok(());
            };

            // The table hands over its groups as they are materialized and
            // reports a size of 0 once it reaches `Done`, so this releases the
            // reservation before the final batch goes downstream.
            match self.reservation.try_resize(hash_table.memory_size()) {
                Ok(()) => {}
                // The materialized output is bigger than the table was. Write
                // it to disk and stream it back instead of failing the query.
                Err(e @ DataFusionError::ResourcesExhausted(_)) => {
                    let spill_context = spill_context.ok_or_else(|| e.context(
                        "Final hash aggregate cannot spill its output because temporary files are not enabled in the DiskManager",
                    ))?;
                    let remaining = std::iter::from_fn(|| {
                        hash_table
                            .next_output_batch(&self.baseline_metrics)
                            .transpose()
                    });
                    let mut output = spill_context.spill_output(
                        Arc::clone(&self.schema),
                        std::iter::once(Ok(batch)).chain(remaining),
                    )?;
                    drop(hash_table);
                    self.reservation.try_resize(0)?;
                    timer.done();

                    // The spilled batches were already recorded as output
                    // when the table materialized them.
                    while let Some(batch) = output.next().await.transpose()? {
                        emitter.emit(batch).await;
                    }
                    return Ok(());
                }
                Err(e) => return Err(e),
            }

            timer.done();
            emitter.emit(batch).await;
            timer = elapsed_compute.timer();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use super::*;
    use crate::aggregates::GroupClusteringMode;
    use crate::aggregates::clustered_test_util::collect_under_limit;
    use crate::aggregates::{AggregateMode, PhysicalGroupBy};
    use crate::common::collect;
    use crate::execution_plan::ExecutionPlan;
    use crate::test::TestMemoryExec;
    use crate::test::exec::BarrierExec;

    use arrow::array::{
        Array, ArrayRef, AsArray, Int32Array, Int64Array, StringArray, StringViewArray,
    };
    use arrow::datatypes::{DataType, Field, Float64Type, Int32Type, Int64Type, Schema};
    use datafusion_common::Result;
    use datafusion_execution::config::SessionConfig;
    use datafusion_execution::memory_pool::{
        GreedyMemoryPool, MemoryPool, UnboundedMemoryPool,
    };
    use datafusion_execution::runtime_env::RuntimeEnvBuilder;
    use datafusion_functions_aggregate::approx_distinct::approx_distinct_udaf;
    use datafusion_functions_aggregate::average::avg_udaf;
    use datafusion_functions_aggregate::count::count_udaf;
    use datafusion_functions_aggregate::{
        min_max::{max_udaf, min_udaf},
        sum::sum_udaf,
    };
    use datafusion_physical_expr::aggregate::AggregateExprBuilder;
    use datafusion_physical_expr::expressions::{col, lit};
    use futures::channel::mpsc;
    use futures::{FutureExt, StreamExt};
    use rand::rngs::StdRng;
    use rand::{Rng, SeedableRng};
    use std::collections::{BTreeMap, HashSet};

    #[tokio::test]
    async fn test_partial_hash_stream_double_emission_race_condition_bug() -> Result<()> {
        // Switching to skip aggregation must emit each accumulated group once,
        // even when its hash table exceeds the memory limit.

        let schema = Arc::new(Schema::new(vec![
            Field::new("group_col", DataType::Int32, false),
            Field::new("value_col", DataType::Int64, false),
        ]));

        // This high-cardinality batch exceeds the probe thresholds and the memory
        // allowance, and has more groups than one output batch.
        let batch_size = 1024; // We'll set this in session config
        let num_groups = batch_size + 100; // Slightly more than batch_size (1124 groups)

        // Create exactly 1 row per group = 100% cardinality ratio
        let group_ids: Vec<i32> = (0..num_groups as i32).collect();
        let values: Vec<i64> = vec![1; num_groups];

        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(group_ids)),
                Arc::new(Int64Array::from(values)),
            ],
        )?;
        let input_partitions = vec![vec![batch]];

        // Create constrained memory to trigger early emission but not completely fail
        let runtime = RuntimeEnvBuilder::default()
            .with_memory_limit(5 * 1024, 1.0) // fits the initial table but will trigger pressure
            .build_arc()?;

        let mut task_ctx = TaskContext::default().with_runtime(runtime);

        // Decide to skip on this batch before attempting an early emit.
        let mut session_config = task_ctx.session_config().clone();
        session_config = session_config.set(
            "datafusion.execution.batch_size",
            &datafusion_common::ScalarValue::UInt64(Some(1024)),
        );
        session_config = session_config.set(
            "datafusion.execution.skip_partial_aggregation_probe_rows_threshold",
            &datafusion_common::ScalarValue::UInt64(Some(50)),
        );
        session_config = session_config.set(
            "datafusion.execution.skip_partial_aggregation_probe_ratio_threshold",
            &datafusion_common::ScalarValue::Float64(Some(0.8)),
        );
        task_ctx = task_ctx.with_session_config(session_config);
        let task_ctx = Arc::new(task_ctx);

        // Create aggregate: COUNT(*) GROUP BY group_col
        let group_expr = vec![(col("group_col", &schema)?, "group_col".to_string())];
        let aggr_expr = vec![Arc::new(
            AggregateExprBuilder::new(count_udaf(), vec![col("value_col", &schema)?])
                .schema(Arc::clone(&schema))
                .alias("count_value")
                .build()?,
        )];

        let exec = TestMemoryExec::try_new(&input_partitions, Arc::clone(&schema), None)?;
        let exec = Arc::new(TestMemoryExec::update_cache(&Arc::new(exec)));

        // Use Partial mode where the race condition occurs
        let aggregate_exec = AggregateExec::try_new(
            AggregateMode::Partial,
            PhysicalGroupBy::new_single(group_expr),
            aggr_expr,
            vec![None],
            exec,
            Arc::clone(&schema),
        )?;

        // Execute and collect results
        let mut stream =
            PartialHashAggregateStream::new(&aggregate_exec, &Arc::clone(&task_ctx), 0)?
                .into_stream();
        let mut results = Vec::new();

        while let Some(result) = stream.next().await {
            let batch = result?;
            results.push(batch);
        }

        // Count total groups emitted
        let mut total_output_groups = 0;
        for batch in &results {
            total_output_groups += batch.num_rows();
        }

        assert_eq!(
            total_output_groups, num_groups,
            "Unexpected number of groups",
        );
        assert_eq!(
            aggregate_exec
                .metrics()
                .unwrap()
                .sum_by_name("early_emit_count")
                .unwrap()
                .as_usize(),
            0
        );

        // Disable skip aggregation so the same input is emitted on memory pressure.
        let runtime = RuntimeEnvBuilder::default()
            .with_memory_limit(5 * 1024, 1.0)
            .build_arc()?;
        let session_config = task_ctx.session_config().clone().set(
            "datafusion.execution.skip_partial_aggregation_probe_ratio_threshold",
            &datafusion_common::ScalarValue::Float64(Some(2.0)),
        );
        let no_skip_task_ctx = Arc::new(
            TaskContext::default()
                .with_runtime(runtime)
                .with_session_config(session_config),
        );
        let mut stream =
            PartialHashAggregateStream::new(&aggregate_exec, &no_skip_task_ctx, 0)?
                .into_stream();
        while let Some(result) = stream.next().await {
            result?;
        }

        assert_eq!(
            aggregate_exec
                .metrics()
                .unwrap()
                .sum_by_name("early_emit_count")
                .unwrap()
                .as_usize(),
            1
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_partial_hash_stream_skip_aggregation_probe_not_locked_until_skip()
    -> Result<()> {
        // Test that the probe is not locked until we actually decide to skip.
        // This allows us to continue evaluating the skip condition across multiple batches.
        //
        // Scenario:
        // - Batch 1: Hits rows threshold but NOT ratio threshold (low cardinality) -> don't skip
        // - Batch 2: Now hits ratio threshold (high cardinality) -> skip
        //
        // Without the fix, the probe would be locked after batch 1, preventing the skip
        // decision from being made on batch 2.

        let schema = Arc::new(Schema::new(vec![
            Field::new("group_col", DataType::Int32, false),
            Field::new("value_col", DataType::Int32, false),
        ]));

        // Configure thresholds:
        // - probe_rows_threshold: 100 rows
        // - probe_ratio_threshold: 0.8 (80%)
        let probe_rows_threshold = 100;
        let probe_ratio_threshold = 0.8;

        // Batch 1: 100 rows with only 10 unique groups
        // Ratio: 10/100 = 0.1 (10%) < 0.8 -> should NOT skip
        // This will hit the rows threshold but not the ratio threshold
        let batch1_rows = 100;
        let batch1_groups = 10;
        let mut group_ids_batch1 = Vec::new();
        for i in 0..batch1_rows {
            group_ids_batch1.push((i % batch1_groups) as i32);
        }
        let values_batch1: Vec<i32> = vec![1; batch1_rows];

        let batch1 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(group_ids_batch1)),
                Arc::new(Int32Array::from(values_batch1)),
            ],
        )?;

        // Batch 2: 360 rows with 360 unique NEW groups (starting from group 10)
        // After batch 2, total: 460 rows, 370 groups
        // Ratio: 370/460 is about 0.804 (80.4%) > 0.8 -> SHOULD decide to skip
        let batch2_rows = 360;
        let batch2_groups = 360;
        let group_ids_batch2: Vec<i32> = (batch1_groups..(batch1_groups + batch2_groups))
            .map(|x| x as i32)
            .collect();
        let values_batch2: Vec<i32> = vec![1; batch2_rows];

        let batch2 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(group_ids_batch2)),
                Arc::new(Int32Array::from(values_batch2)),
            ],
        )?;

        // Batch 3: This batch should be skipped since we decided to skip after batch 2
        // 100 rows with 100 unique groups (continuing from where batch 2 left off)
        let batch3_rows = 100;
        let batch3_groups = 100;
        let batch3_start_group = batch1_groups + batch2_groups;
        let group_ids_batch3: Vec<i32> = (batch3_start_group
            ..(batch3_start_group + batch3_groups))
            .map(|x| x as i32)
            .collect();
        let values_batch3: Vec<i32> = vec![1; batch3_rows];

        let batch3 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(group_ids_batch3)),
                Arc::new(Int32Array::from(values_batch3)),
            ],
        )?;

        let input_partitions = vec![vec![batch1, batch2, batch3]];

        let runtime = RuntimeEnvBuilder::default().build_arc()?;
        let mut task_ctx = TaskContext::default().with_runtime(runtime);

        // Configure skip aggregation settings
        let mut session_config = task_ctx.session_config().clone();
        session_config = session_config.set(
            "datafusion.execution.skip_partial_aggregation_probe_rows_threshold",
            &datafusion_common::ScalarValue::UInt64(Some(probe_rows_threshold)),
        );
        session_config = session_config.set(
            "datafusion.execution.skip_partial_aggregation_probe_ratio_threshold",
            &datafusion_common::ScalarValue::Float64(Some(probe_ratio_threshold)),
        );
        task_ctx = task_ctx.with_session_config(session_config);
        let task_ctx = Arc::new(task_ctx);

        // Create aggregate: COUNT(*) GROUP BY group_col
        let group_expr = vec![(col("group_col", &schema)?, "group_col".to_string())];
        let aggr_expr = vec![Arc::new(
            AggregateExprBuilder::new(count_udaf(), vec![col("value_col", &schema)?])
                .schema(Arc::clone(&schema))
                .alias("count_value")
                .build()?,
        )];

        let exec = TestMemoryExec::try_new(&input_partitions, Arc::clone(&schema), None)?;
        let exec = Arc::new(TestMemoryExec::update_cache(&Arc::new(exec)));

        // Use Partial mode
        let aggregate_exec = AggregateExec::try_new(
            AggregateMode::Partial,
            PhysicalGroupBy::new_single(group_expr),
            aggr_expr,
            vec![None],
            exec,
            Arc::clone(&schema),
        )?;

        // Execute and collect results
        let mut stream =
            PartialHashAggregateStream::new(&aggregate_exec, &Arc::clone(&task_ctx), 0)?
                .into_stream();
        let mut results = Vec::new();

        while let Some(result) = stream.next().await {
            let batch = result?;
            results.push(batch);
        }

        // Check that skip aggregation actually happened.
        // The key metric is skipped_aggregation_rows.
        let metrics = aggregate_exec.metrics().unwrap();
        let skipped_rows = metrics
            .sum_by_name("skipped_aggregation_rows")
            .map(|m| m.as_usize())
            .unwrap_or(0);

        // We expect batch 3's rows to be skipped (100 rows)
        assert_eq!(
            skipped_rows, batch3_rows,
            "Expected batch 3's rows ({batch3_rows}) to be skipped",
        );

        Ok(())
    }

    /// Under a memory limit that forces early emits before the probe threshold,
    /// partial aggregation must skip unique keys but keep aggregating keys
    /// that the table still reduces.
    #[tokio::test]
    async fn test_partial_aggregation_skip_probe_after_early_emits() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("group_col", DataType::Int32, false),
            Field::new("value_col", DataType::Int64, false),
        ]));
        let batch_rows = 256;
        let num_batches = 40;
        let probe_batches = 16;
        let group_by = PhysicalGroupBy::new_single(vec![(
            col("group_col", &schema)?,
            "group_col".to_string(),
        )]);
        let aggr_expr = vec![Arc::new(
            AggregateExprBuilder::new(count_udaf(), vec![col("value_col", &schema)?])
                .schema(Arc::clone(&schema))
                .alias("count_value")
                .build()?,
        )];

        // Each batch has new keys, each repeated `key_repeats` times.
        let ones: ArrayRef = Arc::new(Int64Array::from(vec![1; batch_rows]));
        let skipped_unique = (num_batches - probe_batches) * batch_rows;
        for (key_repeats, expected_skipped) in [(1, skipped_unique), (2, 0)] {
            let batches = (0..num_batches)
                .map(|i| {
                    let start = (i * batch_rows / key_repeats) as i32;
                    RecordBatch::try_new(
                        Arc::clone(&schema),
                        vec![
                            Arc::new(Int32Array::from_iter_values(
                                (0..batch_rows).map(|r| start + (r / key_repeats) as i32),
                            )),
                            Arc::clone(&ones),
                        ],
                    )
                })
                .collect::<Result<Vec<_>, _>>()?;

            let session_config =
                SessionConfig::new().with_batch_size(batch_rows).set_usize(
                    "datafusion.execution.skip_partial_aggregation_probe_rows_threshold",
                    probe_batches * batch_rows,
                );
            let runtime = RuntimeEnvBuilder::default()
                .with_memory_limit(64 * 1024, 1.0)
                .build_arc()?;
            let task_ctx = Arc::new(
                TaskContext::default()
                    .with_runtime(runtime)
                    .with_session_config(session_config),
            );
            let input = TestMemoryExec::try_new_exec(
                std::slice::from_ref(&batches),
                Arc::clone(&schema),
                None,
            )?;
            let aggregate_exec = AggregateExec::try_new(
                AggregateMode::Partial,
                group_by.clone(),
                aggr_expr.clone(),
                vec![None],
                input,
                Arc::clone(&schema),
            )?;

            let stream = aggregate_exec.execute_typed(0, &task_ctx)?;
            let output = collect(stream.into()).await?;
            // Every input row is counted once, whether skipped or aggregated.
            let counted: i64 = output
                .iter()
                .filter_map(|b| {
                    arrow::compute::sum(b.column(1).as_primitive::<Int64Type>())
                })
                .sum();
            assert_eq!(counted, (num_batches * batch_rows) as i64);

            let metrics = aggregate_exec.metrics().unwrap();
            let metric = |name| metrics.sum_by_name(name).map_or(0, |m| m.as_usize());
            assert!(metric("early_emit_count") > 0, "expected early emits");
            assert_eq!(
                metric("skipped_aggregation_rows"),
                expected_skipped,
                "key_repeats={key_repeats}"
            );
        }
        Ok(())
    }

    /// Builds a partial hash aggregate stream over a single input batch of
    /// `num_groups` distinct groups, running under `memory_limit` bytes.
    ///
    /// The input does not signal end-of-stream until `wait_finish` is called
    /// on the returned [`BarrierExec`], so any output produced before that can
    /// only come from the memory pressure emission path (normal output waits
    /// for all input). Skip partial aggregation is disabled for the same reason.
    fn partial_stream_under_memory_limit(
        memory_limit: usize,
        batch_size: usize,
        num_groups: usize,
    ) -> Result<(
        SendableRecordBatchStream,
        Arc<BarrierExec>,
        Arc<datafusion_execution::runtime_env::RuntimeEnv>,
    )> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("group_col", DataType::Int32, false),
            Field::new("value_col", DataType::Int64, false),
        ]));

        let group_ids: Vec<i32> = (0..num_groups as i32).collect();
        let values: Vec<i64> = vec![1; num_groups];

        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(group_ids)),
                Arc::new(Int64Array::from(values)),
            ],
        )?;
        let input_partitions = vec![vec![batch]];

        let runtime = RuntimeEnvBuilder::default()
            .with_memory_limit(memory_limit, 1.0)
            .build_arc()?;

        let mut task_ctx = TaskContext::default().with_runtime(Arc::clone(&runtime));
        let session_config = task_ctx
            .session_config()
            .clone()
            .set(
                "datafusion.execution.batch_size",
                &datafusion_common::ScalarValue::UInt64(Some(batch_size as u64)),
            )
            .set(
                "datafusion.execution.skip_partial_aggregation_probe_ratio_threshold",
                &datafusion_common::ScalarValue::Float64(Some(1.0)),
            );
        task_ctx = task_ctx.with_session_config(session_config);
        let task_ctx = Arc::new(task_ctx);

        // Create aggregate: COUNT(*) GROUP BY group_col
        let group_expr = vec![(col("group_col", &schema)?, "group_col".to_string())];
        let aggr_expr = vec![Arc::new(
            AggregateExprBuilder::new(count_udaf(), vec![col("value_col", &schema)?])
                .schema(Arc::clone(&schema))
                .alias("count_value")
                .build()?,
        )];

        let input = Arc::new(
            BarrierExec::new(input_partitions, Arc::clone(&schema))
                .without_start_barrier()
                .with_finish_barrier()
                .with_log(false),
        );

        let aggregate_exec = AggregateExec::try_new(
            AggregateMode::Partial,
            PhysicalGroupBy::new_single(group_expr),
            aggr_expr,
            vec![None],
            Arc::clone(&input) as Arc<dyn ExecutionPlan>,
            Arc::clone(&schema),
        )?;

        let stream =
            PartialHashAggregateStream::new(&aggregate_exec, &task_ctx, 0)?.into_stream();

        Ok((stream, input, runtime))
    }

    #[tokio::test]
    async fn test_partial_hash_stream_accounts_held_batch_on_memory_pressure_while_slicing()
    -> Result<()> {
        let batch_size = 1024;
        let num_groups = 4 * batch_size;
        let memory_limit = 100 * 1024;
        let (mut stream, input, runtime) =
            partial_stream_under_memory_limit(memory_limit, batch_size, num_groups)?;

        let first = tokio::time::timeout(Duration::from_secs(5), stream.next())
            .await
            .expect("early emit should occur")
            .expect("stream ended early")?;
        assert_eq!(first.num_rows(), batch_size);

        let held_size = first.get_array_memory_size();
        assert!(runtime.memory_pool.reserved() >= held_size);

        let second = stream.next().await.expect("stream ended early")?;
        assert_eq!(second.num_rows(), batch_size);
        assert_eq!(
            first
                .column(0)
                .as_primitive::<Int32Type>()
                .values()
                .inner()
                .data_ptr(),
            second
                .column(0)
                .as_primitive::<Int32Type>()
                .values()
                .inner()
                .data_ptr(),
            "batches should slice one materialized state batch"
        );

        input.wait_finish().await;
        let mut total_rows = first.num_rows() + second.num_rows();
        while let Some(batch) = stream.next().await {
            total_rows += batch?.num_rows();
        }
        assert_eq!(total_rows, num_groups);
        Ok(())
    }

    #[tokio::test]
    async fn test_partial_hash_stream_emits_whole_batch_when_held_batch_does_not_fit()
    -> Result<()> {
        let batch_size = 1024;
        let num_groups = 4 * batch_size;
        let memory_limit = 32 * 1024;
        let (mut stream, input, runtime) =
            partial_stream_under_memory_limit(memory_limit, batch_size, num_groups)?;

        let first = tokio::time::timeout(Duration::from_secs(5), stream.next())
            .await
            .expect("early emit should occur")
            .expect("stream ended early")?;
        assert_eq!(first.num_rows(), num_groups);
        assert!(first.get_array_memory_size() > memory_limit);
        assert!(runtime.memory_pool.reserved() < first.get_array_memory_size());

        input.wait_finish().await;
        let mut total_rows = first.num_rows();
        while let Some(batch) = stream.next().await {
            total_rows += batch?.num_rows();
        }
        assert_eq!(total_rows, num_groups);
        Ok(())
    }

    #[tokio::test]
    async fn test_partial_hash_stream_releases_held_batch_after_last_slice() -> Result<()>
    {
        let batch_size = 1024;
        let num_slices = 4;
        let num_groups = num_slices * batch_size;
        let memory_limit = 100 * 1024;
        let (mut stream, input, runtime) =
            partial_stream_under_memory_limit(memory_limit, batch_size, num_groups)?;

        let mut held_size = 0;
        for slice_idx in 0..num_slices {
            let slice = if slice_idx == 0 {
                tokio::time::timeout(Duration::from_secs(5), stream.next())
                    .await
                    .expect("early emit should occur")
                    .expect("stream ended early")?
            } else {
                stream.next().await.expect("stream ended early")?
            };
            assert_eq!(slice.num_rows(), batch_size);
            held_size = slice.get_array_memory_size();
            if slice_idx + 1 < num_slices {
                assert!(runtime.memory_pool.reserved() >= held_size);
            } else {
                assert!(runtime.memory_pool.reserved() < held_size);
            }
        }
        assert!(held_size > 0);

        input.wait_finish().await;
        let mut total_rows = num_groups;
        while let Some(batch) = stream.next().await {
            total_rows += batch?.num_rows();
        }
        assert_eq!(total_rows, num_groups);
        Ok(())
    }

    #[derive(Clone, Copy)]
    enum Finish {
        Collect,
        DropDuringReplay,
        InputError,
    }

    #[tokio::test]
    async fn final_hash_spill_replay_with_other_partitions_holding_state() -> Result<()> {
        for spills in [1, 2, 3] {
            run_shared_pool_case(spills, Some(1024 * 1024), Finish::Collect).await?;
        }
        // Collision-mode scratch can exceed a fixed reference budget. Use an
        // unbounded pool so this case always exercises output without spilling.
        run_shared_pool_case(0, None, Finish::Collect).await
    }

    #[tokio::test]
    async fn final_hash_spill_replay_releases_memory_on_drop() -> Result<()> {
        run_shared_pool_case(1, Some(1024 * 1024), Finish::DropDuringReplay).await
    }

    #[tokio::test]
    async fn final_hash_spill_releases_memory_on_input_error() -> Result<()> {
        run_shared_pool_case(1, Some(1024 * 1024), Finish::InputError).await
    }

    /// Partition 0 spills `spills` times and replays while partitions 1..3
    /// keep their aggregate state in the same greedy pool. With `spills` at 0,
    /// partition 0 reads a fixed input that fits in memory.
    ///
    /// Input sizes follow the observed reservations, so the cases do not
    /// depend on the memory accounting of a platform or feature set.
    ///
    /// These cases cover the spill and replay lifecycle in a shared pool:
    /// results, spill metrics, and memory release. Case G in
    /// `aggregate_memory_spill.slt` covers the merge fan-in regression for
    /// issue #25423.
    async fn run_shared_pool_case(
        spills: usize,
        limit: Option<usize>,
        finish: Finish,
    ) -> Result<()> {
        const PARTITIONS: usize = 4;
        /// Partitions 1..3 hold at least this much state.
        const HELD_BYTES: usize = 512 * 1024;
        /// A case that never reaches its target fails instead of looping.
        const MAX_BATCHES: i64 = 1000;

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
        let input = TestMemoryExec::try_new_exec(
            &vec![vec![]; PARTITIONS],
            Arc::clone(&partial_schema),
            None,
        )?;
        let aggregate = AggregateExec::try_new(
            AggregateMode::FinalPartitioned,
            groups.as_final(),
            expressions,
            vec![None; 2],
            input,
            schema,
        )?;
        assert_eq!(
            aggregate.group_clustering_mode(),
            &GroupClusteringMode::None
        );

        let pool: Arc<dyn MemoryPool> = match limit {
            Some(limit) => Arc::new(GreedyMemoryPool::new(limit)),
            None => Arc::new(UnboundedMemoryPool::default()),
        };
        let context = Arc::new(
            TaskContext::default()
                .with_session_config(SessionConfig::new().with_batch_size(128))
                .with_runtime(
                    RuntimeEnvBuilder::new()
                        .with_memory_pool(Arc::clone(&pool))
                        .build_arc()?,
                ),
        );
        let make_stream = |partition| -> Result<_> {
            let (sender, receiver) = mpsc::unbounded();
            let input = Box::pin(RecordBatchStreamAdapter::new(
                Arc::clone(&partial_schema),
                receiver,
            ));
            let stream = FinalHashAggregateStream::new_with_input(
                &aggregate, &context, partition, input,
            )?
            .into_stream();
            Ok((sender, stream))
        };

        // Construct the holders first. Their reservation is the baseline that
        // must survive partition 0's spill/replay lifecycle.
        let mut streams = vec![];
        let mut senders = vec![];
        for partition in 1..PARTITIONS {
            let (sender, stream) = make_stream(partition)?;
            senders.push(sender);
            streams.push(stream);
        }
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
        // Channel inputs return Pending after each supplied batch, so the
        // interleaving below does not depend on task scheduling.
        let mut held_batches = 0;
        while pool.reserved() < HELD_BYTES {
            assert!(held_batches < MAX_BATCHES, "held state stays small");
            for (partition, (sender, stream)) in
                senders.iter().zip(streams.iter_mut()).enumerate()
            {
                let partition = partition + 1;
                sender
                    .unbounded_send(Ok(make_batch(partition as i64, held_batches * 128)))
                    .unwrap();
                assert!(stream.next().now_or_never().is_none());
            }
            held_batches += 1;
        }
        let held = pool.reserved();
        let spill_count = || aggregate.metrics().unwrap().spill_count().unwrap();
        assert_eq!(spill_count(), 0);

        // Do not include partition 0's empty table in `held`: it is correctly
        // released when that stream spills, errors, or is dropped.
        let (partition_zero_sender, mut first) = make_stream(0)?;
        // Feed partition 0 until it has spilled `spills` times. Key (0, 0)
        // repeats in every batch, so replay must merge its sum across runs.
        let mut batches = 0;
        loop {
            let done = if spills == 0 {
                batches == 70
            } else {
                spill_count() >= spills
            };
            if done {
                break;
            }
            assert!(batches < MAX_BATCHES, "partition 0 did not spill");
            partition_zero_sender
                .unbounded_send(Ok(make_batch(0, batches * 128)))
                .unwrap();
            assert!(first.next().now_or_never().is_none());
            batches += 1;
        }
        // Add groups after the last spill so replay also merges the final
        // in-memory run.
        for _ in 0..8 {
            partition_zero_sender
                .unbounded_send(Ok(make_batch(0, batches * 128)))
                .unwrap();
            assert!(first.next().now_or_never().is_none());
            batches += 1;
        }
        assert!(spill_count() >= spills);
        assert_eq!(spill_count() == 0, spills == 0);
        match finish {
            Finish::Collect => {
                partition_zero_sender.close_channel();
                let mut output = collect(first).await?;
                assert_eq!(pool.reserved(), held);
                for sender in &senders {
                    sender.close_channel();
                }
                for stream in streams.drain(..) {
                    output.extend(collect(stream).await?);
                }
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
                assert_eq!(spill_count() == 0, spills == 0);
            }
            Finish::DropDuringReplay => {
                partition_zero_sender.close_channel();
                first.next().await.unwrap()?;
                assert!(pool.reserved() > held);
                drop(first);
                assert_eq!(pool.reserved(), held);
            }
            Finish::InputError => {
                partition_zero_sender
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
        drop(streams);
        assert_eq!(pool.reserved(), 0);
        Ok(())
    }

    /// Every row is a distinct group, so under memory pressure the stream
    /// emits every state. After the emit, `APPROX_DISTINCT` must release the
    /// hashes of the last batch (64 KB for 8192 rows), or reserving the empty
    /// table fails the limit.
    #[tokio::test]
    async fn emitted_states_release_accumulator_scratch() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let batches = [0..8192, 8192..16384, 16384..24576]
            .into_iter()
            .map(|range| {
                let values: ArrayRef = Arc::new(Int64Array::from_iter_values(range));
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![Arc::clone(&values), values],
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        let input = TestMemoryExec::try_new_exec(&[batches], Arc::clone(&schema), None)?;
        let aggregate = AggregateExec::try_new(
            AggregateMode::Partial,
            PhysicalGroupBy::new_single(vec![(col("k", &schema)?, "k".into())]),
            vec![Arc::new(
                AggregateExprBuilder::new(
                    approx_distinct_udaf(),
                    vec![col("v", &schema)?],
                )
                .schema(Arc::clone(&schema))
                .alias("approx_distinct")
                .build()?,
            )],
            vec![None],
            input,
            schema,
        )?;
        assert_eq!(
            aggregate.group_clustering_mode(),
            &GroupClusteringMode::None
        );
        let output = collect_under_limit(&aggregate, 64 * 1024).await?;
        assert_eq!(output.iter().map(|b| b.num_rows()).sum::<usize>(), 24576);
        assert!(
            aggregate
                .metrics()
                .unwrap()
                .sum_by_name("early_emit_count")
                .unwrap()
                .as_usize()
                > 0
        );
        Ok(())
    }

    #[tokio::test]
    async fn final_hash_reserves_incoming_state_batch() -> Result<()> {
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
        let partial = AggregateExec::try_new(
            AggregateMode::Partial,
            group_by.clone(),
            vec![Arc::clone(&aggregate)],
            vec![None],
            empty,
            Arc::clone(&schema),
        )?;
        let state_schema = partial.schema();
        // 64 rows that reference 1 MB of string keys, like the few rows of a `median` state.
        let key_str = "a".repeat(16 * 1024);
        let keys: ArrayRef = Arc::new(StringArray::from_iter_values(
            (0..64).map(|_| key_str.as_str()),
        ));
        let values: ArrayRef = Arc::new(Int64Array::from(vec![1_i64; 64]));
        let batch = RecordBatch::try_new(Arc::clone(&state_schema), vec![keys, values])?;
        let input = TestMemoryExec::try_new_exec(
            &[vec![batch]],
            Arc::clone(&state_schema),
            None,
        )?;
        let final_aggregate = Arc::new(AggregateExec::try_new(
            AggregateMode::Final,
            group_by.as_final(),
            vec![aggregate],
            vec![None],
            input,
            state_schema,
        )?);
        assert_eq!(
            final_aggregate.group_clustering_mode(),
            &GroupClusteringMode::None
        );

        let config = SessionConfig::new();
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(64 * 1024)))
            .with_disk_manager_builder(
                datafusion_execution::disk_manager::DiskManagerBuilder::default()
                    .with_mode(
                        datafusion_execution::disk_manager::DiskManagerMode::Disabled,
                    ),
            )
            .build_arc()?;
        let context = Arc::new(
            TaskContext::default()
                .with_session_config(config.clone())
                .with_runtime(runtime),
        );
        let err = collect(final_aggregate.execute(0, context)?)
            .await
            .unwrap_err();
        assert!(matches!(
            err.find_root(),
            DataFusionError::ResourcesExhausted(_)
        ));

        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(3 * 1024 * 1024)))
            .build_arc()?;
        let context = Arc::new(
            TaskContext::default()
                .with_session_config(config)
                .with_runtime(runtime),
        );
        let output = collect(final_aggregate.execute(0, context)?).await?;
        let result = output[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(result.value(0), 64);
        Ok(())
    }

    /// Spilling the table makes room for a state batch that did not fit next to it.
    #[tokio::test]
    async fn final_hash_spills_to_admit_large_state_batch() -> Result<()> {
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
        let regular_batch = {
            let keys: ArrayRef = Arc::new(StringArray::from_iter_values(
                (0..4000).map(|i| format!("k_{i:04}")),
            ));
            let values: ArrayRef = Arc::new(Int64Array::from(vec![1_i64; 4000]));
            RecordBatch::try_new(Arc::clone(&state), vec![keys, values])?
        };
        // 64 rows of 32 KB string keys (2 MB), like the few rows of a `median` state.
        let large_batch = {
            let large_str = "x".repeat(32 * 1024);
            let keys: ArrayRef = Arc::new(StringArray::from_iter_values(
                (0..64).map(|i| format!("large_{i:02}_{large_str}")),
            ));
            let values: ArrayRef = Arc::new(Int64Array::from(vec![1_i64; 64]));
            RecordBatch::try_new(Arc::clone(&state), vec![keys, values])?
        };
        let input = TestMemoryExec::try_new_exec(
            &[vec![regular_batch, large_batch]],
            Arc::clone(&state),
            None,
        )?;
        let plan = Arc::new(AggregateExec::try_new(
            AggregateMode::Final,
            group_by.as_final(),
            vec![aggregate],
            vec![None],
            input,
            Arc::clone(&state),
        )?);
        // Fits the large batch, but not next to the table of 4000 groups.
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(2400 * 1024)))
            .build_arc()?;
        let context = Arc::new(TaskContext::default().with_runtime(runtime));
        let output = collect(plan.execute(0, context)?).await?;
        assert!(plan.metrics().unwrap().spill_count().unwrap() > 0);
        let rows: usize = output.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, 4064);
        let mut total = 0;
        for b in &output {
            total +=
                arrow::compute::sum(b.column(1).as_primitive::<Int64Type>()).unwrap_or(0);
        }
        assert_eq!(total, 4064);
        Ok(())
    }

    /// When an incoming state batch itself exceeds the memory pool, it is spilled
    /// directly to disk and processed via spill replay.
    #[tokio::test]
    async fn final_hash_spills_when_state_batch_exceeds_pool() -> Result<()> {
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
        // 64 rows of 32 KB string keys (2 MB).
        let large_str = "x".repeat(32 * 1024);
        let keys: ArrayRef = Arc::new(StringArray::from_iter_values(
            (0..64).map(|i| format!("k_{i:02}_{large_str}")),
        ));
        let values: ArrayRef = Arc::new(Int64Array::from(vec![1_i64; 64]));
        let large_batch = RecordBatch::try_new(Arc::clone(&state), vec![keys, values])?;
        let input =
            TestMemoryExec::try_new_exec(&[vec![large_batch]], Arc::clone(&state), None)?;
        let plan = Arc::new(AggregateExec::try_new(
            AggregateMode::Final,
            group_by.as_final(),
            vec![aggregate],
            vec![None],
            input,
            Arc::clone(&state),
        )?);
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
            total +=
                arrow::compute::sum(b.column(1).as_primitive::<Int64Type>()).unwrap_or(0);
        }
        assert_eq!(total, 64);
        Ok(())
    }

    /// Slices of a larger partial output share buffers that the partial
    /// aggregate still reserves, so only their rows are charged.
    #[tokio::test]
    async fn final_hash_does_not_charge_buffers_shared_by_slices() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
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
        // A partial output of 1M groups (16 MB) emitted as 8192-row slices.
        let rows = 1 << 20;
        let output = RecordBatch::try_new(
            Arc::clone(&state),
            vec![
                Arc::new(Int64Array::from((0..rows).collect::<Vec<_>>())) as ArrayRef,
                Arc::new(Int64Array::from(vec![1_i64; rows as usize])),
            ],
        )?;
        let slices = vec![output.slice(0, 8192), output.slice(8192, 8192)];
        let input = TestMemoryExec::try_new_exec(&[slices], Arc::clone(&state), None)?;
        let plan = Arc::new(AggregateExec::try_new(
            AggregateMode::Final,
            group_by.as_final(),
            vec![aggregate],
            vec![None],
            input,
            Arc::clone(&state),
        )?);
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(4 * 1024 * 1024)))
            .build_arc()?;
        let context = Arc::new(TaskContext::default().with_runtime(runtime));
        let output = collect(plan.execute(0, context)?).await?;
        let rows: usize = output.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, 16384);
        Ok(())
    }

    fn int64_kv_schema(key_nullable: bool) -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, key_nullable),
            Field::new("v", DataType::Int64, false),
        ]))
    }

    fn build_partial_sum_exec(
        schema: SchemaRef,
        batches: Vec<RecordBatch>,
        group_cols: &[&str],
    ) -> Result<Arc<AggregateExec>> {
        let input = TestMemoryExec::try_new_exec(&[batches], Arc::clone(&schema), None)?;
        let group_exprs = group_cols
            .iter()
            .map(|&name| Ok((col(name, &schema)?, name.to_string())))
            .collect::<Result<Vec<_>>>()?;
        let aggr = Arc::new(
            AggregateExprBuilder::new(sum_udaf(), vec![col("v", &schema)?])
                .schema(Arc::clone(&schema))
                .alias("sum_v")
                .build()?,
        );
        Ok(Arc::new(AggregateExec::try_new(
            AggregateMode::Partial,
            PhysicalGroupBy::new_single(group_exprs),
            vec![aggr],
            vec![None],
            input,
            schema,
        )?))
    }

    fn agg_metric(agg: &AggregateExec, name: &str) -> usize {
        agg.metrics()
            .unwrap()
            .sum_by_name(name)
            .map_or(0, |m| m.as_usize())
    }

    /// Generates Zipf(s=1.0) key samples in `0..domain` via inverse CDF lookup.
    fn make_zipf_cdf(domain: usize) -> Vec<f64> {
        let mut cdf = Vec::with_capacity(domain);
        let mut acc = 0.0_f64;
        for rank in 1..=domain {
            acc += 1.0 / (rank as f64);
            cdf.push(acc);
        }
        for v in &mut cdf {
            *v /= acc;
        }
        cdf
    }

    fn sample_zipf(cdf: &[f64], rng: &mut StdRng) -> i64 {
        let u: f64 = rng.random_range(0.0..1.0);
        cdf.partition_point(|&p| p < u).min(cdf.len() - 1) as i64
    }

    #[test]
    fn partial_flush_controller_guards_and_edge_cases() {
        // 1. Clustered input (4 rows/key, 8192-row batches) flushes every 2 batches at 4096.
        let mut clustered = PartialFlushController::new(0);
        assert!(!clustered.should_flush(0, 0));
        assert!(!clustered.should_flush(8192, 2048));
        assert!(clustered.should_flush(8192, 4096));
        assert_eq!(clustered.flush_limit, INITIAL_PARTIAL_FLUSH_GROUPS);
        clustered.on_table_cleared();
        assert!(!clustered.should_flush(8192, 2048));
        assert!(clustered.should_flush(8192, 4096));

        // 2. Single batch crossing flush_limit followed by tiny 3-row filtered batch
        //    must wait for a meaningful second interval rather than falsely growing.
        let mut filtered = PartialFlushController::new(0);
        assert!(!filtered.should_flush(8192, 4096));
        assert!(!filtered.should_flush(3, 4096));
        assert_eq!(filtered.flush_limit, INITIAL_PARTIAL_FLUSH_GROUPS);
        assert!(filtered.should_flush(8192, 8192));

        // 3. Oversized single batch exceeding MAX_PARTIAL_FLUSH_GROUPS disables flushing.
        let mut oversized = PartialFlushController::new(0);
        assert!(!oversized.should_flush(300_000, MAX_PARTIAL_FLUSH_GROUPS + 1));
        assert_eq!(oversized.flush_limit, usize::MAX);

        // 4. grow_limit guarantees >= 25% headroom so 8191 does not hug 8192.
        let mut headroom = PartialFlushController::new(0);
        assert!(!headroom.should_flush(16_381, 8_191));
        assert_eq!(headroom.flush_limit, 16_384);

        // 5. Unique high-cardinality input grows flush_limit monotonically and disables.
        let mut unique = PartialFlushController::new(0);
        let mut total_groups = 0;
        for _ in 0..32 {
            total_groups += 8192;
            assert!(!unique.should_flush(8192, total_groups));
        }
        assert_eq!(unique.flush_limit, usize::MAX);

        // 6. Bounded uniform random domains just above power-of-two thresholds must
        //    detect saturation and grow the limit instead of thrashing.
        for domain in [5_000_usize, 10_000, 20_000, 80_000, 150_000] {
            let mut ctrl = PartialFlushController::new(0);
            let mut rng = StdRng::seed_from_u64(domain as u64);
            let mut seen = HashSet::with_capacity(domain);
            for _ in 0..64 {
                for _ in 0..8192 {
                    seen.insert(rng.random_range(0..domain));
                }
                assert!(
                    !ctrl.should_flush(8192, seen.len()),
                    "bounded random domain={domain} should not thrash-flush"
                );
            }
        }

        // 7. Type whitelist, schema-width bound, and chunk-bounded reservation.
        let one_col = |dt: DataType| vec![Arc::new(Field::new("k", dt, false))];
        let node_meta = OVERLAP_SLICE_METADATA_BYTES_PER_NODE;
        let level_scratch = OVERLAP_HASH_CHUNK_ROWS * size_of::<u64>();
        assert_eq!(
            group_keys_overlap_extra_bytes(&one_col(DataType::Int64)),
            Some(node_meta)
        );
        assert_eq!(
            group_keys_overlap_extra_bytes(&one_col(DataType::Utf8View)),
            Some(node_meta)
        );
        assert_eq!(
            group_keys_overlap_extra_bytes(&one_col(DataType::FixedSizeBinary(16))),
            Some(node_meta)
        );
        let struct_i64 =
            DataType::Struct(arrow::datatypes::Fields::from(vec![Field::new(
                "a",
                DataType::Int64,
                false,
            )]));
        assert_eq!(
            group_keys_overlap_extra_bytes(&one_col(struct_i64.clone())),
            Some(level_scratch + 2 * node_meta)
        );
        let ree_i64 = DataType::RunEndEncoded(
            Arc::new(Field::new("run_ends", DataType::Int32, false)),
            Arc::new(Field::new("values", DataType::Int64, true)),
        );
        assert_eq!(
            group_keys_overlap_extra_bytes(&one_col(ree_i64)),
            Some(level_scratch + 2 * node_meta)
        );
        let dict_utf8 =
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
        assert_eq!(group_keys_overlap_extra_bytes(&one_col(dict_utf8)), None);
        assert_eq!(
            group_keys_overlap_extra_bytes(&one_col(DataType::List(Arc::new(
                Field::new("item", DataType::Int64, true)
            )))),
            None
        );
        // Nesting deeper than MAX_OVERLAP_NESTING_DEPTH is rejected.
        let mut deep = DataType::Int64;
        for _ in 0..=MAX_OVERLAP_NESTING_DEPTH {
            deep = DataType::Struct(arrow::datatypes::Fields::from(vec![Field::new(
                "f", deep, false,
            )]));
        }
        assert_eq!(group_keys_overlap_extra_bytes(&one_col(deep)), None);
        // Wide Struct exceeding MAX_OVERLAP_SCHEMA_NODES (e.g. 128 fields) is rejected.
        let wide_struct = DataType::Struct(arrow::datatypes::Fields::from(
            (0..128)
                .map(|i| Field::new(format!("f{i}"), DataType::Int64, false))
                .collect::<Vec<_>>(),
        ));
        assert_eq!(group_keys_overlap_extra_bytes(&one_col(wide_struct)), None);

        // 8. Tracker RAII MemoryReservation: exact charge (including multi-col /
        //    nested slice metadata), instant release on disable(), and clean
        //    refusal without stale charge on tight pool.
        {
            let flat_extra =
                group_keys_overlap_extra_bytes(&one_col(DataType::Int64)).unwrap();
            let flat_bytes = FlushOverlapTracker::reserved_bytes(flat_extra);
            let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(flat_bytes));
            let parent = MemoryConsumer::new("parent").register(&pool);
            let mut ctrl = PartialFlushController::new(flat_extra);
            let col_a: ArrayRef = Arc::new(Int64Array::from_iter_values(0..64i64));
            ctrl.observe_flushed_keys(&[col_a], 64, &parent).unwrap();
            assert_eq!(pool.reserved(), flat_bytes);
            ctrl.disable();
            assert_eq!(
                pool.reserved(),
                0,
                "disable() must release tracker immediately"
            );

            // Multi-column + Struct schema includes child scratch + slice metadata.
            let nested_fields = vec![
                Arc::new(Field::new("s", struct_i64, false)),
                Arc::new(Field::new("k2", DataType::Int64, false)),
            ];
            let nested_extra = group_keys_overlap_extra_bytes(&nested_fields).unwrap();
            assert_eq!(nested_extra, level_scratch + 3 * node_meta);
            let nested_bytes = FlushOverlapTracker::reserved_bytes(nested_extra);
            let nested_pool: Arc<dyn MemoryPool> =
                Arc::new(GreedyMemoryPool::new(nested_bytes));
            let nested_parent = MemoryConsumer::new("nested").register(&nested_pool);
            let mut nested_ctrl = PartialFlushController::new(nested_extra);
            let s_arr: ArrayRef = Arc::new(
                arrow::array::StructArray::try_new(
                    arrow::datatypes::Fields::from(vec![Field::new(
                        "a",
                        DataType::Int64,
                        false,
                    )]),
                    vec![Arc::new(Int64Array::from_iter_values(0..64i64)) as ArrayRef],
                    None,
                )
                .unwrap(),
            );
            let k2_arr: ArrayRef = Arc::new(Int64Array::from_iter_values(0..64i64));
            let nested_cols = [s_arr, k2_arr];
            nested_ctrl
                .observe_flushed_keys(&nested_cols, 64, &nested_parent)
                .unwrap();
            assert_eq!(nested_pool.reserved(), nested_bytes);
            nested_ctrl.disable();
            assert_eq!(nested_pool.reserved(), 0);

            let tight_pool: Arc<dyn MemoryPool> =
                Arc::new(GreedyMemoryPool::new(nested_bytes - 1));
            let tight_parent = MemoryConsumer::new("tight").register(&tight_pool);
            let mut tight_ctrl = PartialFlushController::new(nested_extra);
            tight_ctrl
                .observe_flushed_keys(&nested_cols, 64, &tight_parent)
                .unwrap();
            assert!(tight_ctrl.is_disabled());
            assert_eq!(tight_pool.reserved(), 0);
        }

        // 9. Cumulative 62-bit fingerprint tracker: verify in-place thinning
        //    invariants, order-independent 2-phase probing, disjoint/moderate/high
        //    overlap, blind-spot guards, 64 repeating sorted 32,768-key chunks,
        //    and 80% hot + 100K uniform tail convergence.
        let synth_hash = |x: u64| -> u64 {
            let z = x.wrapping_add(1).wrapping_mul(0x9e37_79b9_7f4a_7c15);
            (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9)
        };
        let synth_hashes =
            |range: std::ops::Range<u64>| -> Vec<u64> { range.map(synth_hash).collect() };

        // Thinning invariant test: feed 64K distinct keys (triggering multiple
        // in-place thins) and verify exact lookup of all surviving keys and zero
        // dirty bits or dropped entries.
        let mut thin_tracker = FlushOverlapTracker::new_untracked_for_test();
        for chunk in 0..16u64 {
            let hashes = synth_hashes((chunk * 4096)..((chunk + 1) * 4096));
            assert_eq!(
                thin_tracker.observe_flush_hashes(&hashes),
                OverlapAction::Keep
            );
        }
        assert!(thin_tracker.sample_mask > OVERLAP_INITIAL_SAMPLE_MASK);
        let mut expected_surviving = 0usize;
        for k in 0..(16 * 4096u64) {
            let entry = FlushOverlapTracker::encode_hash(synth_hash(k));
            let should_survive =
                FlushOverlapTracker::passes_sample(entry, thin_tracker.sample_mask);
            assert_eq!(
                thin_tracker.contains(entry),
                should_survive,
                "key {k} membership mismatch after thinning"
            );
            if should_survive {
                expected_surviving += 1;
            }
        }
        assert_eq!(thin_tracker.len, expected_surviving);
        assert!(thin_tracker.slots.iter().all(|&s| (s & 1) == 0));

        // Phase-1 frozen-snapshot order independence: starting at 1,024 entries
        // (capacity boundary where any novel insert triggers thin()), observing
        // 32 historical mask-7-only hits + 128 novel mask-15 entries must yield
        // identical decisions regardless of row order within the flush.
        {
            let mut base_hashes = Vec::with_capacity(OVERLAP_MAX_ENTRIES);
            let mut hist_mask7_only = Vec::with_capacity(32);
            let mut next = 1u64;
            while base_hashes.len() < OVERLAP_MAX_ENTRIES {
                let h = synth_hash(next);
                next += 1;
                let e = FlushOverlapTracker::encode_hash(h);
                if FlushOverlapTracker::passes_sample(e, OVERLAP_INITIAL_SAMPLE_MASK) {
                    if hist_mask7_only.len() < 32
                        && !FlushOverlapTracker::passes_sample(e, 15)
                    {
                        hist_mask7_only.push(h);
                    }
                    base_hashes.push(h);
                }
            }
            assert_eq!(hist_mask7_only.len(), 32);
            let mut novel_mask15 = Vec::with_capacity(128);
            while novel_mask15.len() < 128 {
                let h = synth_hash(next);
                next += 1;
                let e = FlushOverlapTracker::encode_hash(h);
                if FlushOverlapTracker::passes_sample(e, 15) {
                    novel_mask15.push(h);
                }
            }

            let mut hist_first = FlushOverlapTracker::new_untracked_for_test();
            assert_eq!(
                hist_first.observe_flush_hashes(&base_hashes),
                OverlapAction::Keep
            );
            assert_eq!(hist_first.len, OVERLAP_MAX_ENTRIES);
            assert_eq!(hist_first.sample_mask, OVERLAP_INITIAL_SAMPLE_MASK);

            let mut novel_first = FlushOverlapTracker::new_untracked_for_test();
            assert_eq!(
                novel_first.observe_flush_hashes(&base_hashes),
                OverlapAction::Keep
            );

            let mut order_a = hist_mask7_only.clone();
            order_a.extend_from_slice(&novel_mask15);
            let mut order_b = novel_mask15;
            order_b.extend_from_slice(&hist_mask7_only);

            let act_a = hist_first.observe_flush_hashes(&order_a);
            let act_b = novel_first.observe_flush_hashes(&order_b);
            assert_eq!(act_a, OverlapAction::Grow2x);
            assert_eq!(act_a, act_b, "overlap decision must be row-order invariant");
            // Post-thinning snapshots must also be identical so any subsequent
            // common flush produces the exact same decision.
            assert_eq!(hist_first.sample_mask, novel_first.sample_mask);
            assert_eq!(hist_first.len, novel_first.len);
            let mut followup = order_a[..40].to_vec();
            followup.extend(synth_hashes(50_000..54_000));
            assert_eq!(
                hist_first.observe_flush_hashes(&followup),
                novel_first.observe_flush_hashes(&followup),
                "post-thinning subsequent flush decision must be permutation invariant"
            );
        }

        // Exact minimal-mask permutation invariance for both Phase 1 (staging)
        // and Phase 2 (commit): 1,024 distinct entries that all pass mask 15
        // (first 32 have bit 44 set, so they fail mask 31) plus 1 outlier that
        // passes mask 7 but fails mask 15. Regardless of whether the outlier
        // arrives first or last, thinning must stop at mask 15, retain all
        // 1,024 entries, and return Grow4x when replaying the 32 bit-44 keys.
        {
            let core_1024: Vec<u64> = (0..1024u64)
                .map(|i| {
                    let base = (i << 2) | 2;
                    if i < 32 { base | (1u64 << 44) } else { base }
                })
                .collect();
            let outlier = (1u64 << 43) | (1024u64 << 2) | 2;
            let replay_32 = &core_1024[..32];

            // Phase 1 (staging from empty tracker): outlier-first vs outlier-last.
            let mut p1_first = Vec::with_capacity(1025);
            p1_first.push(outlier);
            p1_first.extend_from_slice(&core_1024);
            let mut p1_last = core_1024.clone();
            p1_last.push(outlier);

            let mut t_p1_a = FlushOverlapTracker::new_untracked_for_test();
            let mut t_p1_b = FlushOverlapTracker::new_untracked_for_test();
            assert_eq!(t_p1_a.observe_flush_hashes(&p1_first), OverlapAction::Keep);
            assert_eq!(t_p1_b.observe_flush_hashes(&p1_last), OverlapAction::Keep);
            assert_eq!(t_p1_a.sample_mask, 15);
            assert_eq!(t_p1_b.sample_mask, 15);
            assert_eq!(t_p1_a.len, OVERLAP_MAX_ENTRIES);
            assert_eq!(t_p1_b.len, OVERLAP_MAX_ENTRIES);
            for &fp in &core_1024 {
                assert!(t_p1_a.contains(fp));
                assert!(t_p1_b.contains(fp));
            }
            assert_eq!(
                t_p1_a.observe_flush_hashes(replay_32),
                OverlapAction::Grow4x
            );
            assert_eq!(
                t_p1_b.observe_flush_hashes(replay_32),
                OverlapAction::Grow4x
            );

            // Phase 2 (commit): seed first 1,023 entries, then permute final
            // entry and outlier in the next flush.
            let mut t_p2_a = FlushOverlapTracker::new_untracked_for_test();
            let mut t_p2_b = FlushOverlapTracker::new_untracked_for_test();
            assert_eq!(
                t_p2_a.observe_flush_hashes(&core_1024[..1023]),
                OverlapAction::Keep
            );
            assert_eq!(
                t_p2_b.observe_flush_hashes(&core_1024[..1023]),
                OverlapAction::Keep
            );
            assert_eq!(
                t_p2_a.observe_flush_hashes(&[outlier, core_1024[1023]]),
                OverlapAction::Keep
            );
            assert_eq!(
                t_p2_b.observe_flush_hashes(&[core_1024[1023], outlier]),
                OverlapAction::Keep
            );
            assert_eq!(t_p2_a.sample_mask, 15);
            assert_eq!(t_p2_b.sample_mask, 15);
            assert_eq!(t_p2_a.len, OVERLAP_MAX_ENTRIES);
            assert_eq!(t_p2_b.len, OVERLAP_MAX_ENTRIES);
            for &fp in &core_1024 {
                assert!(t_p2_a.contains(fp));
                assert!(t_p2_b.contains(fp));
            }
            assert_eq!(
                t_p2_a.observe_flush_hashes(replay_32),
                OverlapAction::Grow4x
            );
            assert_eq!(
                t_p2_b.observe_flush_hashes(replay_32),
                OverlapAction::Grow4x
            );
        }

        // Saturation fallback & permutation invariance:
        // 1. 2,048 distinct fingerprints whose top 24 bits are zero exceed the
        //    table capacity at OVERLAP_MAX_SAMPLE_MASK and deterministically
        //    return Disable in both forward and reverse orders (preventing
        //    both order-dependent retention and unbounded periodic Keep loops).
        // 2. Filling 1,024 entries at OVERLAP_MAX_SAMPLE_MASK then observing a
        //    1,025th distinct qualifying fingerprint in a later flush triggers
        //    Phase-2 overflow and deterministically disables cache flushing.
        {
            let saturated_fwd: Vec<u64> = (0..2048u64).map(|i| (i << 2) | 2).collect();
            let mut saturated_rev = saturated_fwd.clone();
            saturated_rev.reverse();

            let mut sat_fwd_tracker = FlushOverlapTracker::new_untracked_for_test();
            let mut sat_rev_tracker = FlushOverlapTracker::new_untracked_for_test();
            assert_eq!(
                sat_fwd_tracker.observe_flush_hashes(&saturated_fwd),
                OverlapAction::Disable
            );
            assert_eq!(
                sat_rev_tracker.observe_flush_hashes(&saturated_rev),
                OverlapAction::Disable
            );

            let mut sat_ctrl = PartialFlushController::new(0);
            sat_ctrl.overlap_tracker =
                Some(FlushOverlapTracker::new_untracked_for_test());
            // First flush fills exactly 1,024 entries at OVERLAP_MAX_SAMPLE_MASK.
            let first_1024: Vec<u64> = (0..1024u64).map(|i| (i << 2) | 2).collect();
            let mut phase2_tracker = FlushOverlapTracker::new_untracked_for_test();
            phase2_tracker.sample_mask = OVERLAP_MAX_SAMPLE_MASK;
            assert_eq!(
                phase2_tracker.observe_flush_hashes(&first_1024),
                OverlapAction::Keep
            );
            assert_eq!(phase2_tracker.len, OVERLAP_MAX_ENTRIES);
            // Next flush introduces 1 discarded fingerprint + 4,095 outside mask:
            // Phase-2 overflow must immediately return Disable (not Keep).
            let mut periodic_flush = vec![(1024u64 << 2) | 2];
            periodic_flush.extend((0..4095u64).map(|i| (1u64 << 40) | (i << 2) | 2));
            let action = phase2_tracker.observe_flush_hashes(&periodic_flush);
            assert_eq!(action, OverlapAction::Disable);
            sat_ctrl.apply_overlap_action(action);
            assert!(sat_ctrl.is_disabled());
            assert!(sat_ctrl.overlap_tracker.is_none());
        }

        // Direct overlap action checks: disjoint -> Keep, 10% -> Grow2x, 40% -> Grow4x.
        let batch_a = synth_hashes(0..4096);
        let batch_disjoint = synth_hashes(4096..8192);
        let mut batch_10pct = synth_hashes(0..410);
        batch_10pct.extend(synth_hashes(10_000..13_686));
        let mut batch_40pct = synth_hashes(0..1638);
        batch_40pct.extend(synth_hashes(20_000..22_458));

        let mut t1 = FlushOverlapTracker::new_untracked_for_test();
        assert_eq!(t1.observe_flush_hashes(&batch_a), OverlapAction::Keep);
        assert_eq!(
            t1.observe_flush_hashes(&batch_disjoint),
            OverlapAction::Keep
        );

        let mut t2 = FlushOverlapTracker::new_untracked_for_test();
        let _ = t2.observe_flush_hashes(&batch_a);
        assert_eq!(t2.observe_flush_hashes(&batch_10pct), OverlapAction::Grow2x);

        let mut t3 = FlushOverlapTracker::new_untracked_for_test();
        let _ = t3.observe_flush_hashes(&batch_a);
        assert_eq!(t3.observe_flush_hashes(&batch_40pct), OverlapAction::Grow4x);

        // Blind-spot safeguard 1: adversarial 32,768 keys all failing initial
        // sample mask = 7 must hit consecutive-zero-sample growth and converge
        // instead of thrashing forever.
        {
            let mut blind_keys = Vec::with_capacity(32_768);
            let mut cand = 0u64;
            while blind_keys.len() < 32_768 {
                let h = synth_hash(cand);
                let e = FlushOverlapTracker::encode_hash(h);
                if !FlushOverlapTracker::passes_sample(e, OVERLAP_INITIAL_SAMPLE_MASK) {
                    blind_keys.push((cand, h));
                }
                cand += 1;
            }
            let mut ctrl = PartialFlushController::new(0);
            ctrl.overlap_tracker = Some(FlushOverlapTracker::new_untracked_for_test());
            let mut flushes = 0usize;
            let mut emitted_flushed = 0usize;
            let mut table: Vec<(u64, u64)> = Vec::new();
            let mut table_set: HashSet<u64> = HashSet::new();
            for _rep in 0..64 {
                for chunk in blind_keys.chunks(2048) {
                    for &(k, h) in chunk {
                        if table_set.insert(k) {
                            table.push((k, h));
                        }
                    }
                    if ctrl.should_flush(8192, table.len()) {
                        let hashes: Vec<u64> = table.iter().map(|&(_, h)| h).collect();
                        let action = ctrl
                            .overlap_tracker
                            .as_mut()
                            .unwrap()
                            .observe_flush_hashes(&hashes);
                        ctrl.on_table_cleared();
                        ctrl.apply_overlap_action(action);
                        emitted_flushed += table.len();
                        table.clear();
                        table_set.clear();
                        flushes += 1;
                    }
                }
            }
            let total_emitted = emitted_flushed + table.len();
            assert!(
                flushes <= 15 && total_emitted <= 32_768 * 8,
                "adversarial blind-spot keys must converge: flushes={flushes}, emitted={total_emitted}"
            );
            assert!(ctrl.flush_limit > 32_768);
        }

        // Blind-spot safeguard 2: after a 1M-key clustered prefix raises
        // sample_mask to high thinning (keeping flush_limit at 4,096 with zero
        // false triggers), repeating a 4,096-key zero-sample suffix must grow
        // within <= 3 blind flushes and stop flushing permanently.
        {
            let mut ctrl = PartialFlushController::new(0);
            ctrl.overlap_tracker = Some(FlushOverlapTracker::new_untracked_for_test());
            for flush_idx in 0..256u64 {
                let hashes = synth_hashes((flush_idx * 4096)..((flush_idx + 1) * 4096));
                let action = ctrl
                    .overlap_tracker
                    .as_mut()
                    .unwrap()
                    .observe_flush_hashes(&hashes);
                ctrl.apply_overlap_action(action);
            }
            assert_eq!(
                ctrl.flush_limit, INITIAL_PARTIAL_FLUSH_GROUPS,
                "1M clustered distinct keys must not falsely trigger blind-spot growth"
            );
            let mask = ctrl.overlap_tracker.as_ref().unwrap().sample_mask;
            assert!(mask >= 511);

            let mut blind_suffix = Vec::with_capacity(4096);
            let mut cand = 2_000_000u64;
            while blind_suffix.len() < 4096 {
                let h = synth_hash(cand);
                if !FlushOverlapTracker::passes_sample(
                    FlushOverlapTracker::encode_hash(h),
                    mask,
                ) {
                    blind_suffix.push((cand, h));
                }
                cand += 1;
            }
            let mut suffix_flushes = 0usize;
            let mut table: Vec<(u64, u64)> = Vec::new();
            let mut table_set: HashSet<u64> = HashSet::new();
            for _rep in 0..64 {
                for chunk in blind_suffix.chunks(2048) {
                    for &(k, h) in chunk {
                        if table_set.insert(k) {
                            table.push((k, h));
                        }
                    }
                    if ctrl.should_flush(8192, table.len()) {
                        let hashes: Vec<u64> = table.iter().map(|&(_, h)| h).collect();
                        let action = ctrl
                            .overlap_tracker
                            .as_mut()
                            .unwrap()
                            .observe_flush_hashes(&hashes);
                        ctrl.on_table_cleared();
                        ctrl.apply_overlap_action(action);
                        table.clear();
                        table_set.clear();
                        suffix_flushes += 1;
                    }
                }
            }
            assert_eq!(
                suffix_flushes, OVERLAP_MAX_ZERO_SAMPLE_FLUSHES as usize,
                "zero-sample suffix must trigger growth in exactly 3 blind flushes and stop"
            );
            assert_eq!(ctrl.flush_limit, INITIAL_PARTIAL_FLUSH_GROUPS * 2);
        }

        // Repeating sorted chunks model: 64 chunks of 32,768 keys x 4 rows.
        let mut ctrl = PartialFlushController::new(0);
        ctrl.overlap_tracker = Some(FlushOverlapTracker::new_untracked_for_test());
        let mut total_flushed_rows = 0usize;
        let mut flushes = 0usize;
        let mut table_keys: HashSet<u64> = HashSet::new();
        for _chunk in 0..64 {
            for batch_idx in 0..16u64 {
                let start_key = batch_idx * 2048;
                for k in start_key..(start_key + 2048) {
                    table_keys.insert(k);
                }
                if ctrl.should_flush(8192, table_keys.len()) {
                    let hashes: Vec<u64> =
                        table_keys.iter().map(|&k| synth_hash(k)).collect();
                    let action = ctrl
                        .overlap_tracker
                        .as_mut()
                        .unwrap()
                        .observe_flush_hashes(&hashes);
                    ctrl.on_table_cleared();
                    ctrl.apply_overlap_action(action);
                    total_flushed_rows += table_keys.len();
                    table_keys.clear();
                    flushes += 1;
                }
            }
        }
        let total_emitted = total_flushed_rows + table_keys.len();
        assert!(
            flushes <= 12 && total_emitted <= 32_768 * 3,
            "64 repeating 32K sorted chunks should converge fast: flushes={flushes}, emitted={total_emitted}"
        );

        // Large skewed tail model: 80% hot key + 100,000 uniform tail converges in <= 10 flushes.
        let mut ctrl_tail = PartialFlushController::new(0);
        ctrl_tail.overlap_tracker = Some(FlushOverlapTracker::new_untracked_for_test());
        let mut rng = StdRng::seed_from_u64(42);
        let mut tail_flushes = 0usize;
        let mut first_growth_flush = None;
        let mut tail_keys: HashSet<u64> = HashSet::new();
        for _ in 0..400 {
            for _ in 0..8192 {
                let k = if rng.random_ratio(4, 5) {
                    0
                } else {
                    1 + rng.random_range(0..100_000u64)
                };
                tail_keys.insert(k);
            }
            if ctrl_tail.should_flush(8192, tail_keys.len()) {
                let hashes: Vec<u64> = tail_keys.iter().map(|&k| synth_hash(k)).collect();
                let prev_limit = ctrl_tail.flush_limit;
                let action = ctrl_tail
                    .overlap_tracker
                    .as_mut()
                    .unwrap()
                    .observe_flush_hashes(&hashes);
                ctrl_tail.on_table_cleared();
                ctrl_tail.apply_overlap_action(action);
                tail_flushes += 1;
                if ctrl_tail.flush_limit > prev_limit && first_growth_flush.is_none() {
                    first_growth_flush = Some(tail_flushes);
                }
                tail_keys.clear();
            }
        }
        assert!(
            first_growth_flush.is_some_and(|f| f <= 6),
            "80% hot + 100K tail should start growing within <= 6 flushes, got {first_growth_flush:?}"
        );
        assert!(
            tail_flushes <= 12,
            "80% hot + 100K tail should converge in <= 12 flushes, got {tail_flushes}"
        );
    }

    /// Clustered high-cardinality input triggers cache-sized partial flushes,
    /// keeps `early_emit_count` at 0, and produces exact 2-stage results across
    /// NULL keys, flush-boundary-straddling keys, and multiple aggregate functions.
    #[tokio::test]
    async fn partial_cache_flush_clustered_with_nulls_and_multi_aggs() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, true),
            Field::new("v", DataType::Int64, true),
            Field::new("f", DataType::Float64, true),
        ]));

        let batch_rows = 4096;
        let total_groups = 12_000_i64;
        let mut raw_keys: Vec<Option<i64>> =
            Vec::with_capacity(total_groups as usize * 4 + 100);
        let mut raw_vals: Vec<Option<i64>> =
            Vec::with_capacity(total_groups as usize * 4 + 100);
        for g in 0..total_groups {
            if g % 2_500 == 0 {
                raw_keys.push(None);
                raw_vals.push(Some(g + 1));
                raw_keys.push(None);
                raw_vals.push(None);
            }
            for r in 0..4_i64 {
                raw_keys.push(Some(g));
                raw_vals.push(if r == 3 && g % 5 == 0 {
                    None
                } else {
                    Some(g * 10 + r + 1)
                });
            }
        }

        type ExpectedAgg = (Option<i64>, i64, Option<i64>, Option<i64>);
        let mut expected: BTreeMap<Option<i64>, ExpectedAgg> = BTreeMap::new();
        for (&k, &v) in raw_keys.iter().zip(raw_vals.iter()) {
            let entry = expected.entry(k).or_insert((None, 0, None, None));
            if let Some(val) = v {
                entry.0 = Some(entry.0.unwrap_or(0) + val);
                entry.1 += 1;
                entry.2 = Some(entry.2.map_or(val, |m| m.min(val)));
                entry.3 = Some(entry.3.map_or(val, |m| m.max(val)));
            }
        }

        let batches: Vec<RecordBatch> = (0..raw_keys.len())
            .step_by(batch_rows)
            .map(|start| {
                let end = (start + batch_rows).min(raw_keys.len());
                let f_vals: Vec<Option<f64>> = raw_vals[start..end]
                    .iter()
                    .map(|v| v.map(|x| x as f64))
                    .collect();
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(Int64Array::from(raw_keys[start..end].to_vec())),
                        Arc::new(Int64Array::from(raw_vals[start..end].to_vec())),
                        Arc::new(arrow::array::Float64Array::from(f_vals)),
                    ],
                )
            })
            .collect::<Result<_, _>>()?;

        let input = TestMemoryExec::try_new_exec(&[batches], Arc::clone(&schema), None)?;
        let group_by =
            PhysicalGroupBy::new_single(vec![(col("k", &schema)?, "k".into())]);
        let aggr_exprs = vec![
            Arc::new(
                AggregateExprBuilder::new(sum_udaf(), vec![col("v", &schema)?])
                    .schema(Arc::clone(&schema))
                    .alias("sum_v")
                    .build()?,
            ),
            Arc::new(
                AggregateExprBuilder::new(count_udaf(), vec![col("v", &schema)?])
                    .schema(Arc::clone(&schema))
                    .alias("count_v")
                    .build()?,
            ),
            Arc::new(
                AggregateExprBuilder::new(avg_udaf(), vec![col("f", &schema)?])
                    .schema(Arc::clone(&schema))
                    .alias("avg_f")
                    .build()?,
            ),
            Arc::new(
                AggregateExprBuilder::new(min_udaf(), vec![col("v", &schema)?])
                    .schema(Arc::clone(&schema))
                    .alias("min_v")
                    .build()?,
            ),
            Arc::new(
                AggregateExprBuilder::new(max_udaf(), vec![col("v", &schema)?])
                    .schema(Arc::clone(&schema))
                    .alias("max_v")
                    .build()?,
            ),
        ];

        let partial = Arc::new(AggregateExec::try_new(
            AggregateMode::Partial,
            group_by.clone(),
            aggr_exprs.clone(),
            vec![None; aggr_exprs.len()],
            input,
            Arc::clone(&schema),
        )?);
        let final_agg = Arc::new(AggregateExec::try_new(
            AggregateMode::Final,
            group_by.as_final(),
            aggr_exprs,
            vec![None; 5],
            Arc::clone(&partial) as Arc<dyn ExecutionPlan>,
            Arc::clone(&schema),
        )?);

        let output =
            collect(final_agg.execute(0, Arc::new(TaskContext::default()))?).await?;

        assert!(
            agg_metric(&partial, "cache_flush_count") >= 2,
            "expected multiple cache flushes for 12,000 clustered groups, got {}",
            agg_metric(&partial, "cache_flush_count")
        );
        assert_eq!(agg_metric(&partial, "early_emit_count"), 0);

        let mut actual_rows = 0;
        for batch in &output {
            let keys = batch.column(0).as_primitive::<Int64Type>();
            let sums = batch.column(1).as_primitive::<Int64Type>();
            let counts = batch.column(2).as_primitive::<Int64Type>();
            let avgs = batch.column(3).as_primitive::<Float64Type>();
            let mins = batch.column(4).as_primitive::<Int64Type>();
            let maxs = batch.column(5).as_primitive::<Int64Type>();
            for row in 0..batch.num_rows() {
                let k = (!keys.is_null(row)).then(|| keys.value(row));
                let (exp_sum, exp_cnt, exp_min, exp_max) = expected
                    .remove(&k)
                    .expect("unexpected or duplicate group key");
                assert_eq!((!sums.is_null(row)).then(|| sums.value(row)), exp_sum);
                assert_eq!(counts.value(row), exp_cnt);
                if let Some(s) = exp_sum {
                    let exp_avg = s as f64 / exp_cnt as f64;
                    assert!((avgs.value(row) - exp_avg).abs() < 1e-9);
                } else {
                    assert!(avgs.is_null(row));
                }
                assert_eq!((!mins.is_null(row)).then(|| mins.value(row)), exp_min);
                assert_eq!((!maxs.is_null(row)).then(|| maxs.value(row)), exp_max);
                actual_rows += 1;
            }
        }
        assert!(expected.is_empty(), "missing {} groups", expected.len());
        assert_eq!(actual_rows, total_groups as usize + 1);
        Ok(())
    }

    /// Bounded random keys just above power-of-two thresholds (5,000 and 10,000)
    /// must not trigger cache-sized flushes, preserving full partial reduction
    /// with zero shuffle amplification.
    #[tokio::test]
    async fn partial_cache_flush_does_not_thrash_on_bounded_random_keys() -> Result<()> {
        let schema = int64_kv_schema(false);
        for domain in [5_000_i64, 10_000_i64] {
            let mut rng = StdRng::seed_from_u64(domain as u64);
            let num_batches = 24;
            let batch_rows = 8192;
            let batches: Vec<RecordBatch> = (0..num_batches)
                .map(|_| {
                    let keys: ArrayRef = Arc::new(Int64Array::from_iter_values(
                        (0..batch_rows).map(|_| rng.random_range(0..domain)),
                    ));
                    let vals: ArrayRef =
                        Arc::new(Int64Array::from(vec![1_i64; batch_rows]));
                    RecordBatch::try_new(Arc::clone(&schema), vec![keys, vals])
                })
                .collect::<Result<_, _>>()?;

            let partial = build_partial_sum_exec(Arc::clone(&schema), batches, &["k"])?;
            let output = collect(
                partial
                    .execute_typed(0, &Arc::new(TaskContext::default()))?
                    .into(),
            )
            .await?;

            assert_eq!(
                agg_metric(&partial, "cache_flush_count"),
                0,
                "domain={domain} should grow flush limit instead of flushing"
            );
            assert_eq!(agg_metric(&partial, "early_emit_count"), 0);

            let emitted_groups: usize = output.iter().map(RecordBatch::num_rows).sum();
            assert_eq!(emitted_groups, domain as usize);
            let total_sum: i64 = output
                .iter()
                .filter_map(|b| {
                    arrow::compute::sum(b.column(1).as_primitive::<Int64Type>())
                })
                .sum();
            assert_eq!(total_sum, (num_batches * batch_rows) as i64);
        }
        Ok(())
    }

    /// Skewed bounded-tail, Zipf, and repeating sorted-chunk distributions
    /// trigger cumulative cross-flush overlap detection, rapidly expand
    /// `flush_limit` instead of thrashing, and produce per-key exact 2-stage
    /// results.
    #[tokio::test]
    async fn partial_cache_flush_controls_skewed_zipf_and_repeated_chunks() -> Result<()>
    {
        let schema = int64_kv_schema(false);
        let batch_rows = 8192;
        let num_batches = 64; // 524,288 rows

        enum Dist {
            HotPlusBoundedTail {
                hot_num: u32,
                hot_den: u32,
                tail: i64,
            },
            Zipf {
                domain: usize,
            },
        }

        let cases = [
            (
                "hot50_tail10k",
                Dist::HotPlusBoundedTail {
                    hot_num: 1,
                    hot_den: 2,
                    tail: 10_000,
                },
                10_001_usize,
                2.5_f64,
            ),
            (
                "hot80_tail10k",
                Dist::HotPlusBoundedTail {
                    hot_num: 4,
                    hot_den: 5,
                    tail: 10_000,
                },
                10_001_usize,
                2.5_f64,
            ),
            (
                "zipf_20k",
                Dist::Zipf { domain: 20_000 },
                20_000_usize,
                3.0_f64,
            ),
        ];

        for (label, dist, max_unique, max_amp) in cases {
            let mut rng = StdRng::seed_from_u64(123);
            let zipf_cdf = match dist {
                Dist::Zipf { domain } => Some(make_zipf_cdf(domain)),
                Dist::HotPlusBoundedTail { .. } => None,
            };
            let mut expected: BTreeMap<i64, i64> = BTreeMap::new();
            let batches: Vec<RecordBatch> = (0..num_batches)
                .map(|_| {
                    let mut ks = Vec::with_capacity(batch_rows);
                    let mut vs = Vec::with_capacity(batch_rows);
                    for r in 0..batch_rows {
                        let k = match dist {
                            Dist::HotPlusBoundedTail {
                                hot_num,
                                hot_den,
                                tail,
                            } => {
                                if rng.random_ratio(hot_num, hot_den) {
                                    0
                                } else {
                                    1 + rng.random_range(0..tail)
                                }
                            }
                            Dist::Zipf { .. } => {
                                sample_zipf(zipf_cdf.as_ref().unwrap(), &mut rng)
                            }
                        };
                        let v = (k % 17) + (r as i64 % 5) + 1;
                        *expected.entry(k).or_insert(0) += v;
                        ks.push(k);
                        vs.push(v);
                    }
                    RecordBatch::try_new(
                        Arc::clone(&schema),
                        vec![
                            Arc::new(Int64Array::from(ks)),
                            Arc::new(Int64Array::from(vs)),
                        ],
                    )
                })
                .collect::<Result<_, _>>()?;

            let partial = build_partial_sum_exec(Arc::clone(&schema), batches, &["k"])?;
            let final_agg = Arc::new(AggregateExec::try_new(
                AggregateMode::Final,
                partial.group_by().as_final(),
                partial.aggr_expr().to_vec(),
                vec![None],
                Arc::clone(&partial) as Arc<dyn ExecutionPlan>,
                Arc::clone(&schema),
            )?);

            let output =
                collect(final_agg.execute(0, Arc::new(TaskContext::default()))?).await?;
            let partial_emitted = agg_metric(&partial, "output_rows");
            let max_allowed = ((max_unique as f64) * max_amp) as usize;
            assert!(
                partial_emitted <= max_allowed,
                "{label}: partial emitted {partial_emitted} rows (> {max_allowed}), flushes={}",
                agg_metric(&partial, "cache_flush_count")
            );

            // Per-key exact verification across all groups.
            for batch in &output {
                let keys = batch.column(0).as_primitive::<Int64Type>();
                let sums = batch.column(1).as_primitive::<Int64Type>();
                for row in 0..batch.num_rows() {
                    let k = keys.value(row);
                    let exp = expected
                        .remove(&k)
                        .unwrap_or_else(|| panic!("{label}: unexpected key {k}"));
                    assert_eq!(sums.value(row), exp, "{label}: sum mismatch for key {k}");
                }
            }
            assert!(
                expected.is_empty(),
                "{label}: missing {} keys",
                expected.len()
            );
        }

        // End-to-end repeating sorted chunks: 16 chunks x 32,768 keys x 4 rows
        // (= 2,097,152 rows) must converge on Chunk 2 with per-key exact sums.
        {
            const CHUNKS: usize = 16;
            const KEYS_PER_CHUNK: usize = 32_768;
            let mut batches = Vec::with_capacity(CHUNKS * 16);
            for chunk_idx in 0..CHUNKS {
                for b in 0..16 {
                    let start_key = (b * 2048) as i64;
                    let mut ks = Vec::with_capacity(batch_rows);
                    let mut vs = Vec::with_capacity(batch_rows);
                    for k in start_key..(start_key + 2048) {
                        for r in 0..4_i64 {
                            ks.push(k);
                            vs.push((k % 13) + (chunk_idx as i64) + r + 1);
                        }
                    }
                    batches.push(RecordBatch::try_new(
                        Arc::clone(&schema),
                        vec![
                            Arc::new(Int64Array::from(ks)),
                            Arc::new(Int64Array::from(vs)),
                        ],
                    )?);
                }
            }

            let partial = build_partial_sum_exec(Arc::clone(&schema), batches, &["k"])?;
            let final_agg = Arc::new(AggregateExec::try_new(
                AggregateMode::Final,
                partial.group_by().as_final(),
                partial.aggr_expr().to_vec(),
                vec![None],
                Arc::clone(&partial) as Arc<dyn ExecutionPlan>,
                Arc::clone(&schema),
            )?);

            let output =
                collect(final_agg.execute(0, Arc::new(TaskContext::default()))?).await?;
            let partial_emitted = agg_metric(&partial, "output_rows");
            assert!(
                partial_emitted <= KEYS_PER_CHUNK * 3,
                "repeated sorted chunks amplified: emitted={partial_emitted}, flushes={}",
                agg_metric(&partial, "cache_flush_count")
            );

            let mut expected_rep: BTreeMap<i64, i64> = (0..(KEYS_PER_CHUNK as i64))
                .map(|k| {
                    let c = CHUNKS as i64;
                    (k, c * (4 * (k % 13) + 10) + 2 * c * (c - 1))
                })
                .collect();
            for batch in &output {
                let keys = batch.column(0).as_primitive::<Int64Type>();
                let sums = batch.column(1).as_primitive::<Int64Type>();
                for row in 0..batch.num_rows() {
                    let k = keys.value(row);
                    let exp = expected_rep
                        .remove(&k)
                        .unwrap_or_else(|| panic!("unexpected or duplicate key {k}"));
                    assert_eq!(sums.value(row), exp, "mismatch for key {k}");
                }
            }
            assert!(
                expected_rep.is_empty(),
                "missing keys: {}",
                expected_rep.len()
            );
        }

        // End-to-end repeating sorted Struct<Int64> chunks: 64 chunks x 32,768
        // keys x 4 rows. Verifies scratch zeroing before `create_hashes` keeps
        // Struct hashes deterministic across chunks and caps partial rows.
        {
            const CHUNKS: usize = 64;
            const KEYS_PER_CHUNK: usize = 32_768;
            let struct_fields = arrow::datatypes::Fields::from(vec![Field::new(
                "id",
                DataType::Int64,
                false,
            )]);
            let struct_schema = Arc::new(Schema::new(vec![
                Field::new("k", DataType::Struct(struct_fields.clone()), false),
                Field::new("v", DataType::Int64, false),
            ]));
            // Build one 16-batch template chunk and clone lightweight Arc slices
            // across 64 repetitions to keep test construction fast.
            let mut template_batches = Vec::with_capacity(16);
            for b in 0..16 {
                let start_key = (b * 2048) as i64;
                let mut ks = Vec::with_capacity(batch_rows);
                let mut vs = Vec::with_capacity(batch_rows);
                for k in start_key..(start_key + 2048) {
                    for r in 0..4_i64 {
                        ks.push(k);
                        vs.push((k % 11) + r + 1);
                    }
                }
                let struct_arr = arrow::array::StructArray::try_new(
                    struct_fields.clone(),
                    vec![Arc::new(Int64Array::from(ks)) as ArrayRef],
                    None,
                )?;
                template_batches.push(RecordBatch::try_new(
                    Arc::clone(&struct_schema),
                    vec![Arc::new(struct_arr), Arc::new(Int64Array::from(vs))],
                )?);
            }
            let mut batches = Vec::with_capacity(CHUNKS * template_batches.len());
            for _ in 0..CHUNKS {
                batches.extend(template_batches.iter().cloned());
            }

            let partial =
                build_partial_sum_exec(Arc::clone(&struct_schema), batches, &["k"])?;
            let final_agg = Arc::new(AggregateExec::try_new(
                AggregateMode::Final,
                partial.group_by().as_final(),
                partial.aggr_expr().to_vec(),
                vec![None],
                Arc::clone(&partial) as Arc<dyn ExecutionPlan>,
                Arc::clone(&struct_schema),
            )?);

            let output =
                collect(final_agg.execute(0, Arc::new(TaskContext::default()))?).await?;
            let struct_flushes = agg_metric(&partial, "cache_flush_count");
            assert!(
                struct_flushes > 0,
                "repeated Struct<Int64> must exercise cache-sized partial flushing"
            );
            let partial_emitted = agg_metric(&partial, "output_rows");
            assert!(
                partial_emitted <= KEYS_PER_CHUNK * 3,
                "repeated sorted Struct<Int64> chunks amplified: emitted={partial_emitted}, flushes={struct_flushes}"
            );

            let mut expected_struct: BTreeMap<i64, i64> = (0..(KEYS_PER_CHUNK as i64))
                .map(|k| (k, (CHUNKS as i64) * (4 * (k % 11) + 10)))
                .collect();
            for batch in &output {
                let st = batch.column(0).as_struct();
                let ids = st.column(0).as_primitive::<Int64Type>();
                let sums = batch.column(1).as_primitive::<Int64Type>();
                for row in 0..batch.num_rows() {
                    let k = ids.value(row);
                    let exp = expected_struct
                        .remove(&k)
                        .unwrap_or_else(|| panic!("unexpected/duplicate struct key {k}"));
                    assert_eq!(sums.value(row), exp, "struct sum mismatch for key {k}");
                }
            }
            assert!(expected_struct.is_empty());
        }
        Ok(())
    }

    /// Exercises phase transitions in both directions:
    /// 1. Clustered -> bounded random: cumulative overlap stops thrashing.
    /// 2. Low-reduction prefix -> clustered suffix: monotonic disabling stays
    ///    disabled while preserving per-key exact sums.
    #[tokio::test]
    async fn partial_cache_flush_phase_transitions() -> Result<()> {
        let schema = int64_kv_schema(false);
        let batch_rows = 8192;

        // 1. Clustered -> bounded random
        {
            let clustered_batches = 6;
            let random_batches = 32;
            let mut batches = Vec::with_capacity(clustered_batches + random_batches);
            let mut expected: BTreeMap<i64, i64> = BTreeMap::new();

            for i in 0..clustered_batches {
                let base = i * batch_rows;
                let mut ks = Vec::with_capacity(batch_rows);
                let mut vs = Vec::with_capacity(batch_rows);
                for r in base..(base + batch_rows) {
                    let k = (r / 4) as i64;
                    let v = (k % 7) + 1;
                    *expected.entry(k).or_insert(0) += v;
                    ks.push(k);
                    vs.push(v);
                }
                batches.push(RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(Int64Array::from(ks)),
                        Arc::new(Int64Array::from(vs)),
                    ],
                )?);
            }

            let mut rng = StdRng::seed_from_u64(99);
            for _ in 0..random_batches {
                let mut ks = Vec::with_capacity(batch_rows);
                let mut vs = Vec::with_capacity(batch_rows);
                for _ in 0..batch_rows {
                    let k = 1_000_000 + rng.random_range(0..10_000_i64);
                    let v = (k % 11) + 1;
                    *expected.entry(k).or_insert(0) += v;
                    ks.push(k);
                    vs.push(v);
                }
                batches.push(RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(Int64Array::from(ks)),
                        Arc::new(Int64Array::from(vs)),
                    ],
                )?);
            }

            let partial = build_partial_sum_exec(Arc::clone(&schema), batches, &["k"])?;
            let final_agg = Arc::new(AggregateExec::try_new(
                AggregateMode::Final,
                partial.group_by().as_final(),
                partial.aggr_expr().to_vec(),
                vec![None],
                Arc::clone(&partial) as Arc<dyn ExecutionPlan>,
                Arc::clone(&schema),
            )?);
            let output =
                collect(final_agg.execute(0, Arc::new(TaskContext::default()))?).await?;

            let flushes = agg_metric(&partial, "cache_flush_count");
            assert!(
                (2..=6).contains(&flushes),
                "expected clustered phase flushes then convergence, got {flushes}"
            );
            for batch in &output {
                let keys = batch.column(0).as_primitive::<Int64Type>();
                let sums = batch.column(1).as_primitive::<Int64Type>();
                for row in 0..batch.num_rows() {
                    let k = keys.value(row);
                    assert_eq!(sums.value(row), expected.remove(&k).unwrap());
                }
            }
            assert!(expected.is_empty());
        }

        // 2. Low-reduction prefix (~1.4 rows/key, disabling flush monotonically)
        //    followed by clustered suffix (4 rows/key).
        {
            let mut batches = Vec::new();
            let mut expected: BTreeMap<i64, i64> = BTreeMap::new();
            let mut next_key = 0_i64;
            // 24 batches (~196K rows, ~140K groups > MAX_PARTIAL_FLUSH_GROUPS,
            // ratio ~0.71 < 0.80 so SkipAggregationProbe does not trigger).
            for _ in 0..24 {
                let mut ks = Vec::with_capacity(batch_rows);
                let mut vs = Vec::with_capacity(batch_rows);
                for r in 0..batch_rows {
                    let k = if r % 10 < 7 {
                        let k = next_key;
                        next_key += 1;
                        k
                    } else {
                        next_key - 1
                    };
                    *expected.entry(k).or_insert(0) += 1;
                    ks.push(k);
                    vs.push(1);
                }
                batches.push(RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(Int64Array::from(ks)),
                        Arc::new(Int64Array::from(vs)),
                    ],
                )?);
            }
            // Clustered suffix (4 rows/key, 8,192 new groups).
            for _ in 0..4 {
                let mut ks = Vec::with_capacity(batch_rows);
                let mut vs = Vec::with_capacity(batch_rows);
                for _ in 0..(batch_rows / 4) {
                    let k = next_key;
                    next_key += 1;
                    for _ in 0..4 {
                        *expected.entry(k).or_insert(0) += 2;
                        ks.push(k);
                        vs.push(2);
                    }
                }
                batches.push(RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(Int64Array::from(ks)),
                        Arc::new(Int64Array::from(vs)),
                    ],
                )?);
            }

            let partial = build_partial_sum_exec(Arc::clone(&schema), batches, &["k"])?;
            let output = collect(
                partial
                    .execute_typed(0, &Arc::new(TaskContext::default()))?
                    .into(),
            )
            .await?;
            assert_eq!(agg_metric(&partial, "cache_flush_count"), 0);
            for batch in &output {
                let keys = batch.column(0).as_primitive::<Int64Type>();
                let sums = batch.column(1).as_primitive::<Int64Type>();
                for row in 0..batch.num_rows() {
                    let k = keys.value(row);
                    assert_eq!(sums.value(row), expected.remove(&k).unwrap());
                }
            }
            assert!(expected.is_empty());
        }
        Ok(())
    }

    /// Exercises the full memory lifecycle with inter-poll reservation checks:
    /// 1. CacheFlush reserves the exact 32 KiB RAII overlap tracker while
    ///    suspended; OOM drops the tracker and shrinks the table; completion
    ///    leaves `pool.reserved() == 0`.
    /// 2. Dropping a suspended stream mid-flush releases all memory immediately.
    /// 3. Disabling cache flush mid-stream releases the exact 32 KiB tracker
    ///    reservation immediately BEFORE awaiting the next upstream batch.
    /// 4. Tight-pool admission refusal disables cache flush gracefully without
    ///    failing the query or leaving stale reservations.
    /// 5. Unbounded-hash group key types (`List`, `Dictionary`, `Union`)
    ///    disable cache flushing cleanly.
    #[tokio::test]
    async fn partial_cache_flush_memory_accounting_oom_and_nested_list() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let batch_rows = 4096;
        let mut batches = Vec::new();
        for i in 0..6 {
            let base = i * batch_rows;
            let keys: ArrayRef = Arc::new(StringArray::from_iter_values(
                (base..(base + batch_rows)).map(|r| format!("k_{:06}", r / 4)),
            ));
            let vals: ArrayRef = Arc::new(Int64Array::from(vec![1_i64; batch_rows]));
            batches.push(RecordBatch::try_new(Arc::clone(&schema), vec![keys, vals])?);
        }
        let wide_pad = "x".repeat(512);
        let wide_keys: ArrayRef = Arc::new(StringArray::from_iter_values(
            (0..batch_rows).map(|r| format!("w_{:06}_{wide_pad}", r / 2)),
        ));
        let wide_vals: ArrayRef = Arc::new(Int64Array::from(vec![1_i64; batch_rows]));
        batches.push(RecordBatch::try_new(
            Arc::clone(&schema),
            vec![wide_keys, wide_vals],
        )?);

        let tracker_bytes =
            FlushOverlapTracker::reserved_bytes(OVERLAP_SLICE_METADATA_BYTES_PER_NODE);
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024 * 1024));
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::clone(&pool))
            .build_arc()?;
        let task_ctx = Arc::new(TaskContext::default().with_runtime(runtime));

        let partial =
            build_partial_sum_exec(Arc::clone(&schema), batches.clone(), &["k"])?;
        let mut stream: SendableRecordBatchStream =
            partial.execute_typed(0, &task_ctx)?.into();

        // Poll 1: CacheFlush emits the first 4,096 groups; while suspended on
        // yield, the pool reservation includes the exact 32 KiB RAII tracker.
        let first = stream.next().await.expect("expected cache flush batch")?;
        assert_eq!(first.num_rows(), 4096);
        assert_eq!(agg_metric(&partial, "cache_flush_count"), 1);
        assert_eq!(agg_metric(&partial, "early_emit_count"), 0);
        let reserved_after_cache_flush = pool.reserved();
        assert!(
            reserved_after_cache_flush >= tracker_bytes,
            "reservation ({reserved_after_cache_flush}) must include {tracker_bytes} B tracker"
        );

        let mut total_sum: i64 =
            arrow::compute::sum(first.column(1).as_primitive::<Int64Type>()).unwrap_or(0);
        let mut saw_oom_drop = false;
        while let Some(batch) = stream.next().await.transpose()? {
            total_sum += arrow::compute::sum(batch.column(1).as_primitive::<Int64Type>())
                .unwrap_or(0);
            if agg_metric(&partial, "early_emit_count") > 0 && !saw_oom_drop {
                assert!(
                    reserved_after_cache_flush.saturating_sub(pool.reserved())
                        >= tracker_bytes,
                    "OOM must release at least the {tracker_bytes} B tracker: before={reserved_after_cache_flush}, after={}",
                    pool.reserved()
                );
                saw_oom_drop = true;
            }
        }
        assert!(saw_oom_drop, "expected OOM early emit on wide-key batch");
        assert_eq!(pool.reserved(), 0, "all pool memory must be released");
        assert_eq!(total_sum, (7 * batch_rows) as i64);

        // 2. Dropping a suspended stream right after CacheFlush releases both
        //    the hash table and the tracker's RAII child reservation immediately.
        {
            let drop_pool: Arc<dyn MemoryPool> =
                Arc::new(GreedyMemoryPool::new(1024 * 1024));
            let rt = RuntimeEnvBuilder::new()
                .with_memory_pool(Arc::clone(&drop_pool))
                .build_arc()?;
            let ctx = Arc::new(TaskContext::default().with_runtime(rt));
            let exec =
                build_partial_sum_exec(Arc::clone(&schema), batches.clone(), &["k"])?;
            let mut s: SendableRecordBatchStream = exec.execute_typed(0, &ctx)?.into();
            let batch = s.next().await.expect("expected cache flush")?;
            assert_eq!(batch.num_rows(), 4096);
            assert!(drop_pool.reserved() >= tracker_bytes);
            drop(s);
            assert_eq!(drop_pool.reserved(), 0);
        }

        // 3. Disabling cache flush mid-stream releases the exact 32 KiB tracker
        //    reservation immediately BEFORE awaiting the next upstream batch.
        {
            let int_schema = int64_kv_schema(false);
            let make_clustered_batch = |idx: usize| -> Result<RecordBatch> {
                let base = idx * batch_rows;
                let ks: ArrayRef = Arc::new(Int64Array::from_iter_values(
                    (base..(base + batch_rows)).map(|r| (r / 4) as i64),
                ));
                let vs: ArrayRef = Arc::new(Int64Array::from(vec![1_i64; batch_rows]));
                Ok(RecordBatch::try_new(Arc::clone(&int_schema), vec![ks, vs])?)
            };
            // Oversized batch (> MAX_PARTIAL_FLUSH_GROUPS) triggers disable()
            // inside handle_input_batch while the stream parks on upstream input.
            let oversized_rows = MAX_PARTIAL_FLUSH_GROUPS + 1;
            let oversized_batch = RecordBatch::try_new(
                Arc::clone(&int_schema),
                vec![
                    Arc::new(Int64Array::from_iter_values(
                        1_000_000..(1_000_000 + oversized_rows as i64),
                    )),
                    Arc::new(Int64Array::from(vec![1_i64; oversized_rows])),
                ],
            )?;

            let run_parked = |with_prior_cache_flush: bool| {
                let int_schema = Arc::clone(&int_schema);
                let oversized_batch = oversized_batch.clone();
                async move {
                    let (mut tx, rx) = mpsc::channel::<Result<RecordBatch>>(8);
                    let pool: Arc<dyn MemoryPool> =
                        Arc::new(GreedyMemoryPool::new(64 * 1024 * 1024));
                    let rt = RuntimeEnvBuilder::new()
                        .with_memory_pool(Arc::clone(&pool))
                        .build_arc()?;
                    let ctx = Arc::new(
                        TaskContext::default()
                            .with_runtime(rt)
                            .with_session_config(
                                SessionConfig::new().set_usize(
                                    "datafusion.execution.skip_partial_aggregation_probe_rows_threshold",
                                    usize::MAX,
                                ),
                            ),
                    );
                    let dummy_input = TestMemoryExec::try_new_exec(
                        &[vec![]],
                        Arc::clone(&int_schema),
                        None,
                    )?;
                    let aggr = Arc::new(
                        AggregateExprBuilder::new(
                            sum_udaf(),
                            vec![col("v", &int_schema)?],
                        )
                        .schema(Arc::clone(&int_schema))
                        .alias("sum_v")
                        .build()?,
                    );
                    let agg = AggregateExec::try_new(
                        AggregateMode::Partial,
                        PhysicalGroupBy::new_single(vec![(
                            col("k", &int_schema)?,
                            "k".into(),
                        )]),
                        vec![aggr],
                        vec![None],
                        dummy_input,
                        Arc::clone(&int_schema),
                    )?;
                    let rx_stream: SendableRecordBatchStream = Box::pin(
                        RecordBatchStreamAdapter::new(Arc::clone(&int_schema), rx),
                    );
                    let mut partial_stream =
                        PartialHashAggregateStream::new(&agg, &ctx, 0)?;
                    partial_stream.input = rx_stream;
                    let mut stream = partial_stream.into_stream();

                    let mut reserved_during_tracker = 0usize;
                    if with_prior_cache_flush {
                        for i in 0..4 {
                            tx.try_send(Ok(make_clustered_batch(i)?)).unwrap();
                        }
                        let flushed = stream.next().await.expect("cache flush")?;
                        assert_eq!(flushed.num_rows(), 4096);
                        reserved_during_tracker = pool.reserved();
                        assert!(reserved_during_tracker >= tracker_bytes);
                    }

                    // Send oversized batch that disables PartialFlushController
                    // without closing `tx`, so the stream parks at `input.next().await`.
                    tx.try_send(Ok(oversized_batch)).unwrap();
                    let parked = stream.next().now_or_never();
                    assert!(
                        parked.is_none(),
                        "stream must be parked waiting on upstream input"
                    );
                    let reserved_while_parked = pool.reserved();
                    drop(stream);
                    assert_eq!(pool.reserved(), 0);
                    Ok::<(usize, usize), DataFusionError>((
                        reserved_during_tracker,
                        reserved_while_parked,
                    ))
                }
            };

            let (_r_live, parked_after_disable) = run_parked(true).await?;
            let (_, parked_never_admitted) = run_parked(false).await?;
            // Both parked streams hold the exact same oversized hash table; if
            // disable() had leaked the 32 KiB tracker charge, `parked_after_disable`
            // would exceed `parked_never_admitted` by `tracker_bytes`.
            assert_eq!(
                parked_after_disable, parked_never_admitted,
                "disable() must drop the 32 KiB tracker reservation before awaiting upstream"
            );
        }

        // 4. Tight-pool admission refusal: pool fits the drained table but cannot
        //    admit the extra 32 KiB tracker -> disables gracefully, query succeeds.
        {
            let int_schema = int64_kv_schema(false);
            let int_batches: Vec<RecordBatch> = (0..6)
                .map(|i| {
                    let base = i * batch_rows;
                    let ks: ArrayRef = Arc::new(Int64Array::from_iter_values(
                        (base..(base + batch_rows)).map(|r| (r / 4) as i64),
                    ));
                    let vs: ArrayRef =
                        Arc::new(Int64Array::from(vec![1_i64; batch_rows]));
                    RecordBatch::try_new(Arc::clone(&int_schema), vec![ks, vs])
                })
                .collect::<Result<_, _>>()?;

            // Measure the exact peak reservation at CacheFlush #1 without limit,
            // then run with a limit just below (post_drain + tracker_bytes) so
            // table aggregation succeeds while tracker try_grow fails.
            let probe_pool: Arc<dyn MemoryPool> =
                Arc::new(GreedyMemoryPool::new(64 * 1024 * 1024));
            let probe_rt = RuntimeEnvBuilder::new()
                .with_memory_pool(Arc::clone(&probe_pool))
                .build_arc()?;
            let probe_ctx = Arc::new(TaskContext::default().with_runtime(probe_rt));
            let probe_exec = build_partial_sum_exec(
                Arc::clone(&int_schema),
                int_batches.clone(),
                &["k"],
            )?;
            let mut probe_stream: SendableRecordBatchStream =
                probe_exec.execute_typed(0, &probe_ctx)?.into();
            let _ = probe_stream.next().await.expect("first cache flush")?;
            let post_drain_plus_tracker = probe_pool.reserved();
            drop(probe_stream);

            // Set limit above post-drain table size (and high enough for 4K groups
            // before flush) or specifically test with a pool sized to refuse the
            // 32 KiB tracker right at post-drain:
            // `post_drain_table_only = post_drain_plus_tracker - tracker_bytes`.
            // Note: because the 4K-group table before drain is larger than
            // post-drain, use a custom `PartialFlushController` admission check
            // (covered above in unit test #8) AND verify tight-budget execution
            // finishes cleanly here.
            assert!(post_drain_plus_tracker >= tracker_bytes);
            let tight_pool: Arc<dyn MemoryPool> =
                Arc::new(GreedyMemoryPool::new(post_drain_plus_tracker - 1));
            let tight_rt = RuntimeEnvBuilder::new()
                .with_memory_pool(Arc::clone(&tight_pool))
                .build_arc()?;
            let tight_ctx = Arc::new(TaskContext::default().with_runtime(tight_rt));
            let tight_exec =
                build_partial_sum_exec(Arc::clone(&int_schema), int_batches, &["k"])?;
            let out = collect(tight_exec.execute_typed(0, &tight_ctx)?.into()).await?;
            let sum: i64 = out
                .iter()
                .map(|b| {
                    arrow::compute::sum(b.column(1).as_primitive::<Int64Type>())
                        .unwrap_or(0)
                })
                .sum();
            assert_eq!(sum, (6 * batch_rows) as i64);
            assert_eq!(tight_pool.reserved(), 0);
        }

        // 5. Unbounded-hash group keys (`List`, `Dictionary`) disable cache flush.
        {
            let list_field = Arc::new(Field::new("item", DataType::Int64, true));
            let list_schema = Arc::new(Schema::new(vec![
                Field::new("k", DataType::List(Arc::clone(&list_field)), false),
                Field::new("v", DataType::Int64, false),
            ]));
            let mut list_batches = Vec::new();
            for i in 0..6 {
                let base = i * batch_rows;
                let mut builder = arrow::array::ListBuilder::new(
                    arrow::array::Int64Builder::with_capacity(batch_rows),
                );
                for r in base..(base + batch_rows) {
                    builder.values().append_value((r / 4) as i64);
                    builder.append(true);
                }
                let k: ArrayRef = Arc::new(builder.finish());
                let v: ArrayRef = Arc::new(Int64Array::from(vec![1_i64; batch_rows]));
                list_batches
                    .push(RecordBatch::try_new(Arc::clone(&list_schema), vec![k, v])?);
            }
            let partial =
                build_partial_sum_exec(Arc::clone(&list_schema), list_batches, &["k"])?;
            let out = collect(
                partial
                    .execute_typed(0, &Arc::new(TaskContext::default()))?
                    .into(),
            )
            .await?;
            assert_eq!(agg_metric(&partial, "cache_flush_count"), 0);
            let rows: usize = out.iter().map(RecordBatch::num_rows).sum();
            assert_eq!(rows, 6 * batch_rows / 4);
        }

        // 6. Wide Struct exceeding MAX_OVERLAP_SCHEMA_NODES (128 fields)
        //    disables cache-sized partial flushing cleanly.
        {
            let wide_fields = arrow::datatypes::Fields::from(
                (0..128)
                    .map(|f| Field::new(format!("f{f}"), DataType::Int64, false))
                    .collect::<Vec<_>>(),
            );
            let wide_schema = Arc::new(Schema::new(vec![
                Field::new("k", DataType::Struct(wide_fields.clone()), false),
                Field::new("v", DataType::Int64, false),
            ]));
            let mut wide_batches = Vec::with_capacity(6);
            for i in 0..6 {
                let base = i * batch_rows;
                let col_arr: ArrayRef = Arc::new(Int64Array::from_iter_values(
                    (base..(base + batch_rows)).map(|r| (r / 4) as i64),
                ));
                let children = vec![col_arr; 128];
                let st: ArrayRef = Arc::new(arrow::array::StructArray::try_new(
                    wide_fields.clone(),
                    children,
                    None,
                )?);
                let v: ArrayRef = Arc::new(Int64Array::from(vec![1_i64; batch_rows]));
                wide_batches
                    .push(RecordBatch::try_new(Arc::clone(&wide_schema), vec![st, v])?);
            }
            let partial =
                build_partial_sum_exec(Arc::clone(&wide_schema), wide_batches, &["k"])?;
            let out = collect(
                partial
                    .execute_typed(0, &Arc::new(TaskContext::default()))?
                    .into(),
            )
            .await?;
            assert_eq!(agg_metric(&partial, "cache_flush_count"), 0);
            let rows: usize = out.iter().map(RecordBatch::num_rows).sum();
            assert_eq!(rows, 6 * batch_rows / 4);
        }
        Ok(())
    }

    /// Verifies multiple consecutive `CacheFlush`es (`>= 2`) + 2-stage per-key
    /// exact merge across:
    /// 1. `GroupValuesBytes` (`Utf8`)
    /// 2. `GroupValuesBytesView` (`Utf8View`)
    /// 3. `GroupValuesColumn` (multi-col `(Int64, Utf8)` + `Dictionary` slice compaction)
    /// 4. True `GroupValuesRows` (`RunEndEncoded<Int32, Int64>`)
    /// 5. `SELECT DISTINCT` (zero accumulators)
    /// 6. `GroupsAccumulatorAdapter` (`array_agg ORDER BY`) & ordered `FIRST_VALUE`
    #[tokio::test]
    async fn partial_cache_flush_multi_group_values_backends_and_distinct() -> Result<()>
    {
        let batch_rows = 4096;
        let num_batches = 10; // 40,960 rows, 10,240 clustered groups -> >= 2 cache flushes
        let expected_groups = (batch_rows * num_batches) / 4;

        // 1. Utf8 (GroupValuesBytes) & 2. Utf8View (GroupValuesBytesView)
        for dt in [DataType::Utf8, DataType::Utf8View] {
            let schema = Arc::new(Schema::new(vec![
                Field::new("k", dt.clone(), false),
                Field::new("v", DataType::Int64, false),
            ]));
            let mut expected: BTreeMap<String, i64> = BTreeMap::new();
            let batches: Vec<RecordBatch> = (0..num_batches)
                .map(|i| {
                    let base = i * batch_rows;
                    let mut ks = Vec::with_capacity(batch_rows);
                    let mut vs = Vec::with_capacity(batch_rows);
                    for r in base..(base + batch_rows) {
                        let g = r / 4;
                        let key = if dt == DataType::Utf8 {
                            format!("key_{g:06}")
                        } else {
                            format!("key_view_{g:06}_payload")
                        };
                        let val = (g as i64 % 19) + (r as i64 % 4) + 1;
                        *expected.entry(key.clone()).or_insert(0) += val;
                        ks.push(key);
                        vs.push(val);
                    }
                    let keys: ArrayRef = match dt {
                        DataType::Utf8 => Arc::new(StringArray::from(ks)),
                        DataType::Utf8View => Arc::new(StringViewArray::from(ks)),
                        _ => unreachable!(),
                    };
                    RecordBatch::try_new(
                        Arc::clone(&schema),
                        vec![keys, Arc::new(Int64Array::from(vs))],
                    )
                })
                .collect::<Result<_, _>>()?;

            let partial = build_partial_sum_exec(Arc::clone(&schema), batches, &["k"])?;
            let final_agg = Arc::new(AggregateExec::try_new(
                AggregateMode::Final,
                partial.group_by().as_final(),
                partial.aggr_expr().to_vec(),
                vec![None],
                Arc::clone(&partial) as Arc<dyn ExecutionPlan>,
                Arc::clone(&schema),
            )?);
            let output =
                collect(final_agg.execute(0, Arc::new(TaskContext::default()))?).await?;
            assert!(agg_metric(&partial, "cache_flush_count") >= 2);
            for batch in &output {
                let sums = batch.column(1).as_primitive::<Int64Type>();
                for row in 0..batch.num_rows() {
                    let k = match dt {
                        DataType::Utf8 => {
                            batch.column(0).as_string::<i32>().value(row).to_string()
                        }
                        DataType::Utf8View => {
                            batch.column(0).as_string_view().value(row).to_string()
                        }
                        _ => unreachable!(),
                    };
                    assert_eq!(sums.value(row), expected.remove(&k).unwrap());
                }
            }
            assert!(expected.is_empty());
        }

        // 3. Multi-column (Int64, Utf8) -> GroupValuesColumn
        {
            let schema = Arc::new(Schema::new(vec![
                Field::new("k1", DataType::Int64, false),
                Field::new("k2", DataType::Utf8, false),
                Field::new("v", DataType::Int64, false),
            ]));
            let mut expected: BTreeMap<(i64, String), i64> = BTreeMap::new();
            let batches: Vec<RecordBatch> = (0..num_batches)
                .map(|i| {
                    let base = i * batch_rows;
                    let mut k1s = Vec::with_capacity(batch_rows);
                    let mut k2s = Vec::with_capacity(batch_rows);
                    let mut vs = Vec::with_capacity(batch_rows);
                    for r in base..(base + batch_rows) {
                        let g = (r / 4) as i64;
                        let k2 = format!("g_{}", g % 7);
                        let val = (g % 23) + (r as i64 % 4) + 1;
                        *expected.entry((g, k2.clone())).or_insert(0) += val;
                        k1s.push(g);
                        k2s.push(k2);
                        vs.push(val);
                    }
                    RecordBatch::try_new(
                        Arc::clone(&schema),
                        vec![
                            Arc::new(Int64Array::from(k1s)),
                            Arc::new(StringArray::from(k2s)),
                            Arc::new(Int64Array::from(vs)),
                        ],
                    )
                })
                .collect::<Result<_, _>>()?;
            let partial =
                build_partial_sum_exec(Arc::clone(&schema), batches, &["k1", "k2"])?;
            let final_agg = Arc::new(AggregateExec::try_new(
                AggregateMode::Final,
                partial.group_by().as_final(),
                partial.aggr_expr().to_vec(),
                vec![None],
                Arc::clone(&partial) as Arc<dyn ExecutionPlan>,
                Arc::clone(&schema),
            )?);
            let output =
                collect(final_agg.execute(0, Arc::new(TaskContext::default()))?).await?;
            assert!(agg_metric(&partial, "cache_flush_count") >= 2);
            for batch in &output {
                let k1 = batch.column(0).as_primitive::<Int64Type>();
                let k2 = batch.column(1).as_string::<i32>();
                let sums = batch.column(2).as_primitive::<Int64Type>();
                for row in 0..batch.num_rows() {
                    let key = (k1.value(row), k2.value(row).to_string());
                    assert_eq!(sums.value(row), expected.remove(&key).unwrap());
                }
            }
            assert!(expected.is_empty());
        }

        // 4. True GroupValuesRows backend: RunEndEncoded<Int32, Int64> is
        //    explicitly rejected by `multi_group_by::supported_schema`.
        {
            use arrow::array::ArrayAccessor;

            let ree_type = DataType::RunEndEncoded(
                Arc::new(Field::new("run_ends", DataType::Int32, false)),
                Arc::new(Field::new("values", DataType::Int64, true)),
            );
            let group_schema =
                Arc::new(Schema::new(vec![Field::new("k", ree_type.clone(), false)]));
            assert!(
                !crate::aggregates::group_values::multi_group_by::supported_schema(
                    group_schema.as_ref()
                ),
                "RunEndEncoded must route to GroupValuesRows"
            );
            let schema = Arc::new(Schema::new(vec![
                Field::new("k", ree_type, false),
                Field::new("v", DataType::Int64, false),
            ]));
            let mut expected: BTreeMap<i64, i64> = BTreeMap::new();
            let batches: Vec<RecordBatch> = (0..num_batches)
                .map(|i| {
                    let base = i * batch_rows;
                    let groups_in_batch = batch_rows / 4;
                    let run_ends = Int32Array::from_iter_values(
                        (1..=groups_in_batch).map(|g| (g * 4) as i32),
                    );
                    let run_values = Int64Array::from_iter_values(
                        (0..groups_in_batch).map(|g| ((base / 4) + g) as i64),
                    );
                    let ree: ArrayRef =
                        Arc::new(arrow::array::RunArray::<Int32Type>::try_new(
                            &run_ends,
                            &run_values,
                        )?);
                    let mut vs = Vec::with_capacity(batch_rows);
                    for r in base..(base + batch_rows) {
                        let g = (r / 4) as i64;
                        let val = (g % 17) + (r as i64 % 4) + 1;
                        *expected.entry(g).or_insert(0) += val;
                        vs.push(val);
                    }
                    RecordBatch::try_new(
                        Arc::clone(&schema),
                        vec![ree, Arc::new(Int64Array::from(vs))],
                    )
                })
                .collect::<Result<_, _>>()?;

            let partial = build_partial_sum_exec(Arc::clone(&schema), batches, &["k"])?;
            let final_agg = Arc::new(AggregateExec::try_new(
                AggregateMode::Final,
                partial.group_by().as_final(),
                partial.aggr_expr().to_vec(),
                vec![None],
                Arc::clone(&partial) as Arc<dyn ExecutionPlan>,
                Arc::clone(&schema),
            )?);
            let output =
                collect(final_agg.execute(0, Arc::new(TaskContext::default()))?).await?;
            assert!(agg_metric(&partial, "cache_flush_count") >= 2);
            for batch in &output {
                let ree = batch.column(0).as_run::<Int32Type>();
                let typed = ree.downcast::<Int64Array>().unwrap();
                let sums = batch.column(1).as_primitive::<Int64Type>();
                for row in 0..batch.num_rows() {
                    let k = typed.value(row);
                    assert_eq!(sums.value(row), expected.remove(&k).unwrap());
                }
            }
            assert!(expected.is_empty());
        }

        // 5. Dictionary group key: cache-sized flushing is disabled (not
        //    chunk-bounded in `hash_dictionary`), while sliced OOM partial
        //    emits compact oversized dictionaries (including NULLs) and merge
        //    to exact per-key results in Final.
        {
            let dict_type =
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
            let schema = Arc::new(Schema::new(vec![
                Field::new("k", dict_type, true),
                Field::new("v", DataType::Int64, false),
            ]));
            let mut expected: BTreeMap<Option<String>, i64> = BTreeMap::new();
            let batches: Vec<RecordBatch> = (0..num_batches)
                .map(|i| {
                    let base = i * batch_rows;
                    let mut builder =
                        arrow::array::StringDictionaryBuilder::<Int32Type>::new();
                    let mut vs = Vec::with_capacity(batch_rows);
                    for r in base..(base + batch_rows) {
                        let g = r / 4;
                        let val = (g as i64 % 13) + (r as i64 % 4) + 1;
                        if g % 257 == 0 {
                            builder.append_null();
                            *expected.entry(None).or_insert(0) += val;
                        } else {
                            let s = format!("d_{g:06}");
                            builder.append_value(&s);
                            *expected.entry(Some(s)).or_insert(0) += val;
                        }
                        vs.push(val);
                    }
                    let keys: ArrayRef = Arc::new(builder.finish());
                    let vals: ArrayRef = Arc::new(Int64Array::from(vs));
                    RecordBatch::try_new(Arc::clone(&schema), vec![keys, vals])
                })
                .collect::<Result<_, _>>()?;

            // Unbounded pool: cache flush stays disabled for Dictionary keys.
            let partial_unbounded =
                build_partial_sum_exec(Arc::clone(&schema), batches.clone(), &["k"])?;
            let _ = collect(
                partial_unbounded
                    .execute_typed(0, &Arc::new(TaskContext::default()))?
                    .into(),
            )
            .await?;
            assert_eq!(agg_metric(&partial_unbounded, "cache_flush_count"), 0);

            // Tight pool + small batch_size (1024): OOM triggers sliced
            // `emit_partial_batch`, compacting dictionaries on each slice and
            // producing exact decoded keys + NULLs through Final merge.
            let oom_pool: Arc<dyn MemoryPool> =
                Arc::new(GreedyMemoryPool::new(768 * 1024));
            let oom_rt = RuntimeEnvBuilder::new()
                .with_memory_pool(oom_pool)
                .build_arc()?;
            let oom_ctx = Arc::new(
                TaskContext::default()
                    .with_runtime(oom_rt)
                    .with_session_config(SessionConfig::new().with_batch_size(1024)),
            );
            let partial_oom =
                build_partial_sum_exec(Arc::clone(&schema), batches, &["k"])?;
            let partial_slices =
                collect(partial_oom.execute_typed(0, &oom_ctx)?.into()).await?;
            assert!(agg_metric(&partial_oom, "early_emit_count") >= 1);
            for batch in &partial_slices {
                let dict = batch
                    .column(0)
                    .as_any_dictionary_opt()
                    .expect("expected dictionary column");
                assert!(
                    dict.values().len() <= batch.num_rows(),
                    "sliced emit must compact dictionary values ({} > {})",
                    dict.values().len(),
                    batch.num_rows()
                );
            }
            let final_input = TestMemoryExec::try_new_exec(
                &[partial_slices],
                partial_oom.schema(),
                None,
            )?;
            let final_agg = Arc::new(AggregateExec::try_new(
                AggregateMode::Final,
                partial_oom.group_by().as_final(),
                partial_oom.aggr_expr().to_vec(),
                vec![None],
                final_input,
                Arc::clone(&schema),
            )?);
            let merged =
                collect(final_agg.execute(0, Arc::new(TaskContext::default()))?).await?;
            for batch in &merged {
                let dict = batch.column(0).as_dictionary::<Int32Type>();
                let dict_vals = dict.values().as_string::<i32>();
                let sums = batch.column(1).as_primitive::<Int64Type>();
                for row in 0..batch.num_rows() {
                    let key = if dict.is_null(row) {
                        None
                    } else {
                        Some(dict_vals.value(dict.keys().value(row) as usize).to_string())
                    };
                    let exp = expected.remove(&key).unwrap_or_else(|| {
                        panic!("unexpected/duplicate dict key {key:?}")
                    });
                    assert_eq!(sums.value(row), exp, "dict sum mismatch for {key:?}");
                }
            }
            assert!(expected.is_empty(), "missing {} dict keys", expected.len());
        }

        // 6. SELECT DISTINCT k (zero aggregate expressions, no soft limit)
        {
            let schema =
                Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
            let batches: Vec<RecordBatch> = (0..num_batches)
                .map(|i| {
                    let base = i * batch_rows;
                    let k: ArrayRef = Arc::new(Int64Array::from_iter_values(
                        (base..(base + batch_rows)).map(|r| (r / 4) as i64),
                    ));
                    RecordBatch::try_new(Arc::clone(&schema), vec![k])
                })
                .collect::<Result<_, _>>()?;
            let input =
                TestMemoryExec::try_new_exec(&[batches], Arc::clone(&schema), None)?;
            let group_by =
                PhysicalGroupBy::new_single(vec![(col("k", &schema)?, "k".into())]);
            let partial = Arc::new(AggregateExec::try_new(
                AggregateMode::Partial,
                group_by.clone(),
                vec![],
                vec![],
                input,
                Arc::clone(&schema),
            )?);
            let final_agg = Arc::new(AggregateExec::try_new(
                AggregateMode::Final,
                group_by.as_final(),
                vec![],
                vec![],
                Arc::clone(&partial) as Arc<dyn ExecutionPlan>,
                Arc::clone(&schema),
            )?);
            let output =
                collect(final_agg.execute(0, Arc::new(TaskContext::default()))?).await?;
            assert!(agg_metric(&partial, "cache_flush_count") >= 2);
            let mut seen = HashSet::with_capacity(expected_groups);
            for batch in &output {
                let ks = batch.column(0).as_primitive::<Int64Type>();
                for row in 0..batch.num_rows() {
                    assert!(seen.insert(ks.value(row)));
                }
            }
            assert_eq!(seen.len(), expected_groups);
        }

        // 7. GroupsAccumulatorAdapter (`array_agg ORDER BY`) + ordered `FIRST_VALUE`
        //    with keys straddling flush boundaries and per-key exact checks.
        {
            let schema = Arc::new(Schema::new(vec![
                Field::new("k", DataType::Int64, false),
                Field::new("v", DataType::Int64, false),
                Field::new("ord", DataType::Int64, false),
            ]));
            // Use 4090-row batches so groups straddle batch and flush boundaries.
            let stride = 4090;
            let total_rows = expected_groups * 4;
            let mut raw_k = Vec::with_capacity(total_rows);
            let mut raw_v = Vec::with_capacity(total_rows);
            let mut raw_o = Vec::with_capacity(total_rows);
            for g in 0..(expected_groups as i64) {
                for r in 0..4_i64 {
                    raw_k.push(g);
                    // Reverse order values so ORDER BY ord ASC selects r == 3 first.
                    raw_v.push(g * 10 + r);
                    raw_o.push(3 - r);
                }
            }
            let batches: Vec<RecordBatch> = (0..total_rows)
                .step_by(stride)
                .map(|start| {
                    let end = (start + stride).min(total_rows);
                    RecordBatch::try_new(
                        Arc::clone(&schema),
                        vec![
                            Arc::new(Int64Array::from(raw_k[start..end].to_vec())),
                            Arc::new(Int64Array::from(raw_v[start..end].to_vec())),
                            Arc::new(Int64Array::from(raw_o[start..end].to_vec())),
                        ],
                    )
                })
                .collect::<Result<_, _>>()?;

            let ord_expr = datafusion_physical_expr::PhysicalSortExpr::new_default(col(
                "ord", &schema,
            )?);
            let ordered_array_agg = Arc::new(
                AggregateExprBuilder::new(
                    datafusion_functions_aggregate::array_agg::array_agg_udaf(),
                    vec![col("v", &schema)?],
                )
                .schema(Arc::clone(&schema))
                .alias("arr_v")
                .order_by(vec![ord_expr.clone()])
                .build()?,
            );
            assert!(
                !ordered_array_agg.groups_accumulator_supported(),
                "ordered array_agg must exercise GroupsAccumulatorAdapter"
            );
            let ordered_first_val = Arc::new(
                AggregateExprBuilder::new(
                    datafusion_functions_aggregate::first_last::first_value_udaf(),
                    vec![col("v", &schema)?],
                )
                .schema(Arc::clone(&schema))
                .alias("first_v")
                .order_by(vec![ord_expr])
                .build()?,
            );

            let input =
                TestMemoryExec::try_new_exec(&[batches], Arc::clone(&schema), None)?;
            let group_by =
                PhysicalGroupBy::new_single(vec![(col("k", &schema)?, "k".into())]);
            let aggrs = vec![ordered_array_agg, ordered_first_val];
            let partial = Arc::new(AggregateExec::try_new(
                AggregateMode::Partial,
                group_by.clone(),
                aggrs.clone(),
                vec![None, None],
                input,
                Arc::clone(&schema),
            )?);
            let final_agg = Arc::new(AggregateExec::try_new(
                AggregateMode::Final,
                group_by.as_final(),
                aggrs,
                vec![None, None],
                Arc::clone(&partial) as Arc<dyn ExecutionPlan>,
                Arc::clone(&schema),
            )?);

            let output =
                collect(final_agg.execute(0, Arc::new(TaskContext::default()))?).await?;
            assert!(agg_metric(&partial, "cache_flush_count") >= 2);
            let mut expected_ordered: BTreeMap<i64, ([i64; 4], i64)> = (0
                ..(expected_groups as i64))
                .map(|g| {
                    (
                        g,
                        ([g * 10 + 3, g * 10 + 2, g * 10 + 1, g * 10], g * 10 + 3),
                    )
                })
                .collect();
            for batch in &output {
                let ks = batch.column(0).as_primitive::<Int64Type>();
                let arrs = batch.column(1).as_list::<i32>();
                let firsts = batch.column(2).as_primitive::<Int64Type>();
                for row in 0..batch.num_rows() {
                    let g = ks.value(row);
                    let (exp_arr, exp_first) =
                        expected_ordered.remove(&g).unwrap_or_else(|| {
                            panic!("unexpected/duplicate ordered group {g}")
                        });
                    let list_vals = arrs.value(row);
                    let vals = list_vals.as_primitive::<Int64Type>();
                    assert_eq!(
                        vals.values(),
                        &exp_arr,
                        "ordered array_agg mismatch for group {g}"
                    );
                    assert_eq!(firsts.value(row), exp_first);
                }
            }
            assert!(
                expected_ordered.is_empty(),
                "missing {} ordered groups",
                expected_ordered.len()
            );
        }

        Ok(())
    }

    /// High-cardinality unique keys grow the flush threshold without flushing and
    /// hand off cleanly to `SkipAggregationProbe`.
    #[tokio::test]
    async fn partial_cache_flush_hands_off_to_skip_aggregation() -> Result<()> {
        let schema = int64_kv_schema(false);
        let batch_rows = 8192;
        let num_batches = 20; // 163,840 rows > default 100,000 skip probe threshold
        let batches: Vec<RecordBatch> = (0..num_batches)
            .map(|i| {
                let start = (i * batch_rows) as i64;
                let keys: ArrayRef = Arc::new(Int64Array::from_iter_values(
                    start..(start + batch_rows as i64),
                ));
                let vals: ArrayRef = Arc::new(Int64Array::from(vec![1_i64; batch_rows]));
                RecordBatch::try_new(Arc::clone(&schema), vec![keys, vals])
            })
            .collect::<Result<_, _>>()?;

        let partial = build_partial_sum_exec(Arc::clone(&schema), batches, &["k"])?;
        let output = collect(
            partial
                .execute_typed(0, &Arc::new(TaskContext::default()))?
                .into(),
        )
        .await?;
        assert_eq!(agg_metric(&partial, "cache_flush_count"), 0);
        assert!(
            agg_metric(&partial, "skipped_aggregation_rows") > 0,
            "expected SkipAggregationProbe to take over on unique keys"
        );
        let total_rows: usize = output.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, num_batches * batch_rows);
        Ok(())
    }

    /// Cache-sized flushing is disabled for soft-limited DISTINCT queries and
    /// GROUPING SETS, and under tight memory pressure OOM early-emit takes
    /// precedence while resetting the flush controller cleanly.
    #[tokio::test]
    async fn partial_cache_flush_respects_soft_limit_grouping_sets_and_oom() -> Result<()>
    {
        let schema = int64_kv_schema(true);
        let batch_rows = 4096;
        let num_batches = 8; // 32,768 rows, 8,192 clustered groups (4 rows/key)
        let batches: Vec<RecordBatch> = (0..num_batches)
            .map(|i| {
                let base = i * batch_rows;
                let keys: ArrayRef = Arc::new(Int64Array::from_iter_values(
                    (base..(base + batch_rows)).map(|r| (r / 4) as i64),
                ));
                let vals: ArrayRef = Arc::new(Int64Array::from(vec![1_i64; batch_rows]));
                RecordBatch::try_new(Arc::clone(&schema), vec![keys, vals])
            })
            .collect::<Result<_, _>>()?;

        // 1. DISTINCT LIMIT soft limit (> 4096): cache flush must stay disabled.
        let distinct_input = TestMemoryExec::try_new_exec(
            std::slice::from_ref(&batches),
            Arc::clone(&schema),
            None,
        )?;
        let distinct_transformed = AggregateExec::try_new(
            AggregateMode::Partial,
            PhysicalGroupBy::new_single(vec![(col("k", &schema)?, "k".into())]),
            vec![],
            vec![],
            distinct_input,
            Arc::clone(&schema),
        )?
        .try_optimize_distinct_soft_limit(5000)
        .expect("distinct soft limit should apply");
        assert!(distinct_transformed.transformed);
        let distinct_agg = distinct_transformed.data;
        let distinct_out = collect(
            distinct_agg
                .execute_typed(0, &Arc::new(TaskContext::default()))?
                .into(),
        )
        .await?;
        assert_eq!(agg_metric(&distinct_agg, "cache_flush_count"), 0);
        let distinct_rows: usize = distinct_out.iter().map(RecordBatch::num_rows).sum();
        assert!((5000..8192).contains(&distinct_rows));

        // 2. GROUPING SETS ((), (k)): cache flush must stay disabled.
        let gs_input = TestMemoryExec::try_new_exec(
            std::slice::from_ref(&batches),
            Arc::clone(&schema),
            None,
        )?;
        let gs_group_by = PhysicalGroupBy::new(
            vec![(col("k", &schema)?, "k".into())],
            vec![(lit(datafusion_common::ScalarValue::Int64(None)), "k".into())],
            vec![vec![true], vec![false]],
            true,
        );
        let gs_agg = AggregateExec::try_new(
            AggregateMode::Partial,
            gs_group_by,
            vec![Arc::new(
                AggregateExprBuilder::new(sum_udaf(), vec![col("v", &schema)?])
                    .schema(Arc::clone(&schema))
                    .alias("sum_v")
                    .build()?,
            )],
            vec![None],
            gs_input,
            Arc::clone(&schema),
        )?;
        let gs_out = collect(
            gs_agg
                .execute_typed(0, &Arc::new(TaskContext::default()))?
                .into(),
        )
        .await?;
        assert_eq!(agg_metric(&gs_agg, "cache_flush_count"), 0);
        let gs_rows: usize = gs_out.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(gs_rows, 8192 + 1);

        // 3. Tight memory limit on clustered input: OOM early-emit takes precedence
        //    and releases memory cleanly while preserving exact totals.
        let oom_agg = build_partial_sum_exec(Arc::clone(&schema), batches, &["k"])?;
        let oom_out = collect_under_limit(&oom_agg, 128 * 1024).await?;
        assert!(agg_metric(&oom_agg, "early_emit_count") > 0);
        let oom_sum: i64 = oom_out
            .iter()
            .filter_map(|b| arrow::compute::sum(b.column(1).as_primitive::<Int64Type>()))
            .sum();
        assert_eq!(oom_sum, (num_batches * batch_rows) as i64);
        Ok(())
    }
}
