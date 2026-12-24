// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! The scheduling policy of Parquet read-ahead
//! (`datafusion.execution.parquet.read_ahead_bytes`).
//!
//! [`Scheduler`] decides which byte ranges to fetch and when. It does no I/O
//! and holds no data: its caller starts the fetches that it returns, and
//! reports when a fetch lands and when the decoder has released its bytes.
//!
//! ```text
//!   plan ranges ─────►┌───────────┐──► fetches to start
//!   decoder requests ►│ Scheduler │
//!   landed, released ►└───────────┘──► memory reservation
//! ```
//!
//! # Policy
//!
//! The scheduler reads the decoder's plan in decode order and cuts it into
//! *parts*. A part is a run of consecutive plan ranges of one row group. The
//! scheduler starts the next part when the window has room for it:
//!
//! ```text
//!        ┌───────────────────── start_fetches ◄────────────────────┐
//!        ▼                                                         │
//!   next part = the rest of the row group, if it fits in the free  │
//!               window; else the next ranges, up to `target_part`  │
//!        │                                                         │
//!   room for it in the window? ── no ──► stop: wait for a release  │
//!        │ yes                                                     │
//!        ▼                                                         │
//!   merge its ranges into fetches: one for each run of ranges      │
//!   at most `gap_limit` apart, at most `MAX_PART` bytes. Charge. ──┘
//! ```
//!
//! | Case | Rule |
//! |---|---|
//! | The decoder asks for ranges | [`Scheduler::fetch_required`]: read-ahead starts first, so that the next part holds them. The ranges that no fetch holds are fetched now, even if the window is full |
//! | The first request, of a plan larger than the window | The request is a fetch of its own. Read-ahead starts after it |
//! | The row filter has not read a row | Read-ahead waits, unless the plan fits in the window |
//! | The row filter passes less than one row for each batch | Read-ahead skips the pages of the columns that only the output reads |
//!
//! | Row group | Fetches | In the window |
//! |---|---|---|
//! | Fits in the free window | One for each run of adjacent columns | Several row groups |
//! | Larger | One for each column and part | Three parts: the decoder holds one, two are in flight |
//!
//! # The memory bound
//!
//! The charge is the bytes of the fetches in flight plus the bytes of the
//! allocations that the decoder still holds, gaps included. Read-ahead never
//! starts a fetch that takes the charge above the window. The charge exceeds
//! the window in one case only: the decoder asks for pages of its next batch
//! and they do not fit in the free window. This happens when the pages that
//! one batch reads are larger than the window: one page of each column, and
//! the dictionary pages of the row group. [`max_batch_page_bytes`] keeps a batch
//! of large rows small.
//!
//! An allocation is free only when the decoder has released every slice of
//! it. Two rules keep one long-lived slice from holding a large allocation:
//!
//! * Each planned range of a fetch is pushed as its own slice. The gaps
//!   between them are not pushed. The exception is a fetch that stays until
//!   its row group ends: it also pushes the planned ranges in its gaps (see
//!   [`gap_units`]).
//! * The decoder holds a dictionary page until its row group ends. If a row
//!   group is fetched in parts, the caller pushes a copy of a dictionary
//!   page that shares a fetch with data pages (see [`Push::copy`]). Then the
//!   fetch is free when the decoder has released its data pages.
//!
//! The scheduler knows that an allocation is free from its caller, which
//! uses [`Bytes::is_unique`]. Data that a reader shares with a cache is
//! never unique: its charge stays until its row group ends.
//!
//! [`Bytes::is_unique`]: bytes::Bytes::is_unique

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::ops::Range;
use std::sync::Arc;

use datafusion_execution::memory_pool::{
    MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation, UnboundedMemoryPool,
};

/// No part starts while this many fetches are in flight, and the caller
/// keeps this many idle readers. A part can need one fetch for each column,
/// so more fetches than this can be in flight. The window in bytes is the
/// main limit. This limit keeps a wide window over small row groups from
/// taking every connection of the object store client.
pub(crate) const MAX_FETCHES_IN_FLIGHT: usize = 8;

pub(crate) const KIB: u64 = 1024;
pub(crate) const MIB: u64 = 1024 * KIB;

/// The largest gap between two ranges that one fetch reads through. The gap
/// costs bytes, a separate fetch costs a round trip.
///
/// 1 MiB is the gap that `object_store` reads through by default, so the
/// requests are not more numerous than without read-ahead. At about 90 MiB/s
/// for each connection, 1 MiB takes 11 ms, less than any round trip to an
/// object store. A gap is charged to the window, so it is at most 1/16 of it.
pub(crate) fn gap_limit(window: u64) -> u64 {
    (window / 16).clamp(64 * KIB, MIB)
}

/// The largest part of a row group that is fetched in parts.
///
/// One connection moves about 8 MiB in the time of one round trip (60 to
/// 90 ms at 90 MiB/s). A larger part takes longer to transfer than to
/// request, so a second request on another connection delivers it sooner.
const MAX_PART: u64 = 8 * MIB;

/// The smallest part: a smaller fetch is all round trip.
const MIN_PART: u64 = 64 * KIB;

/// The size of a part of a row group that does not fit in the free window,
/// given the bytes of the window that parts can use.
///
/// A third of the usable window. The last pages of a part hold rows of the
/// batch that also reads the first pages of the next part, so the decoder
/// holds a part until the next one has landed. With thirds, two parts are in
/// flight while the decoder holds one. Smaller parts would cost more GETs,
/// one for each column and part, for little more throughput.
pub(crate) fn target_part(usable: u64) -> u64 {
    (usable / 3).clamp(MIN_PART, MAX_PART)
}

/// The byte limit of a batch of the decoder for a scan with a read-ahead
/// window of `window` bytes. See
/// [`ParquetPushDecoderBuilder::with_max_batch_page_bytes`].
///
/// The decoder requests the pages of one batch at a time, and it cannot
/// continue without them. A batch of `batch_size` rows of large values (for
/// example 8192 strings of 256 KiB) is far larger than the window. So the
/// decoder ends a batch when its data pages reach half a part of the window
/// (see [`target_part`]). Then a batch reads the pages of at most two parts.
///
/// The decoder counts the exact pages of each batch. A batch has fewer rows
/// than `batch_size` only where the rows are large.
///
/// | The scan exceeds the limit if | The decoder then requests |
/// |---|---|
/// | The pages of one row are larger | One page of each column |
/// | The file has no offset index | The column chunks of a row group |
///
/// [`ParquetPushDecoderBuilder::with_max_batch_page_bytes`]: parquet::arrow::push_decoder::ParquetPushDecoderBuilder::with_max_batch_page_bytes
pub(crate) fn max_batch_page_bytes(window: u64) -> u64 {
    target_part(window) / 2
}

/// One range of the decoder's scan plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PlanItem {
    pub(crate) range: Range<u64>,
    pub(crate) row_group: usize,
    /// Leaf column index in the file.
    pub(crate) column: usize,
    /// The range is the dictionary page of a column chunk.
    pub(crate) dictionary: bool,
}

/// The ranges that the decoder may still read, in the order it reads them.
pub(crate) type Plan = Box<dyn Iterator<Item = PlanItem> + Send>;

/// How the scan reads each leaf column.
#[derive(Debug, Clone, Default)]
pub(crate) struct Leaves {
    /// The decoder requests the column chunk as one range.
    pub(crate) whole_chunks: Vec<bool>,
    /// The scan has a row filter, and no predicate reads the column. The
    /// decoder reads a page of it only if a row of the page passes the
    /// filter. See [`Scheduler::set_output_read_ahead`].
    pub(crate) filtered_output: Vec<bool>,
}

impl Leaves {
    fn whole_chunk(&self, leaf: usize) -> bool {
        self.whole_chunks.get(leaf).copied().unwrap_or(false)
    }

    fn filtered_output(&self, leaf: usize) -> bool {
        self.filtered_output.get(leaf).copied().unwrap_or(false)
    }
}

/// The smallest range pushed into the decoder: a planned range, or the
/// byte-contiguous planned ranges of a column chunk that the decoder requests
/// as one range. The decoder serves a request only from one pushed buffer
/// that contains all of it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Unit {
    range: Range<u64>,
    row_group: usize,
    /// `None` for a range that the decoder asked for.
    column: Option<usize>,
    /// A dictionary page on its own.
    dictionary: bool,
}

impl Unit {
    fn len(&self) -> u64 {
        self.range.end - self.range.start
    }
}

/// The units of one row group that read-ahead has not taken, in plan order.
struct PlannedRowGroup {
    row_group: usize,
    units: VecDeque<Unit>,
    /// Total length of `units`.
    bytes: u64,
}

/// The units of one row group's planned ranges, in plan order. The ranges of
/// a whole-chunk column merge into units of byte-contiguous ranges, at the
/// place of the first of them. The dictionary page of such a column is
/// inside its unit, as it is inside the decoder's request.
fn units_of(ranges: Vec<PlanItem>, leaves: &Leaves) -> Vec<Unit> {
    let mut units: Vec<Unit> = Vec::with_capacity(ranges.len());
    // The index in `units` of the last unit of each whole-chunk column.
    let mut last: HashMap<usize, usize> = HashMap::new();
    for planned in ranges {
        let column = planned.column;
        if leaves.whole_chunk(column) {
            if let Some(&idx) = last.get(&column)
                && units[idx].range.end == planned.range.start
            {
                units[idx].range.end = planned.range.end;
                units[idx].dictionary = false;
                continue;
            }
            last.insert(column, units.len());
        }
        units.push(Unit {
            range: planned.range,
            row_group: planned.row_group,
            column: Some(column),
            dictionary: planned.dictionary,
        });
    }
    units
}

/// A slice of a [`Fetch`] to push into the decoder.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Push {
    pub(crate) range: Range<u64>,
    /// `Some`: push a copy of the bytes, an allocation of its own that is
    /// charged under this id. See [`Scheduler::release`].
    pub(crate) copy: Option<u64>,
}

/// One fetch: a contiguous byte range of one row group, read with one call.
/// It includes the gaps between the ranges it was made for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Fetch {
    pub(crate) id: u64,
    pub(crate) range: Range<u64>,
    pub(crate) row_group: usize,
    /// The decoder asked for bytes of this fetch, so it is pushed even if
    /// its row group is no longer live.
    pub(crate) required: bool,
    /// The slices to push, sorted and disjoint.
    pub(crate) pushes: Vec<Push>,
    /// The decoder holds a slice of this fetch until its row group ends: an
    /// uncopied dictionary page of a row group that is fetched in parts.
    pinned: bool,
    /// The fetches that started together have the same number.
    part: u64,
}

impl Fetch {
    pub(crate) fn len(&self) -> u64 {
        self.range.end - self.range.start
    }

    /// The bytes of the copies in `pushes`.
    fn copied(&self) -> u64 {
        self.pushes
            .iter()
            .filter(|push| push.copy.is_some())
            .map(|push| push.range.end - push.range.start)
            .sum()
    }

    /// What the fetch takes of the window: its bytes and the copies.
    pub(crate) fn charge(&self) -> u64 {
        self.len() + self.copied()
    }

    fn contains(&self, range: &Range<u64>) -> bool {
        self.pushes
            .iter()
            .any(|push| push.range.start <= range.start && range.end <= push.range.end)
    }

    /// Whether `range` is in a gap of the fetch: inside its range, and
    /// outside its pushes.
    fn has_in_gap(&self, range: &Range<u64>) -> bool {
        self.range.start <= range.start
            && range.end <= self.range.end
            && self.pushes.iter().all(|push| {
                push.range.end <= range.start || range.end <= push.range.start
            })
    }
}

/// Add the units of `rest` that lie in a gap of a pinned fetch of
/// `fetches` to the pushes of that fetch, and return them.
///
/// A fetch reads through the gaps between its units, and a gap can hold
/// planned units that are later in the plan: for example the data pages of a
/// column chunk, between its dictionary page and the dictionary page of the
/// next column. The fetch has their bytes. If it does not push them, a later
/// part fetches each of them again, with a request for each gap.
///
/// The decoder holds a fetch until it has released every slice of it, so a
/// later unit would hold a fetch that is free sooner without it. A
/// [`Fetch::pinned`] fetch stays until the row group ends in any case.
///
/// The fetch keeps its range, so its charge does not change. It stays
/// pinned: its dictionary pages are still more than half of it.
fn gap_units<'a>(
    fetches: &mut [Fetch],
    rest: impl Iterator<Item = &'a Unit>,
) -> Vec<Unit> {
    if !fetches.iter().any(|fetch| fetch.pinned) {
        return vec![];
    }
    let mut taken = vec![];
    for unit in rest {
        let Some(fetch) = fetches.iter_mut().find(|fetch| {
            fetch.pinned
                && fetch.row_group == unit.row_group
                && fetch.has_in_gap(&unit.range)
        }) else {
            continue;
        };
        let idx = fetch
            .pushes
            .partition_point(|push| push.range.start < unit.range.start);
        let push = Push {
            range: unit.range.clone(),
            copy: None,
        };
        fetch.pushes.insert(idx, push);
        taken.push(unit.clone());
    }
    taken
}

/// An allocation that the decoder holds slices of.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Held {
    /// The id of the [`Fetch`] or of the [`Push::copy`].
    pub(crate) id: u64,
    pub(crate) bytes: u64,
    pub(crate) row_group: usize,
    /// See [`Fetch::pinned`]. Also set for a copy.
    pinned: bool,
}

/// Byte ranges that are fetched or in flight, so that read-ahead does not
/// fetch them again.
#[derive(Default)]
struct Coverage {
    /// Keyed by `(start, end)`. The value is the row group and, for a
    /// planned unit, its column. A range the decoder asked for has no column.
    ranges: BTreeMap<(u64, u64), (usize, Option<usize>)>,
    /// At least the length of the longest range in `ranges`, so that a
    /// lookup stops after the ranges that can contain the requested range.
    max_len: u64,
}

impl Coverage {
    fn insert(&mut self, range: &Range<u64>, row_group: usize, column: Option<usize>) {
        self.max_len = self.max_len.max(range.end - range.start);
        self.ranges
            .insert((range.start, range.end), (row_group, column));
    }

    /// Whether one range in the coverage contains all of `range`.
    fn contains(&self, range: &Range<u64>) -> bool {
        self.ranges
            .range(..=(range.start, u64::MAX))
            .rev()
            .take_while(|((start, _), _)| start.saturating_add(self.max_len) >= range.end)
            .any(|((_, end), _)| *end >= range.end)
    }

    fn retain(&mut self, mut keep: impl FnMut(Range<u64>, usize, Option<usize>) -> bool) {
        self.ranges
            .retain(|&(start, end), &mut (row_group, column)| {
                keep(start..end, row_group, column)
            });
    }
}

/// Accounts read-ahead in the [`MemoryPool`]: the allocations that the
/// decoder still holds, plus the fetches in flight, each at its full length
/// including gaps. Bytes the decoder asks for are always reserved.
/// Speculative read-ahead takes only what the pool can grant.
pub(crate) struct ReadAheadMemory {
    pool: Arc<dyn MemoryPool>,
    reservation: MemoryReservation,
}

impl ReadAheadMemory {
    /// Register a consumer in `pool`, or in an unbounded pool if `None`.
    pub(crate) fn new(pool: Option<Arc<dyn MemoryPool>>, partition: usize) -> Self {
        let pool = pool.unwrap_or_else(|| Arc::new(UnboundedMemoryPool::default()));
        let reservation =
            MemoryConsumer::new(format!("ParquetReadAhead[{partition}]")).register(&pool);
        Self { pool, reservation }
    }

    /// Reserve bytes the decoder needs. Never fails and can exceed the pool
    /// limit: the decoder cannot continue without these bytes.
    pub(crate) fn reserve_required(&self, bytes: u64) {
        self.reservation.grow(to_usize(bytes));
    }

    /// Bytes the pool can grant now. Unlimited if the pool has no limit or
    /// does not report one (then [`Self::try_reserve_speculative`] decides).
    pub(crate) fn available(&self) -> u64 {
        match self.pool.memory_limit() {
            MemoryLimit::Finite(limit) => {
                limit.saturating_sub(self.pool.reserved()) as u64
            }
            MemoryLimit::Infinite | MemoryLimit::Unknown => u64::MAX,
        }
    }

    /// Reserve bytes for speculative read-ahead. `false` if the pool refuses.
    pub(crate) fn try_reserve_speculative(&self, bytes: u64) -> bool {
        self.reservation.try_grow(to_usize(bytes)).is_ok()
    }

    /// Set the reservation to what is held plus what is in flight.
    pub(crate) fn sync(&self, held: u64, in_flight: u64) {
        self.reservation
            .resize(to_usize(held.saturating_add(in_flight)));
    }
}

pub(crate) fn to_usize(bytes: u64) -> usize {
    usize::try_from(bytes).unwrap_or(usize::MAX)
}

/// What [`Scheduler::fetch_required`] returns.
pub(crate) struct Required {
    /// The fetches to start.
    pub(crate) fetches: Vec<Fetch>,
    /// The ids of the fetches to wait for: the [`Fetch::required`] ones of
    /// `fetches`, and the fetches in flight that contain the other requested
    /// ranges.
    pub(crate) wait: Vec<u64>,
}

/// The read-ahead policy for one file scan. See the [module docs](self).
pub(crate) struct Scheduler {
    window: u64,
    /// The rest of the decoder's plan, after `lookahead`.
    plan: Plan,
    /// The first planned range of the row group after the last one in
    /// `planned`.
    lookahead: Option<PlanItem>,
    /// Row groups pulled from `plan`, in plan order.
    planned: VecDeque<PlannedRowGroup>,
    leaves: Leaves,
    /// See [`Self::set_output_read_ahead`].
    output_read_ahead: Option<bool>,
    /// The longest run of [`Leaves::filtered_output`] pages in the plan of
    /// the row groups pulled so far.
    output_batch: u64,
    covered: Coverage,
    in_flight: Vec<Fetch>,
    held: Vec<Held>,
    next_id: u64,
    /// The first byte of each row group, sorted by it.
    row_group_starts: Vec<(u64, usize)>,
    /// The `(start, end)` of the dictionary-page units of the row groups in
    /// `pulled`, to know a requested dictionary page.
    dictionaries: HashSet<(u64, u64)>,
    /// The row groups pulled from a plan so far.
    pulled: HashSet<usize>,
    /// No fetch has been made yet.
    first_fetch: bool,
    memory: ReadAheadMemory,
}

impl Scheduler {
    /// `row_group_starts`: the first byte and the index of each row group.
    pub(crate) fn new(
        window: u64,
        plan: Plan,
        mut row_group_starts: Vec<(u64, usize)>,
        leaves: Leaves,
        memory: ReadAheadMemory,
    ) -> Self {
        row_group_starts.sort_unstable();
        Self {
            window,
            plan,
            lookahead: None,
            planned: VecDeque::new(),
            leaves,
            output_read_ahead: Some(true),
            output_batch: 0,
            covered: Coverage::default(),
            in_flight: vec![],
            held: vec![],
            next_id: 0,
            row_group_starts,
            dictionaries: HashSet::new(),
            pulled: HashSet::new(),
            first_fetch: true,
            memory,
        }
    }

    /// The fetches in flight.
    pub(crate) fn in_flight(&self) -> &[Fetch] {
        &self.in_flight
    }

    /// The allocations that the decoder still holds.
    #[cfg(test)]
    pub(crate) fn held(&self) -> &[Held] {
        &self.held
    }

    /// Whether to read ahead the pages of the [`Leaves::filtered_output`]
    /// columns. The decoder reads such a page only if a row of it passes the
    /// row filter, and the plan lists all of them. The caller sets
    /// `Some(false)` while the filter passes less than one row for each
    /// batch: then most of these pages are not read, and the decoder asks
    /// for the ones it reads.
    ///
    /// `None`: the filter has not read a row yet, so the scan cannot know.
    /// Read-ahead waits, unless the rest of the plan fits in the window. The
    /// decoder asks for the pages of the first window itself.
    pub(crate) fn set_output_read_ahead(&mut self, read_ahead: Option<bool>) {
        self.output_read_ahead = read_ahead;
    }

    /// Follow a rebuilt decoder: its plan covers only the row groups it
    /// still reads, and lists the ranges it holds too.
    ///
    /// Building the decoder released the buffered bytes of the leaf columns
    /// it does not read (`reads_leaf`), so their coverage goes. A later
    /// rebuild that reads them again plans them, and read-ahead fetches them
    /// again. A fetch in flight lands after the rebuild and stays buffered,
    /// so its coverage stays. The ranges the decoder asked for belong to the
    /// row group that just ended.
    pub(crate) fn reset_plan(
        &mut self,
        plan: Plan,
        leaves: Leaves,
        reads_leaf: impl Fn(usize) -> bool,
    ) {
        self.plan = plan;
        self.lookahead = None;
        self.planned.clear();
        self.leaves = leaves;
        let in_flight = &self.in_flight;
        self.covered.retain(|range, _, column| {
            column.is_some_and(&reads_leaf)
                || in_flight.iter().any(|fetch| fetch.contains(&range))
        });
    }

    /// Forget the coverage of the row groups that `live` rejects.
    pub(crate) fn retain_row_groups(&mut self, live: impl Fn(usize) -> bool) {
        self.covered.retain(|_, row_group, _| live(row_group));
    }

    /// The row group that contains byte `offset`.
    fn row_group_of(&self, offset: u64) -> usize {
        let idx = self
            .row_group_starts
            .partition_point(|&(start, _)| start <= offset);
        self.row_group_starts
            .get(idx.saturating_sub(1))
            .map_or(0, |&(_, row_group)| row_group)
    }

    /// Pull the next row group from the plan into `planned`. `false` at the
    /// end of the plan.
    fn pull_row_group(&mut self) -> bool {
        let Some(first) = self.lookahead.take().or_else(|| self.plan.next()) else {
            return false;
        };
        let row_group = first.row_group;
        let mut ranges = vec![first];
        for next in self.plan.by_ref() {
            if next.row_group != row_group {
                self.lookahead = Some(next);
                break;
            }
            ranges.push(next);
        }
        self.pulled.insert(row_group);
        let units = units_of(ranges, &self.leaves);
        self.dictionaries.extend(
            units
                .iter()
                .filter(|unit| unit.dictionary)
                .map(|unit| (unit.range.start, unit.range.end)),
        );
        let mut run = 0;
        for unit in &units {
            match unit.column {
                Some(column) if self.leaves.filtered_output(column) => {
                    run += unit.len();
                    self.output_batch = self.output_batch.max(run);
                }
                _ => run = 0,
            }
        }
        let units: VecDeque<Unit> = units
            .into_iter()
            .filter(|unit| !self.covered.contains(&unit.range))
            .collect();
        let bytes = units.iter().map(Unit::len).sum();
        self.planned.push_back(PlannedRowGroup {
            row_group,
            units,
            bytes,
        });
        true
    }

    /// Whether the rest of the plan fits in the window. Pulls at most a
    /// window of plan.
    fn plan_fits(&mut self) -> bool {
        let mut bytes = 0u64;
        let mut idx = 0;
        loop {
            if idx == self.planned.len() && !self.pull_row_group() {
                return true;
            }
            bytes = bytes.saturating_add(self.planned[idx].bytes);
            if bytes > self.window {
                return false;
            }
            idx += 1;
        }
    }

    /// Whether read-ahead leaves `unit` to the decoder's requests.
    fn skips(&self, unit: &Unit) -> bool {
        self.covered.contains(&unit.range)
            || (self.output_read_ahead == Some(false)
                && unit
                    .column
                    .is_some_and(|column| self.leaves.filtered_output(column)))
    }

    /// The bytes left to read ahead in the next row group that `keep`
    /// accepts. Row groups before it are dropped.
    fn next_row_group(&mut self, keep: &mut impl FnMut(usize) -> bool) -> Option<u64> {
        loop {
            if self.planned.is_empty() && !self.pull_row_group() {
                return None;
            }
            // Drop the units at the front that read-ahead does not fetch.
            while let Some(unit) = self.planned[0].units.front()
                && self.skips(unit)
            {
                let len = unit.len();
                let front = &mut self.planned[0];
                front.bytes -= len;
                front.units.pop_front();
            }
            let front = &self.planned[0];
            if front.units.is_empty() || !keep(front.row_group) {
                self.planned.pop_front();
                continue;
            }
            return Some(front.bytes);
        }
    }

    /// The units of the next row group that read-ahead fetches, in plan
    /// order.
    fn candidates(&self) -> Vec<Unit> {
        let units = self.planned[0].units.iter();
        units.filter(|unit| !self.skips(unit)).cloned().collect()
    }

    /// Remove `units`, the first units of [`Self::candidates`], and the
    /// skipped units before them from the next row group.
    fn taken(&mut self, units: &[Unit]) {
        let Some(last) = units.last() else {
            return;
        };
        let front = &mut self.planned[0];
        while let Some(unit) = front.units.pop_front() {
            front.bytes -= unit.len();
            if unit == *last {
                break;
            }
        }
    }

    /// Remove `units` from the plan, wherever they are in it, and cover
    /// them: a fetch pushes them.
    fn taken_from_gaps(&mut self, units: &[Unit]) {
        if units.is_empty() {
            return;
        }
        let starts: HashSet<u64> = units.iter().map(|unit| unit.range.start).collect();
        for planned in &mut self.planned {
            planned.units.retain(|unit| {
                let taken = starts.contains(&unit.range.start);
                if taken {
                    planned.bytes -= unit.len();
                }
                !taken
            });
        }
        for unit in units {
            self.covered
                .insert(&unit.range, unit.row_group, unit.column);
        }
    }

    /// The fetches of `units`: one for each run of units of one row group
    /// that are at most [`gap_limit`] apart and span at most [`MAX_PART`]
    /// bytes. The fetches have no id yet.
    ///
    /// `release_early`: the decoder holds a dictionary page until its row
    /// group ends, and a slice of a fetch holds all of the fetch that long.
    /// So that the decoder can release the data pages of a fetch before
    /// that, a copy is pushed of each dictionary page that shares a fetch
    /// with other units. The copy is charged in addition to the fetch. If
    /// the dictionary pages are more than half of a fetch, the copies would
    /// cost more than they free: then the fetch stays until the row group
    /// ends (see [`Fetch::pinned`]).
    fn fetches_of(
        &self,
        units: &[Unit],
        required: bool,
        release_early: bool,
        gap_limit: u64,
    ) -> Vec<Fetch> {
        let mut sorted: Vec<&Unit> = units.iter().collect();
        sorted.sort_by_key(|unit| unit.range.start);
        let mut fetches: Vec<Fetch> = vec![];
        for unit in sorted {
            let push = Push {
                range: unit.range.clone(),
                copy: None,
            };
            if let Some(fetch) = fetches.last_mut()
                && fetch.row_group == unit.row_group
                && unit.range.start <= fetch.range.end.saturating_add(gap_limit)
                && unit.range.end.max(fetch.range.end) - fetch.range.start <= MAX_PART
            {
                fetch.range.end = fetch.range.end.max(unit.range.end);
                fetch.pushes.push(push);
                continue;
            }
            fetches.push(Fetch {
                id: 0,
                range: unit.range.clone(),
                row_group: unit.row_group,
                required,
                pushes: vec![push],
                pinned: false,
                part: 0,
            });
        }
        if !release_early {
            return fetches;
        }
        for fetch in &mut fetches {
            let dictionaries: u64 = fetch
                .pushes
                .iter()
                .filter(|push| self.is_dictionary(&push.range))
                .map(|push| push.range.end - push.range.start)
                .sum();
            if fetch.pushes.len() == 1 || dictionaries * 2 > fetch.len() {
                fetch.pinned = dictionaries > 0;
                continue;
            }
            for push in &mut fetch.pushes {
                if self.is_dictionary(&push.range) {
                    // The id is set in `start`.
                    push.copy = Some(0);
                }
            }
        }
        fetches
    }

    fn is_dictionary(&self, range: &Range<u64>) -> bool {
        self.dictionaries.contains(&(range.start, range.end))
    }

    /// The fetches of the longest prefix of `units` that charges at most
    /// `limit` bytes, and the length of the prefix. The prefix has at least
    /// one unit if that charges at most `free` bytes.
    fn part(&self, units: &[Unit], free: u64, limit: u64) -> (usize, Vec<Fetch>) {
        let gap_limit = gap_limit(self.window);
        let charge = |len: usize| -> (u64, Vec<Fetch>) {
            let fetches = self.fetches_of(&units[..len], false, true, gap_limit);
            (fetches.iter().map(Fetch::charge).sum(), fetches)
        };
        // The charge does not decrease with the length of the prefix.
        let (mut fits, mut over) = (0, units.len() + 1);
        while over - fits > 1 {
            let mid = fits + (over - fits) / 2;
            if charge(mid).0 <= limit {
                fits = mid;
            } else {
                over = mid;
            }
        }
        if fits == 0 && !units.is_empty() && charge(1).0 <= free {
            fits = 1;
        }
        (fits, charge(fits).1)
    }

    /// The bytes of the window in use: the fetches in flight and the
    /// allocations that the decoder holds.
    pub(crate) fn charged(&self) -> u64 {
        let (held, in_flight) = self.charges();
        held + in_flight
    }

    /// The bytes that the decoder holds, and the bytes in flight.
    fn charges(&self) -> (u64, u64) {
        let held = self.held.iter().map(|held| held.bytes).sum();
        let in_flight = self.in_flight.iter().map(Fetch::charge).sum();
        (held, in_flight)
    }

    /// The read-ahead parts that have a fetch in flight.
    fn parts_in_flight(&self) -> usize {
        let parts: HashSet<u64> = self
            .in_flight
            .iter()
            .filter(|fetch| !fetch.required)
            .map(|fetch| fetch.part)
            .collect();
        parts.len()
    }

    /// The bytes of the window that parts cannot use: the allocations that
    /// hold a dictionary page of a row group that is fetched in parts, which
    /// the decoder holds until the row group ends.
    fn pinned(&self) -> u64 {
        let held = self.held.iter().filter(|held| held.pinned);
        let held: u64 = held.map(|held| held.bytes).sum();
        let in_flight: u64 = self
            .in_flight
            .iter()
            .map(|fetch| match fetch.pinned {
                true => fetch.len(),
                false => fetch.copied(),
            })
            .sum();
        held + in_flight
    }

    fn start(&mut self, mut fetch: Fetch) -> Fetch {
        fetch.id = self.next_id;
        self.next_id += 1;
        for push in &mut fetch.pushes {
            if push.copy.is_some() {
                push.copy = Some(self.next_id);
                self.next_id += 1;
            }
        }
        self.in_flight.push(fetch.clone());
        fetch
    }

    /// The read-ahead fetches to start now: as many as the window has room
    /// for. Ranges of row groups that `keep` rejects are skipped: the
    /// decoder asks for them if it reads them after all.
    pub(crate) fn start_fetches(
        &mut self,
        mut keep: impl FnMut(usize) -> bool,
    ) -> Vec<Fetch> {
        let mut started = vec![];
        if (self.output_read_ahead.is_none() && !self.plan_fits()) || self.first_fetch {
            return started;
        }
        // A part needs a fetch for each column, which can be more than
        // `MAX_FETCHES_IN_FLIGHT`. Two parts in flight keep the decoder
        // supplied, so the limit does not apply to the second one.
        while self.in_flight.len() < MAX_FETCHES_IN_FLIGHT || self.parts_in_flight() < 2 {
            let Some(row_group_bytes) = self.next_row_group(&mut keep) else {
                break;
            };
            // Without read-ahead of the filtered output columns, the decoder
            // asks for their pages. Keep room for the longest run of them in
            // the plan, up to half of the window.
            let reserved = if self.output_read_ahead != Some(false) {
                0
            } else {
                self.output_batch.min(self.window / 2)
            };
            let free = self
                .window
                .saturating_sub(self.charged() + reserved)
                .min(self.memory.available());
            let target =
                target_part(self.window.saturating_sub(self.pinned() + reserved));
            // Wait until the window has room for a whole part. A part that
            // only fills the room left would be small, and so would be the
            // part that follows it when it is released. This check is cheap,
            // and it ends most calls: the window is full.
            if free < target.min(row_group_bytes) {
                break;
            }
            let units = self.candidates();
            // The charge of fetches includes the gaps between the units and
            // the copies. Take the rest of the row group if that fits: its
            // fetches are released when the row group ends, as its
            // dictionary pages are, so they need no copies. Split a row
            // group into parts only if it does not fit: each part costs a
            // GET for each column it reads.
            let rest = self.fetches_of(&units, false, false, gap_limit(self.window));
            let rest_bytes: u64 = rest.iter().map(Fetch::charge).sum();
            // The same check, with the gaps.
            if free < target.min(rest_bytes) {
                break;
            }
            let (len, mut fetches) = if rest_bytes <= free {
                (units.len(), rest)
            } else {
                self.part(&units, free, free.min(target))
            };
            let (units, later) = units.split_at(len);
            let in_gaps = gap_units(&mut fetches, later.iter());
            let bytes: u64 = fetches.iter().map(Fetch::charge).sum();
            if units.is_empty() || !self.memory.try_reserve_speculative(bytes) {
                break;
            }
            self.taken(units);
            self.taken_from_gaps(&in_gaps);
            for unit in units {
                self.covered
                    .insert(&unit.range, unit.row_group, unit.column);
            }
            let part = self.next_id;
            for mut fetch in fetches {
                fetch.part = part;
                started.push(self.start(fetch));
            }
        }
        started
    }

    /// The fetches to start for a request of the decoder, and the fetches to
    /// wait for. The fetches of the ranges that no fetch in flight holds
    /// ([`Fetch::required`]) start even if the window is full: the decoder
    /// cannot continue without them. Read-ahead fetches start with them, see
    /// [`Self::start_fetches`].
    ///
    /// Read-ahead goes first: if the window has room, the next part holds
    /// `needed`, in one fetch for each column and not one for each page. The
    /// exception is the first fetch of a plan larger than the window. It is
    /// the request alone, for time to first batch: a part takes longer to
    /// land. Read-ahead starts after it, so that the window is not idle for
    /// its round trip.
    pub(crate) fn fetch_required(
        &mut self,
        needed: Vec<Range<u64>>,
        mut keep: impl FnMut(usize) -> bool,
    ) -> Required {
        let alone = self.first_fetch && !self.plan_fits();
        self.first_fetch = false;
        let mut fetches = vec![];
        if !alone {
            fetches = self.start_fetches(&mut keep);
        }
        let mut required = self.fetch_requested(needed);
        fetches.append(&mut required.fetches);
        if alone {
            fetches.extend(self.start_fetches(keep));
        }
        required.fetches = fetches;
        required
    }

    /// The fetches of the ranges in `needed` that no fetch in flight holds,
    /// and the fetches to wait for.
    fn fetch_requested(&mut self, needed: Vec<Range<u64>>) -> Required {
        let mut wait = vec![];
        let mut missing = vec![];
        for range in needed {
            match self.in_flight.iter().find(|f| f.contains(&range)) {
                Some(fetch) => wait.push(fetch.id),
                None => missing.push(range),
            }
        }
        missing.sort_by_key(|range| range.start);
        let missing: Vec<Unit> = missing
            .into_iter()
            .map(|range| Unit {
                row_group: self.row_group_of(range.start),
                range,
                column: None,
                dictionary: false,
            })
            .collect();
        // Pull the plan through the requested row groups to learn their
        // dictionary pages.
        for unit in &missing {
            while !self.pulled.contains(&unit.row_group) && self.pull_row_group() {}
        }
        let mut fetches = vec![];
        // The fetches of a row group of at most one part need no copies of
        // its dictionary pages: they are released when it ends, as its
        // dictionary pages are. `start_fetches` uses the free window instead.
        let target = target_part(self.window.saturating_sub(self.pinned()));
        let is_small = |row_group: usize| {
            self.planned
                .iter()
                .find(|planned| planned.row_group == row_group)
                .is_some_and(|planned| planned.bytes <= target)
        };
        let (small, large): (Vec<Unit>, Vec<Unit>) = missing
            .into_iter()
            .partition(|unit| is_small(unit.row_group));
        let fetches_of = |gap_limit: u64| {
            let mut required = self.fetches_of(&small, true, false, gap_limit);
            required.extend(self.fetches_of(&large, true, true, gap_limit));
            required
        };
        let mut required = fetches_of(gap_limit(self.window));
        let free = self.window.saturating_sub(self.charged());
        let mut in_gaps = vec![];
        if required.iter().map(Fetch::charge).sum::<u64>() > free {
            // The window has no room for the gaps.
            required = fetches_of(0);
        } else {
            let planned = self.planned.iter().flat_map(|planned| &planned.units);
            in_gaps = gap_units(&mut required, planned.filter(|unit| !self.skips(unit)));
        }
        let from_gaps: HashSet<u64> =
            in_gaps.iter().map(|unit| unit.range.start).collect();
        self.taken_from_gaps(&in_gaps);
        for fetch in required {
            self.memory.reserve_required(fetch.charge());
            // The units from the gaps are covered with their columns.
            for push in &fetch.pushes {
                if !from_gaps.contains(&push.range.start) {
                    self.covered.insert(&push.range, fetch.row_group, None);
                }
            }
            let fetch = self.start(fetch);
            wait.push(fetch.id);
            fetches.push(fetch);
        }
        wait.sort_unstable();
        wait.dedup();
        Required { fetches, wait }
    }

    /// The fetch `id` finished. With `hold`, the caller pushed its data into
    /// the decoder: the fetch and each of its copies stay charged until
    /// [`Self::release`].
    pub(crate) fn land(&mut self, id: u64, hold: bool) -> Option<Fetch> {
        let idx = self.in_flight.iter().position(|fetch| fetch.id == id)?;
        let fetch = self.in_flight.swap_remove(idx);
        if hold {
            self.held.push(Held {
                id: fetch.id,
                bytes: fetch.len(),
                row_group: fetch.row_group,
                pinned: fetch.pinned,
            });
            for push in &fetch.pushes {
                if let Some(id) = push.copy {
                    self.held.push(Held {
                        id,
                        bytes: push.range.end - push.range.start,
                        row_group: fetch.row_group,
                        pinned: true,
                    });
                }
            }
        }
        Some(fetch)
    }

    /// The decoder holds no slice of the allocations that `gone` accepts.
    pub(crate) fn release(&mut self, mut gone: impl FnMut(&Held) -> bool) {
        self.held.retain(|held| !gone(held));
    }

    /// Set the reservation to [`Self::charged`].
    pub(crate) fn sync_memory(&self) {
        let (held, in_flight) = self.charges();
        self.memory.sync(held, in_flight);
    }

    #[cfg(test)]
    pub(crate) fn set_memory(&mut self, memory: ReadAheadMemory) {
        self.memory = memory;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use datafusion_execution::memory_pool::GreedyMemoryPool;

    /// A column of a test file. Each of its column chunks is a dictionary
    /// page of `dictionary` bytes (none if 0), then pages of `page` bytes.
    #[derive(Clone, Copy)]
    struct Column {
        dictionary: u64,
        page: u64,
        /// The scan reads the column.
        read: bool,
    }

    fn column(dictionary: u64, page: u64) -> Column {
        Column {
            dictionary,
            page,
            read: true,
        }
    }

    /// A test file. Its row groups and column chunks are adjacent, from
    /// byte 0. Every column chunk has the same number of pages, and the
    /// pages at the same position hold the same rows.
    struct File {
        /// The decoder's plan: each row group in turn, and in a row group
        /// the pages at one position in turn, of each read column. The
        /// dictionary page of a column chunk is before its first page.
        plan: Vec<PlanItem>,
        starts: Vec<(u64, usize)>,
        /// `chunks[row_group][column]`.
        chunks: Vec<Vec<Chunk>>,
    }

    /// The dictionary page of a column chunk (empty if none) and its pages.
    type Chunk = (Range<u64>, Vec<Range<u64>>);

    fn file(row_groups: usize, pages: usize, columns: &[Column]) -> File {
        let mut offset = 0;
        let mut file = File {
            plan: vec![],
            starts: vec![],
            chunks: vec![],
        };
        for row_group in 0..row_groups {
            file.starts.push((offset, row_group));
            let chunks: Vec<Chunk> = columns
                .iter()
                .map(|column| {
                    let dictionary = offset..offset + column.dictionary;
                    offset = dictionary.end;
                    let pages = (0..pages)
                        .map(|_| {
                            offset += column.page;
                            offset - column.page..offset
                        })
                        .collect();
                    (dictionary, pages)
                })
                .collect();
            for page in 0..pages {
                for (idx, column) in columns.iter().enumerate() {
                    if !column.read {
                        continue;
                    }
                    let (dictionary, pages) = &chunks[idx];
                    if page == 0 && !dictionary.is_empty() {
                        file.plan.push(PlanItem {
                            range: dictionary.clone(),
                            row_group,
                            column: idx,
                            dictionary: true,
                        });
                    }
                    file.plan.push(PlanItem {
                        range: pages[page].clone(),
                        row_group,
                        column: idx,
                        dictionary: false,
                    });
                }
            }
            file.chunks.push(chunks);
        }
        file
    }

    impl File {
        fn dictionary(&self, row_group: usize, column: usize) -> Range<u64> {
            self.chunks[row_group][column].0.clone()
        }

        fn page(&self, row_group: usize, column: usize, page: usize) -> Range<u64> {
            self.chunks[row_group][column].1[page].clone()
        }

        /// From the start of the column chunk to the end of page `page`.
        fn through(&self, row_group: usize, column: usize, page: usize) -> Range<u64> {
            self.dictionary(row_group, column).start
                ..self.page(row_group, column, page).end
        }

        /// A scheduler for the file, past its first fetch, and its pool.
        fn scheduler(
            &self,
            window: u64,
            leaves: Leaves,
        ) -> (Scheduler, Arc<dyn MemoryPool>) {
            let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1 << 40));
            let mut scheduler = Scheduler::new(
                window,
                Box::new(self.plan.clone().into_iter()),
                self.starts.clone(),
                leaves,
                ReadAheadMemory::new(Some(Arc::clone(&pool)), 0),
            );
            scheduler.first_fetch = false;
            (scheduler, pool)
        }
    }

    fn ranges(fetches: &[Fetch]) -> Vec<Range<u64>> {
        fetches.iter().map(|fetch| fetch.range.clone()).collect()
    }

    /// The ranges that `fetch` pushes, and those of them that are copies.
    fn pushes(fetch: &Fetch) -> (Vec<Range<u64>>, Vec<Range<u64>>) {
        let all = fetch.pushes.iter().map(|push| push.range.clone());
        let copies = fetch.pushes.iter().filter(|push| push.copy.is_some());
        (
            all.collect(),
            copies.map(|push| push.range.clone()).collect(),
        )
    }

    fn land_all(scheduler: &mut Scheduler) {
        for fetch in scheduler.in_flight().to_vec() {
            scheduler.land(fetch.id, true);
        }
    }

    /// Row groups that fit in the free window are fetched whole, one fetch
    /// each, up to `MAX_FETCHES_IN_FLIGHT`.
    #[test]
    fn small_row_groups_are_fetched_whole() {
        let file = file(10, 10, &[column(0, 10 * KIB)]);
        let (mut scheduler, pool) = file.scheduler(MIB, Leaves::default());
        let fetches = scheduler.start_fetches(|_| true);
        let row_group = |idx: u64| idx * 100 * KIB..(idx + 1) * 100 * KIB;
        assert_eq!(MAX_FETCHES_IN_FLIGHT, 8);
        assert_eq!(ranges(&fetches), (0..8).map(row_group).collect::<Vec<_>>());
        assert_eq!(scheduler.charged(), 800 * KIB);
        assert_eq!(pool.reserved() as u64, 800 * KIB);
        // Each page is pushed as a slice of its own.
        let pages: Vec<_> = (0..10).map(|page| file.page(0, 0, page)).collect();
        assert_eq!(pushes(&fetches[0]), (pages, vec![]));

        // The two row groups left start once fetches land: they fit in the
        // 224 KiB of the window that are free.
        assert_eq!(scheduler.start_fetches(|_| true), vec![]);
        land_all(&mut scheduler);
        let fetches = scheduler.start_fetches(|_| true);
        assert_eq!(ranges(&fetches), vec![row_group(8), row_group(9)]);
        assert_eq!(scheduler.charged(), MIB - 24 * KIB);
    }

    /// A row group that fits in the free window is one fetch through its
    /// column chunks. Its dictionary pages are not copied: the decoder
    /// holds all of the fetch until the row group ends.
    #[test]
    fn row_group_that_fits_is_one_fetch_without_copies() {
        let columns = [column(20 * KIB, 10 * KIB), column(20 * KIB, 10 * KIB)];
        let file = file(1, 5, &columns);
        let (mut scheduler, pool) = file.scheduler(MIB, Leaves::default());
        let fetches = scheduler.start_fetches(|_| true);
        assert_eq!(ranges(&fetches), vec![0..140 * KIB]);
        let (pushed, copies) = pushes(&fetches[0]);
        assert_eq!(pushed.len(), 12);
        assert_eq!(pushed[0], file.dictionary(0, 0));
        assert_eq!(pushed[6], file.dictionary(0, 1));
        assert_eq!(copies, vec![]);
        assert_eq!(pool.reserved() as u64, 140 * KIB);
    }

    /// A row group larger than the window is fetched in parts of a third of
    /// the usable window, one fetch for each column. Three parts fill the
    /// window. The next part starts when the decoder releases the first.
    #[test]
    fn large_row_group_is_fetched_in_parts() {
        let columns = [column(30 * KIB, 10 * KIB), column(30 * KIB, 10 * KIB)];
        let file = file(1, 200, &columns);
        let window = 1200 * KIB;
        let (mut scheduler, pool) = file.scheduler(window, Leaves::default());
        let fetches = scheduler.start_fetches(|_| true);
        assert_eq!(
            ranges(&fetches),
            vec![
                // Part 1 is 400 KiB: the two dictionary pages, their copies,
                // and 14 pages of each column.
                file.through(0, 0, 13),
                file.through(0, 1, 13),
                // The copies stay until the row group ends, so parts 2 and
                // 3 are a third of the other 1140 KiB: 19 pages of each
                // column.
                file.page(0, 0, 14).start..file.page(0, 0, 32).end,
                file.page(0, 1, 14).start..file.page(0, 1, 32).end,
                file.page(0, 0, 33).start..file.page(0, 0, 51).end,
                file.page(0, 1, 33).start..file.page(0, 1, 51).end,
            ]
        );
        // Only the dictionary pages are copies.
        assert_eq!(pushes(&fetches[0]).1, vec![file.dictionary(0, 0)]);
        assert_eq!(pushes(&fetches[1]).1, vec![file.dictionary(0, 1)]);
        assert_eq!(pushes(&fetches[2]).1, vec![]);
        assert_eq!(fetches[0].charge(), 200 * KIB);
        assert_eq!(scheduler.charged(), 1160 * KIB);
        assert_eq!(pool.reserved() as u64, 1160 * KIB);

        // The window is full, also after the fetches land.
        land_all(&mut scheduler);
        assert_eq!(scheduler.start_fetches(|_| true), vec![]);

        // The decoder releases the data pages of part 1. The copies of the
        // dictionary pages stay.
        let part_1 = [fetches[0].id, fetches[1].id];
        scheduler.release(|held| part_1.contains(&held.id));
        scheduler.sync_memory();
        assert_eq!(pool.reserved() as u64, 820 * KIB);
        let fetches = scheduler.start_fetches(|_| true);
        assert_eq!(
            ranges(&fetches),
            vec![
                file.page(0, 0, 52).start..file.page(0, 0, 70).end,
                file.page(0, 1, 52).start..file.page(0, 1, 70).end,
            ]
        );
        assert_eq!(pool.reserved() as u64, window);
    }

    /// A fetch reads through a gap of at most `gap_limit` bytes. The gap is
    /// charged and it is not pushed.
    #[test]
    fn gap_is_charged_and_not_pushed() {
        let read = column(0, 10 * KIB);
        let gap = |bytes| Column {
            dictionary: 0,
            page: bytes / 2,
            read: false,
        };
        assert_eq!(gap_limit(MIB), 64 * KIB);

        let file = file(1, 2, &[read, gap(64 * KIB), read]);
        let (mut scheduler, pool) = file.scheduler(MIB, Leaves::default());
        let fetches = scheduler.start_fetches(|_| true);
        assert_eq!(ranges(&fetches), vec![0..104 * KIB]);
        let pages = vec![
            file.page(0, 0, 0),
            file.page(0, 0, 1),
            file.page(0, 2, 0),
            file.page(0, 2, 1),
        ];
        assert_eq!(pushes(&fetches[0]), (pages, vec![]));
        assert_eq!(pool.reserved() as u64, 104 * KIB);

        let file = file_with_gap(read, gap(66 * KIB));
        let (mut scheduler, pool) = file.scheduler(MIB, Leaves::default());
        let fetches = scheduler.start_fetches(|_| true);
        assert_eq!(ranges(&fetches), vec![0..20 * KIB, 86 * KIB..106 * KIB]);
        assert_eq!(pool.reserved() as u64, 40 * KIB);
    }

    fn file_with_gap(read: Column, gap: Column) -> File {
        file(1, 2, &[read, gap, read])
    }

    /// A pinned fetch pushes the planned units in its gaps: a later part
    /// does not fetch them again. Another fetch does not push them.
    #[test]
    fn pinned_fetch_pushes_the_planned_units_in_its_gaps() {
        // Each column chunk is 120 KiB: a dictionary page and two pages.
        let file = file(1, 2, &[column(100 * KIB, 10 * KIB); 8]);
        let window = 768 * KIB;
        assert_eq!(gap_limit(window), 64 * KIB);
        assert_eq!(target_part(window), 256 * KIB);
        // The dictionary page and the first page of columns 0 and 1, and
        // between them the second page of column 0, which is later in the
        // plan.
        let pages = vec![
            file.dictionary(0, 0),
            file.page(0, 0, 0),
            file.page(0, 0, 1),
            file.dictionary(0, 1),
            file.page(0, 1, 0),
        ];

        // The row group does not fit in the window. The dictionary pages
        // are most of the first part, so its fetch has no copies and stays
        // until the row group ends.
        let (mut scheduler, pool) = file.scheduler(window, Leaves::default());
        let fetches = scheduler.start_fetches(|_| true);
        assert_eq!(ranges(&fetches[..1]), vec![0..230 * KIB]);
        assert_eq!(pushes(&fetches[0]), (pages.clone(), vec![]));
        // No later fetch reads the second page of column 0 again.
        assert_eq!(fetches[1].range.start, 240 * KIB);
        let charged: u64 = fetches.iter().map(Fetch::charge).sum();
        assert_eq!(pool.reserved() as u64, charged);

        // The fetch of the first request does the same. Read-ahead starts
        // after it.
        let (mut scheduler, pool) = file.scheduler(window, Leaves::default());
        scheduler.first_fetch = true;
        let needed = vec![
            pages[0].clone(),
            pages[1].clone(),
            pages[3].clone(),
            pages[4].clone(),
        ];
        let required = scheduler.fetch_required(needed, |_| true);
        assert_eq!(ranges(&required.fetches[..1]), vec![0..230 * KIB]);
        assert!(required.fetches[0].required);
        assert_eq!(pushes(&required.fetches[0]), (pages, vec![]));
        assert_eq!(required.fetches[1].range.start, 240 * KIB);
        let charged: u64 = required.fetches.iter().map(Fetch::charge).sum();
        assert_eq!(pool.reserved() as u64, charged);

        // Without dictionary pages the fetch is free when the decoder has
        // read its pages, so it does not push the last page of column 0.
        let file = file_without_dictionaries();
        let page = |column, page| file.page(0, column, page);
        let (mut scheduler, _pool) = file.scheduler(64 * KIB, Leaves::default());
        let fetches = scheduler.start_fetches(|_| true);
        assert_eq!(ranges(&fetches), vec![0..60 * KIB]);
        let pages = vec![page(0, 0), page(0, 1), page(0, 2), page(1, 0), page(1, 1)];
        assert_eq!(pushes(&fetches[0]), (pages, vec![]));
    }

    /// The first request of a plan larger than the window is a fetch of
    /// its own. Read-ahead starts after it, where it ends.
    #[test]
    fn read_ahead_starts_after_the_first_request() {
        let file = file(1, 40, &[column(0, 10 * KIB)]);
        let window = 192 * KIB;
        let (mut scheduler, _pool) = file.scheduler(window, Leaves::default());
        scheduler.first_fetch = true;
        assert_eq!(scheduler.start_fetches(|_| true), vec![]);

        let needed = file.page(0, 0, 0);
        let required = scheduler.fetch_required(vec![needed.clone()], |_| true);
        let fetches = &required.fetches;
        assert_eq!(fetches[0].range, needed);
        assert!(fetches[0].required);
        assert_eq!(required.wait, vec![fetches[0].id]);
        assert!(fetches.len() > 1);
        for pair in fetches.windows(2) {
            assert!(!pair[1].required);
            assert_eq!(pair[1].range.start, pair[0].range.end);
        }
    }

    /// Column 0 is at 0..40 KiB and column 1 at 40..80 KiB.
    fn file_without_dictionaries() -> File {
        file(1, 4, &[column(0, 10 * KIB), column(0, 10 * KIB)])
    }

    /// A fetch is at most `MAX_PART` bytes, so a large row group that fits
    /// in the window is fetched on several connections.
    #[test]
    fn large_fetch_is_split() {
        let file = file(1, 20, &[column(0, MIB)]);
        let (mut scheduler, _pool) = file.scheduler(64 * MIB, Leaves::default());
        let fetches = scheduler.start_fetches(|_| true);
        assert_eq!(
            ranges(&fetches),
            vec![0..8 * MIB, 8 * MIB..16 * MIB, 16 * MIB..20 * MIB]
        );
    }

    /// The documented case in which the charge exceeds the window: the
    /// pages that one batch reads do not fit. Read-ahead does not fetch
    /// them. They are fetched when the decoder asks for them.
    #[test]
    fn pages_larger_than_the_window_are_fetched_on_request() {
        let file = file(1, 4, &[column(0, 300 * KIB)]);
        let window = 256 * KIB;
        let (mut scheduler, pool) = file.scheduler(window, Leaves::default());
        assert_eq!(scheduler.start_fetches(|_| true), vec![]);
        for page in 0..4 {
            let needed = file.page(0, 0, page);
            let required = scheduler.fetch_required(vec![needed.clone()], |_| true);
            assert_eq!(ranges(&required.fetches), vec![needed]);
            assert_eq!(required.wait, vec![required.fetches[0].id]);
            // One page is held or in flight, and nothing else.
            assert_eq!(pool.reserved() as u64, 300 * KIB);
            assert_eq!(scheduler.start_fetches(|_| true), vec![]);
            land_all(&mut scheduler);
            scheduler.release(|_| true);
            scheduler.sync_memory();
            assert_eq!(pool.reserved(), 0);
        }
    }

    /// A requested range that a fetch in flight pushes waits for that
    /// fetch. Other requested ranges are fetched, also if the pool is full.
    #[test]
    fn required_ranges_reuse_fetches_in_flight() {
        let file = file(2, 10, &[column(0, 10 * KIB)]);
        let (mut scheduler, _pool) = file.scheduler(100 * KIB, Leaves::default());
        let pool: Arc<dyn MemoryPool> =
            Arc::new(GreedyMemoryPool::new(100 * KIB as usize));
        scheduler.set_memory(ReadAheadMemory::new(Some(Arc::clone(&pool)), 0));
        let fetches = scheduler.start_fetches(|_| true);
        assert_eq!(ranges(&fetches), vec![0..100 * KIB]);

        let in_flight = file.page(0, 0, 3);
        let missing = file.page(1, 0, 0);
        let required =
            scheduler.fetch_required(vec![in_flight, missing.clone()], |_| true);
        assert_eq!(ranges(&required.fetches), vec![missing]);
        assert!(required.fetches[0].required);
        assert_eq!(required.wait, vec![fetches[0].id, required.fetches[0].id]);
        // The pool has no room, and the requested bytes are reserved.
        assert_eq!(pool.reserved() as u64, 110 * KIB);
        // Read-ahead does not fetch the requested page again.
        land_all(&mut scheduler);
        scheduler.release(|_| true);
        scheduler.sync_memory();
        let fetches = scheduler.start_fetches(|_| true);
        assert_eq!(ranges(&fetches), vec![file.page(1, 0, 1).start..200 * KIB]);
    }

    /// With a row filter that passes few rows, read-ahead fetches the
    /// predicate columns only, and keeps room for the output pages of one
    /// batch. The decoder asks for the output pages that it reads.
    #[test]
    fn filtered_output_pages_wait_for_the_filter() {
        let file = file(3, 10, &[column(0, 10 * KIB), column(0, 30 * KIB)]);
        let leaves = Leaves {
            whole_chunks: vec![false, false],
            filtered_output: vec![false, true],
        };

        // The filter passes rows: both columns are fetched ahead.
        let (mut scheduler, _pool) = file.scheduler(MIB, leaves.clone());
        let fetches = scheduler.start_fetches(|_| true);
        assert_eq!(ranges(&fetches), vec![0..400 * KIB, 400 * KIB..800 * KIB]);

        // The filter has not read a row: read-ahead waits for it, unless the
        // plan fits in the window.
        let (mut scheduler, _pool) = file.scheduler(MIB, leaves.clone());
        scheduler.set_output_read_ahead(None);
        assert_eq!(scheduler.start_fetches(|_| true), vec![]);
        let (mut scheduler, _pool) = file.scheduler(2 * MIB, leaves.clone());
        scheduler.set_output_read_ahead(None);
        let fetches = scheduler.start_fetches(|_| true);
        assert_eq!(
            ranges(&fetches),
            vec![0..400 * KIB, 400 * KIB..800 * KIB, 800 * KIB..1200 * KIB]
        );

        // The filter passes few rows: only the predicate column is. One
        // batch reads one 30 KiB page of the output column, so read-ahead
        // leaves 30 KiB of the window free.
        let window = 230 * KIB;
        let (mut scheduler, pool) = file.scheduler(window, leaves);
        scheduler.set_output_read_ahead(Some(false));
        let fetches = scheduler.start_fetches(|_| true);
        let predicate = |row_group: usize| {
            file.page(row_group, 0, 0).start..file.page(row_group, 0, 9).end
        };
        assert_eq!(ranges(&fetches), vec![predicate(0), predicate(1)]);
        assert_eq!(pool.reserved() as u64, 200 * KIB);
        let output = file.page(0, 1, 4);
        let required = scheduler.fetch_required(vec![output.clone()], |_| true);
        assert_eq!(ranges(&required.fetches), vec![output]);
        assert_eq!(pool.reserved() as u64, window);
    }

    #[test]
    fn batch_is_at_most_half_a_part() {
        // A part of a 6 MiB window is 2 MiB.
        assert_eq!(target_part(6 * MIB), 2 * MIB);
        assert_eq!(max_batch_page_bytes(6 * MIB), MIB);
        // The smallest and the largest part
        assert_eq!(max_batch_page_bytes(0), 32 * KIB);
        assert_eq!(max_batch_page_bytes(MIB), MIB / 6);
        assert_eq!(max_batch_page_bytes(64 * MIB), 4 * MIB);
    }

    /// Stands in for the decoder. It reads the pages at one position of all
    /// columns at a time. It holds a page until it reads the next page of
    /// the column, and a dictionary page until the row group ends.
    struct Reader<'a> {
        file: &'a File,
        columns: &'a [Column],
        /// The id of each allocation it holds slices of, and the slices.
        held: Vec<(u64, Vec<Range<u64>>)>,
        /// Every range pushed so far.
        pushed: Vec<Range<u64>>,
    }

    impl Reader<'_> {
        /// The ranges that it reads at `page` of `row_group`.
        fn reads(&self, row_group: usize, page: usize) -> Vec<Range<u64>> {
            let mut ranges = vec![];
            for (idx, column) in self.columns.iter().enumerate() {
                if column.read {
                    ranges.push(self.file.dictionary(row_group, idx));
                    ranges.push(self.file.page(row_group, idx, page));
                }
            }
            ranges.retain(|range| !range.is_empty());
            ranges
        }

        fn push(&mut self, fetch: &Fetch) {
            let mut slices = vec![];
            for push in &fetch.pushes {
                self.pushed.push(push.range.clone());
                match push.copy {
                    Some(id) => self.held.push((id, vec![push.range.clone()])),
                    None => slices.push(push.range.clone()),
                }
            }
            self.held.push((fetch.id, slices));
        }

        /// Drop the slices that are not read at or after `page` of
        /// `row_group`. Returns the ids of the allocations that are free.
        fn release(&mut self, row_group: usize, page: usize) -> Vec<u64> {
            let chunks = &self.file.chunks[row_group];
            let end = chunks.last().unwrap().1.last().unwrap().end;
            let mut free = vec![];
            for (id, slices) in &mut self.held {
                // It holds the slices of later row groups, the dictionary
                // pages of this one, and its pages from `page` on.
                slices.retain(|slice| {
                    slice.start >= end
                        || chunks.iter().any(|(dictionary, pages)| {
                            dictionary == slice || pages[page..].contains(slice)
                        })
                });
                if slices.is_empty() {
                    free.push(*id);
                }
            }
            self.held.retain(|(_, slices)| !slices.is_empty());
            free
        }
    }

    /// The charge never exceeds the window, read-ahead fetches every range
    /// before the decoder asks for it, and it fetches each range once.
    #[test]
    fn charge_stays_within_the_window() {
        let narrow = [column(30 * KIB, 10 * KIB), column(0, 50 * KIB)];
        let wide = [
            column(10 * KIB, 4 * KIB),
            Column {
                dictionary: 20 * KIB,
                page: 30 * KIB,
                read: false,
            },
            column(100 * KIB, 20 * KIB),
            column(0, 40 * KIB),
            column(5 * KIB, KIB),
        ];
        for (columns, pages, row_groups) in [
            (&narrow[..], 100, 3),
            (&wide[..], 300, 2),
            (&wide[..], 5, 40),
        ] {
            for window in [MIB, 3 * MIB, 16 * MIB] {
                let file = file(row_groups, pages, columns);
                let (mut scheduler, pool) = file.scheduler(window, Leaves::default());
                let mut reader = Reader {
                    file: &file,
                    columns,
                    held: vec![],
                    pushed: vec![],
                };
                for row_group in 0..row_groups {
                    for page in 0..pages {
                        let free = reader.release(row_group, page);
                        scheduler.release(|held| free.contains(&held.id));
                        scheduler.sync_memory();
                        scheduler.start_fetches(|_| true);
                        assert!(scheduler.charged() <= window);
                        assert_eq!(pool.reserved() as u64, scheduler.charged());
                        for fetch in scheduler.in_flight().to_vec() {
                            reader.push(&fetch);
                            scheduler.land(fetch.id, true);
                        }
                        let missing: Vec<_> = reader
                            .reads(row_group, page)
                            .into_iter()
                            .filter(|range| !reader.pushed.contains(range))
                            .collect();
                        assert_eq!(missing, vec![], "window {window}");
                    }
                }
                reader.pushed.sort_by_key(|range| range.start);
                let mut plan: Vec<_> =
                    file.plan.iter().map(|item| item.range.clone()).collect();
                plan.sort_by_key(|range| range.start);
                assert_eq!(reader.pushed, plan);
            }
        }
    }
}
