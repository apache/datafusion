// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Groups of build rows with equal keys, plus compact lookup results.
//!
//! Build keys `[A, B, A]` give `A -> Group(0)` and `B -> One(1)`. Only rows with
//! duplicate keys occupy [`MatchedGroups`]: `offsets = [0, 2]`, `rows = [0, 2]`.
//! Payload columns stay untouched. [`MatchHandles`] records only successful
//! lookups, pairing each original probe position with a build row or group range.
//! Missing keys occupy no entries. All-singleton results need no group ends.

use std::fmt::Debug;
use std::mem::size_of;

use arrow::buffer::ScalarBuffer;
use arrow::datatypes::ArrowNativeType;
use datafusion_common::{Result, exec_datafusion_err};
use datafusion_execution::memory_pool::MemoryReservation;

/// See [`JoinHashIndex`](super::directory::JoinHashIndex) for the design overview.
pub(crate) trait RowId: ArrowNativeType + Copy + Debug + Default {
    fn from_index(value: usize) -> Self;
    fn as_index(self) -> usize;
    fn as_u64(self) -> u64;
    fn into_lookup_result(matches: MatchHandles<Self>) -> LookupResult;
}

macro_rules! row_id {
    ($type:ty, $variant:ident) => {
        impl RowId for $type {
            #[inline]
            fn from_index(value: usize) -> Self {
                Self::try_from(value).expect("row ID fits the selected index width")
            }
            #[inline]
            fn as_index(self) -> usize {
                self as usize
            }
            #[inline]
            fn as_u64(self) -> u64 {
                self as u64
            }
            fn into_lookup_result(matches: MatchHandles<Self>) -> LookupResult {
                LookupResult::$variant(matches)
            }
        }
    };
}
row_id!(u32, U32);
row_id!(u64, U64);

/// A build-row ID or a group ID.
///
/// See [`JoinHashIndex`](super::directory::JoinHashIndex) for the design overview.
#[derive(Clone, Copy, Debug)]
pub(crate) enum MatchHandle<T> {
    One(T),
    Group(T),
}

impl<T: RowId> MatchHandle<T> {
    #[inline]
    pub(super) fn from_entry(representative_row: T, group_plus_one: T) -> Self {
        match group_plus_one.as_index() {
            0 => Self::One(representative_row),
            group => Self::Group(T::from_index(group - 1)),
        }
    }
}

/// Build-row IDs grouped by exact join key. Only keys with multiple build rows
/// have groups; singleton rows are represented directly by directory handles.
///
/// See [`JoinHashIndex`](super::directory::JoinHashIndex) for the design overview.
#[derive(Debug)]
pub(super) struct MatchedGroups<T> {
    pub(super) offsets: Vec<T>,
    pub(super) rows: Vec<T>,
    /// [`MatchedGroupsBuilder::pending`], until taken as [`GroupScratch`].
    pub(super) scratch: Option<(Vec<(T, T)>, MemoryReservation)>,
}

/// Memory left over from building an index, still charged to its reservation.
///
/// Most of its pages have already been touched, so filling it causes far fewer page
/// faults than a new allocation. The contents are meaningless.
pub(crate) struct GroupScratch {
    pub(crate) memory: ScratchMemory,
    // Drop the memory before releasing its reservation.
    pub(crate) reservation: MemoryReservation,
}

pub(crate) enum ScratchMemory {
    U32(Vec<(u32, u32)>),
    U64(Vec<(u64, u64)>),
}

/// Builds [`MatchedGroups`].
///
/// See [`JoinHashIndex`](super::directory::JoinHashIndex) for the design overview.
///
/// # Building process
///
/// Each group needs a contiguous slice, but its size is unknown until all build
/// rows have been seen.
///
/// 1. [`Self::add_duplicate`] creates a group when a key first repeats and
///    buffers subsequent rows with the entry's one-based group ID.
/// 2. [`Self::finish`] counts duplicates in `offsets[1..]`, then reuses those
///    slots as write positions. Once all rows are written in input order,
///    each slot holds its group's exclusive end.
///
/// ## Example
///
/// For build keys `[A, B, A, B, A, C]`:
///
/// Groups 0 and 1 for `A` and `B` are encoded as 1 and 2 in `pending`:
///
/// ```text
/// first_rows: [0, 1]
/// pending: [(1, 2), (2, 3), (1, 4)]
/// ```
///
/// `C` stays `One(5)` in the directory.
///
/// [`Self::finish`] packs each group's rows:
///
/// ```text
/// offsets: [0, 3, 5]
/// rows: [0, 2, 4, 1, 3]
/// ```
pub(super) struct MatchedGroupsBuilder<T> {
    /// First build-row ID per group, indexed by group ID.
    first_rows: Vec<T>,
    /// Subsequent `(group_plus_one, build_row_id)` pairs in input order.
    pending: Vec<(T, T)>,
    /// Memory charge for the temporary buffers.
    reservation: MemoryReservation,
    /// Total number of rows in the build join key array.
    num_rows: usize,
}

impl<T: RowId> MatchedGroupsBuilder<T> {
    pub(super) fn new(num_rows: usize, reservation: &MemoryReservation) -> Self {
        Self {
            first_rows: Vec::new(),
            pending: Vec::new(),
            reservation: reservation.new_empty(),
            num_rows,
        }
    }

    /// Update the reservation before growing the vector's capacity.
    #[inline]
    fn reserve_for_push<U>(
        values: &mut Vec<U>,
        max_capacity: usize,
        reservation: &MemoryReservation,
    ) -> Result<()> {
        if values.len() < values.capacity() {
            return Ok(());
        }
        debug_assert!(values.len() < max_capacity);
        let capacity = values.capacity().saturating_mul(2).max(4).min(max_capacity);
        let bytes = (capacity - values.capacity())
            .checked_mul(size_of::<U>())
            .ok_or_else(|| {
                exec_datafusion_err!("Join group construction size overflow")
            })?;
        reservation.try_grow(bytes)?;
        if let Err(error) = values.try_reserve_exact(capacity - values.len()) {
            reservation.shrink(bytes);
            return Err(exec_datafusion_err!(
                "Failed to allocate join group buffer: {error}"
            ));
        }
        Ok(())
    }

    /// Whether any key has been promoted from a single row to a group.
    pub(super) fn has_groups(&self) -> bool {
        !self.first_rows.is_empty()
    }

    /// Add a duplicate row; each build row must be added at most once.
    ///
    /// - `group_plus_one`: group ID in [`MatchedGroups`] plus one, or zero until
    ///   the first duplicate.
    /// - `first`: row ID of this key's first occurrence in the build batch.
    /// - `row`: row ID of the current duplicate in the build batch.
    #[inline]
    pub(super) fn add_duplicate(
        &mut self,
        group_plus_one: &mut T,
        first: T,
        row: T,
    ) -> Result<()> {
        Self::reserve_for_push(
            &mut self.pending,
            // Never needs the last slot, but `GroupScratch` does.
            self.num_rows,
            &self.reservation,
        )?;
        if group_plus_one.as_index() == 0 {
            Self::reserve_for_push(
                &mut self.first_rows,
                self.num_rows / 2,
                &self.reservation,
            )?;
            self.first_rows.push(first);
            *group_plus_one = T::from_index(self.first_rows.len());
        }
        self.pending.push((*group_plus_one, row));
        Ok(())
    }

    /// Pack the collected rows into contiguous [`MatchedGroups`].
    pub(super) fn finish(
        self,
        reservation: &MemoryReservation,
    ) -> Result<MatchedGroups<T>> {
        let num_groups = self.first_rows.len();
        if num_groups == 0 {
            return Ok(MatchedGroups {
                offsets: vec![],
                rows: vec![],
                scratch: None,
            });
        }
        let num_rows = self.pending.len() + num_groups;
        reservation.try_grow((num_groups + 1 + num_rows) * size_of::<T>())?;
        let mut offsets = vec![T::default(); num_groups + 1];
        let mut rows = vec![T::default(); num_rows];
        // Counts and write positions are at most the build row count, which
        // fits `T` (see `IndexWidth`), so `usize_as` does not truncate.
        for (group_plus_one, _) in &self.pending {
            let count = &mut offsets[group_plus_one.as_index()];
            *count = T::usize_as(count.as_index() + 1);
        }
        // Turn each count into the group's write position, after its first row.
        let mut start = 0;
        for (slot, &first) in offsets[1..].iter_mut().zip(&self.first_rows) {
            let group_rows = slot.as_index() + 1;
            rows[start] = first;
            *slot = T::usize_as(start + 1);
            start += group_rows;
        }
        // The last write leaves each position at its group's exclusive end.
        for &(group_plus_one, row) in &self.pending {
            let position = &mut offsets[group_plus_one.as_index()];
            rows[position.as_index()] = row;
            *position = T::usize_as(position.as_index() + 1);
        }
        let first_rows_bytes = self.first_rows.capacity() * size_of::<T>();
        drop(self.first_rows);
        self.reservation.shrink(first_rows_bytes);
        Ok(MatchedGroups {
            offsets,
            rows,
            scratch: Some((self.pending, self.reservation)),
        })
    }
}

/// Successful key lookups, in original probe order.
///
/// Each entry identifies one build row or a group of equal-key build rows.
/// Missing keys occupy no entries; a repeated probe key has its own entry.
///
/// - `probe_indices`: original positions in the probe batch, strictly increasing.
/// - `row_or_start`: build-row IDs or cached starts in the index's group rows.
/// - `group_ends`: cached exclusive ends, aligned with `probe_indices`.
///   Zero marks a singleton; a real group's end is always positive, even when
///   its start is zero. Absent when no returned match is a group.
///
/// For build keys `[A, B, A]` and probe keys `[X, B, A, X, A]`:
///
/// ```text
/// probe_indices: [1, 2, 4]
/// row_or_start: [1, 0, 0]
/// group_ends: [0, 2, 2]
/// group rows in the index: [0, 2]
/// ```
///
/// Key equality is already verified. Residual ON predicates are evaluated after
/// expansion and may reject some or all members of a group. The original probe
/// batch remains with the join processor so outer joins can emit missing rows.
/// The per-lookup buffers are bounded by one probe batch and are not charged to
/// the memory pool; see [`MemoryPool`](datafusion_execution::memory_pool::MemoryPool).
#[derive(Debug)]
pub(crate) struct MatchHandles<T: RowId> {
    probe_indices: ScalarBuffer<u32>,
    row_or_start: ScalarBuffer<T>,
    group_ends: Option<ScalarBuffer<T>>,
}

impl<T: RowId> MatchHandles<T> {
    /// Resolve each input row, retaining only successful lookups.
    #[inline]
    pub(super) fn from_lookup(
        len: usize,
        groups: &MatchedGroups<T>,
        mut lookup: impl FnMut(usize) -> Option<MatchHandle<T>>,
    ) -> Self {
        let mut handles = HandleBuilder::new(len, groups);
        for row in 0..len {
            if let Some(handle) = lookup(row) {
                handles.push(row as u32, handle);
            }
        }
        handles.finish()
    }

    /// Resolve singleton keys without group-range bookkeeping.
    #[inline]
    pub(super) fn from_singleton_lookup(
        len: usize,
        mut lookup: impl FnMut(usize) -> Option<T>,
    ) -> Self {
        let mut ids = Vec::with_capacity(len);
        let mut probe_indices = Vec::with_capacity(len);
        for row in 0..len {
            if let Some(id) = lookup(row) {
                ids.push(id);
                probe_indices.push(row as u32);
            }
        }
        Self::from_singletons(ids, probe_indices)
    }

    pub(super) fn from_singletons(ids: Vec<T>, probe_indices: Vec<u32>) -> Self {
        debug_assert_eq!(ids.len(), probe_indices.len());
        Self {
            probe_indices: probe_indices.into(),
            row_or_start: ids.into(),
            group_ends: None,
        }
    }

    /// Wrap already-resolved build row IDs/group starts and their probe indices.
    /// Exclusive ends must align with those buffers, with zero for singletons.
    /// Use `None` when no group matched.
    #[inline]
    pub(super) fn from_parts(
        row_or_start: Vec<T>,
        probe_indices: Vec<u32>,
        group_ends: Option<Vec<T>>,
    ) -> Self {
        debug_assert_eq!(row_or_start.len(), probe_indices.len());
        let group_ends = group_ends.map(|ends| {
            debug_assert_eq!(ends.len(), row_or_start.len());
            ends.into()
        });
        Self {
            probe_indices: probe_indices.into(),
            row_or_start: row_or_start.into(),
            group_ends,
        }
    }

    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.row_or_start.len()
    }

    #[inline]
    pub(crate) fn row_or_start(&self) -> &ScalarBuffer<T> {
        &self.row_or_start
    }

    #[inline]
    pub(crate) fn probe_indices(&self) -> &ScalarBuffer<u32> {
        &self.probe_indices
    }

    #[inline]
    pub(crate) fn has_groups(&self) -> bool {
        self.group_ends.is_some()
    }

    /// Exclusive ends, aligned with [`Self::row_or_start`]; zero marks a singleton.
    /// Absent for singleton-only results. See [`MatchHandles`] for an example.
    #[inline]
    pub(crate) fn group_ends(&self) -> Option<&ScalarBuffer<T>> {
        self.group_ends.as_ref()
    }
}

/// Dispatch the lookup ID width once per output chunk.
#[derive(Debug)]
pub(crate) enum LookupResult {
    U32(MatchHandles<u32>),
    U64(MatchHandles<u64>),
}

impl LookupResult {
    pub(crate) fn len(&self) -> usize {
        match self {
            Self::U32(handles) => handles.len(),
            Self::U64(handles) => handles.len(),
        }
    }
}

/// Borrowed row IDs from all groups in [`MatchedGroups`], in original build order
/// within each group.
///
/// See [`JoinHashIndex`](super::directory::JoinHashIndex) for the design overview.
pub(crate) enum GroupRows<'a> {
    U32(&'a [u32]),
    U64(&'a [u64]),
}

pub(super) fn bitmap_bytes(len: usize) -> usize {
    // Arrow rounds a bitmap allocation to 64 bytes.
    len.div_ceil(512).saturating_mul(64)
}

/// Resolve handles as they arrive; general-key lookup may replace or reject
/// candidates after checking actual keys. See [`MatchHandles`] for the layout.
pub(super) struct HandleBuilder<'a, T: RowId> {
    storage: &'a MatchedGroups<T>,
    row_or_start: Vec<T>,
    probe_indices: Vec<u32>,
    // Allocated on the first group, aligned with row_or_start.
    group_ends: Option<Vec<T>>,
    // Tracks surviving groups so finish need not scan the ends.
    group_count: usize,
    capacity: usize,
}

impl<'a, T: RowId> HandleBuilder<'a, T> {
    #[inline]
    pub(super) fn new(capacity: usize, storage: &'a MatchedGroups<T>) -> Self {
        Self {
            storage,
            row_or_start: Vec::with_capacity(capacity),
            probe_indices: Vec::with_capacity(capacity),
            group_ends: None,
            group_count: 0,
            capacity,
        }
    }

    #[inline]
    fn ensure_group_ends(&mut self) {
        if self.group_ends.is_none() {
            let mut ends = Vec::with_capacity(self.capacity);
            ends.resize(self.row_or_start.len(), T::default());
            self.group_ends = Some(ends);
        }
    }

    #[inline]
    pub(super) fn push(&mut self, probe_index: u32, handle: MatchHandle<T>) {
        let (row_or_start, end) = match handle {
            MatchHandle::One(row) => (row, T::default()),
            MatchHandle::Group(group) => {
                let group = group.as_index();
                self.ensure_group_ends();
                self.group_count += 1;
                (self.storage.offsets[group], self.storage.offsets[group + 1])
            }
        };
        self.row_or_start.push(row_or_start);
        self.probe_indices.push(probe_index);
        if let Some(ends) = &mut self.group_ends {
            ends.push(end);
        }
    }

    #[inline]
    pub(super) fn set(&mut self, position: usize, handle: MatchHandle<T>) {
        let (row_or_start, end) = match handle {
            MatchHandle::One(row) => (row, T::default()),
            MatchHandle::Group(group) => {
                let group = group.as_index();
                self.ensure_group_ends();
                (self.storage.offsets[group], self.storage.offsets[group + 1])
            }
        };
        self.row_or_start[position] = row_or_start;
        if let Some(ends) = &mut self.group_ends {
            self.group_count -= usize::from(ends[position].as_index() != 0);
            self.group_count += usize::from(end.as_index() != 0);
            ends[position] = end;
        }
    }

    /// Remove rejected hash candidates without changing successful row order.
    pub(super) fn retain(&mut self, keep: &[bool]) {
        debug_assert_eq!(self.row_or_start.len(), keep.len());
        let mut matched = 0;
        let mut group_count = 0;
        for (position, &keep) in keep.iter().enumerate() {
            if keep {
                self.row_or_start[matched] = self.row_or_start[position];
                self.probe_indices[matched] = self.probe_indices[position];
                if let Some(ends) = &mut self.group_ends {
                    ends[matched] = ends[position];
                    group_count += usize::from(ends[matched].as_index() != 0);
                }
                matched += 1;
            }
        }
        self.row_or_start.truncate(matched);
        self.probe_indices.truncate(matched);
        if let Some(ends) = &mut self.group_ends {
            ends.truncate(matched);
        }
        self.group_count = group_count;
    }

    #[inline]
    pub(super) fn finish(self) -> MatchHandles<T> {
        let group_ends = if self.group_count == 0 {
            None
        } else {
            self.group_ends
        };
        MatchHandles::from_parts(self.row_or_start, self.probe_indices, group_ends)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion_execution::memory_pool::{
        MemoryConsumer, MemoryPool, UnboundedMemoryPool,
    };

    use super::*;

    #[test]
    fn scratch_has_room_for_every_grouped_row() {
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let reservation = MemoryConsumer::new("test").register(&pool);
        let mut builder = MatchedGroupsBuilder::<u32>::new(100, &reservation);
        let mut group_plus_one = 0;
        for row in 1..100 {
            builder.add_duplicate(&mut group_plus_one, 0, row).unwrap();
        }
        let groups = builder.finish(&reservation).unwrap();
        let (memory, _) = groups.scratch.unwrap();
        assert!(memory.capacity() >= groups.rows.len());
    }
}
