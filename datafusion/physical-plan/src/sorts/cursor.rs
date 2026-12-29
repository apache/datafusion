// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::cmp::Ordering;
use std::fmt::Debug;
use std::sync::Arc;

use arrow::array::{
    Array, ArrowPrimitiveType, GenericByteArray, GenericByteViewArray, OffsetSizeTrait,
    PrimitiveArray, StringViewArray, types::ByteArrayType,
};
use arrow::buffer::{Buffer, OffsetBuffer, ScalarBuffer};
use arrow::compute::SortOptions;
use arrow::datatypes::ArrowNativeTypeOp;
use arrow::row::{OwnedRow, Rows};
use datafusion_execution::memory_pool::MemoryReservation;

/// A comparable collection of values for use with [`Cursor`]
///
/// This is a trait as there are several specialized implementations, such as for
/// single columns or for normalized multi column keys ([`Rows`])
pub trait CursorValues: Debug + Sync + Send {
    /// An owned copy of a single value, decoupled from any buffer that this
    /// `CursorValues` holds (e.g. a shared `Buffer`/`Rows`).
    type SingleRowValue: Send + Sync + Unpin;

    fn len(&self) -> usize;

    /// Returns true if `l[l_idx] == r[r_idx]`
    fn eq(l: &Self, l_idx: usize, r: &Self, r_idx: usize) -> bool;

    /// Returns true if `row[idx] == row[idx - 1]`
    /// Given `idx` should be greater than 0
    fn eq_to_previous(cursor: &Self, idx: usize) -> bool;

    /// Returns comparison of `l[l_idx]` and `r[r_idx]`
    fn compare(l: &Self, l_idx: usize, r: &Self, r_idx: usize) -> Ordering;

    /// Extract an owned copy of the value at `idx`.
    fn get_value(&self, idx: usize) -> Self::SingleRowValue;

    /// Returns true if `l[l_idx] == r`, where `r` was previously extracted
    /// via [`Self::get_value`].
    fn eq_to_single_row_value(l: &Self, l_idx: usize, r: &Self::SingleRowValue) -> bool;

    /// Notifies the values that the owning [`Cursor`] moved to `offset` (always
    /// `< len()`), so caching implementations can refresh the value(s) read by
    /// the hot comparisons. Default no-op (e.g. byte/row cursors don't benefit).
    #[inline]
    fn set_offset(&mut self, offset: usize) {
        let _ = offset;
    }
}

/// A comparable cursor, used by sort operations
///
/// A `Cursor` is a pointer into a collection of rows, stored in
/// [`CursorValues`]
///
/// ```text
///
/// ┌───────────────────────┐
/// │                       │           ┌──────────────────────┐
/// │ ┌─────────┐ ┌─────┐   │    ─ ─ ─ ─│      Cursor<T>       │
/// │ │    1    │ │  A  │   │   │       └──────────────────────┘
/// │ ├─────────┤ ├─────┤   │
/// │ │    2    │ │  A  │◀─ ┼ ─ ┘          Cursor<T> tracks an
/// │ └─────────┘ └─────┘   │                offset within a
/// │     ...       ...     │                  CursorValues
/// │                       │
/// │ ┌─────────┐ ┌─────┐   │
/// │ │    3    │ │  E  │   │
/// │ └─────────┘ └─────┘   │
/// │                       │
/// │     CursorValues      │
/// └───────────────────────┘
/// ```
///
/// Store logical rows using one of several  formats, with specialized
/// implementations depending on the column types
#[derive(Debug)]
pub struct Cursor<T: CursorValues> {
    offset: usize,
    values: T,
}

impl<T: CursorValues> Cursor<T> {
    /// Create a [`Cursor`] from the given [`CursorValues`]
    pub fn new(values: T) -> Self {
        Self { offset: 0, values }
    }

    /// Returns true if there are no more rows in this cursor
    #[inline]
    pub fn is_finished(&self) -> bool {
        self.offset == self.values.len()
    }

    /// Advance the cursor, returning the previous row index
    #[inline]
    pub fn advance(&mut self) -> usize {
        let t = self.offset;
        self.offset += 1;
        // Refresh the cache for the new position. The guard keeps `set_offset`
        // in bounds; a finished cursor's stale cache is never read (it is taken
        // before the next comparison).
        if self.offset < self.values.len() {
            self.values.set_offset(self.offset);
        }
        t
    }

    pub fn is_eq_to_prev_one(&self, prev_value: Option<&T::SingleRowValue>) -> bool {
        if self.offset > 0 {
            self.is_eq_to_prev_row()
        } else if let Some(prev_value) = prev_value {
            T::eq_to_single_row_value(&self.values, self.offset, prev_value)
        } else {
            false
        }
    }

    /// Extract an owned copy of the last row in this cursor, decoupled from
    /// any buffer the cursor's [`CursorValues`] holds. Used to remember a
    /// partition's last row across a batch boundary without keeping the
    /// whole exhausted batch's memory alive (see [`Self::is_eq_to_prev_one`]).
    pub fn last_value(&self) -> T::SingleRowValue {
        self.values.get_value(self.values.len() - 1)
    }
}

impl<T: CursorValues> PartialEq for Cursor<T> {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        T::eq(&self.values, self.offset, &other.values, other.offset)
    }
}

impl<T: CursorValues> Cursor<T> {
    fn is_eq_to_prev_row(&self) -> bool {
        T::eq_to_previous(&self.values, self.offset)
    }
}

impl<T: CursorValues> Eq for Cursor<T> {}

impl<T: CursorValues> PartialOrd for Cursor<T> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl<T: CursorValues> Ord for Cursor<T> {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        T::compare(&self.values, self.offset, &other.values, other.offset)
    }
}

/// Implements [`CursorValues`] for [`Rows`]
///
/// Used for sorting when there are multiple columns in the sort key.
///
/// Caches `(ptr, len)` for the current row's serialized bytes so the merge hot
/// path compares two `&[u8]` slices directly rather than paying a
/// `Rows::row(idx)` offset lookup for each side of each compare. The pointer
/// is into `rows`'s Arc-owned buffer heap, so it stays valid even when this
/// struct is moved (e.g. written into a `Vec<Option<Cursor<..>>>` slot).
#[derive(Debug)]
pub struct RowValues {
    rows: Arc<Rows>,

    /// Number of rows — snapshot of `rows.num_rows()`. Read on every
    /// `Cursor::is_finished` / `advance` call.
    len: usize,
    /// Cached byte slice pointer for the current row.
    current_ptr: *const u8,
    /// Cached byte length for the current row.
    current_len: usize,

    /// The offset the cache was last refreshed for. Used by
    /// [`CursorValues::compare`] to assert callers only compare at the
    /// current offset (the narrowed contract this impl relies on).
    ///
    /// Gated on `debug_assertions` deliberately, not for tidiness: a plain
    /// `debug_assert_eq!` would compile away on its own, but the field
    /// itself would still widen `Cursor<RowValues>` — the struct the loser
    /// tree shuffles on every comparison — by eight bytes in release. The
    /// cfg keeps the release layout byte-identical.
    #[cfg(debug_assertions)]
    current_offset: usize,

    /// Tracks for the memory used by in the `Rows` of this
    /// cursor. Freed on drop
    _reservation: MemoryReservation,
}

// SAFETY: `current_ptr` points into `rows`'s Arc-owned buffer heap. `Rows`
// is `Send + Sync`; the referenced bytes are read-only after construction.
unsafe impl Send for RowValues {}
unsafe impl Sync for RowValues {}

impl RowValues {
    /// Create a new [`RowValues`] from `rows` and a `reservation`
    /// that tracks its memory. There must be at least one row
    ///
    /// The reservation must cover exactly `rows.size()` bytes, or be empty when
    /// the caller accounts for `rows` elsewhere for its whole lifetime.
    ///
    /// Panics if the reservation is neither of those, or if `rows` is empty.
    pub fn new(rows: Arc<Rows>, reservation: MemoryReservation) -> Self {
        assert!(
            reservation.size() == 0 || reservation.size() == rows.size(),
            "memory reservation mismatch"
        );
        let len = rows.num_rows();
        assert!(len > 0);
        // Seed the cache for row 0. `current_ptr`, `current_len`, and (in
        // debug builds) `current_offset` must always describe the same row;
        // `Cursor::new` starts at offset 0 without calling `set_offset`, so
        // it depends on this constructor having seeded exactly row 0.
        // Extract raw ptr + length while the temporary `Row` is still alive.
        // The pointer is into `rows`'s Arc buffer heap and stays valid.
        let (current_ptr, current_len) = {
            let row = rows.row(0);
            let bytes: &[u8] = row.as_ref();
            (bytes.as_ptr(), bytes.len())
        };
        Self {
            rows,
            len,
            current_ptr,
            current_len,
            #[cfg(debug_assertions)]
            current_offset: 0,
            _reservation: reservation,
        }
    }

    #[inline(always)]
    fn current_slice(&self) -> &[u8] {
        // SAFETY: `set_offset` (or `new` for offset 0) populated `current_ptr`
        // / `current_len` from `rows.row(offset).as_ref()`, and the ptr is
        // into `rows`'s Arc heap that stays alive as long as `self` does.
        unsafe { std::slice::from_raw_parts(self.current_ptr, self.current_len) }
    }
}

/// Note: this implementation deliberately narrows the [`CursorValues`]
/// contract for [`CursorValues::compare`]: it only supports comparing the
/// *current* offsets of `l` and `r` (as [`Cursor::cmp`] does), reading the
/// cached slices instead of the passed indices. Debug builds assert this;
/// callers needing arbitrary-index comparisons must not use `RowValues`.
impl CursorValues for RowValues {
    // Reuse arrow-row's own owned-row type: `Row::owned()` copies just that
    // row's bytes out of the shared `Rows` buffer, with no `RowConverter`
    // needed (unlike building a new single-row `Rows`, which would).
    type SingleRowValue = OwnedRow;

    #[inline]
    fn len(&self) -> usize {
        self.len
    }

    // No inline hint on purpose: for the heavyweight `Rows` byte comparison the
    // compiler's own choice wins — both `#[inline]` and `#[inline(never)]`
    // measurably regress the multi-column merge path.
    fn eq(l: &Self, l_idx: usize, r: &Self, r_idx: usize) -> bool {
        // Arbitrary indices (cross-batch); can't use the cache which only
        // holds the current offset.
        l.rows.row(l_idx) == r.rows.row(r_idx)
    }

    fn eq_to_previous(cursor: &Self, idx: usize) -> bool {
        assert!(idx > 0);
        cursor.rows.row(idx) == cursor.rows.row(idx - 1)
    }

    fn compare(l: &Self, l_idx: usize, r: &Self, r_idx: usize) -> Ordering {
        // Narrowed contract (see impl docs): merge callers always compare at
        // the current offsets, so the cached slices are the requested rows.
        // Debug builds verify the indices match the offsets the cache was
        // refreshed for; zero cost in release.
        //
        // A finished cursor (`offset == len`) has `current_offset == len - 1`
        // because `advance` skips the out-of-bounds `set_offset`; the assert
        // would fire on it, intentionally — a finished cursor's stale cache
        // must never be read, and `Cursor::advance` upholds that one layer up
        // (the previous bounds-only assert rejected the same state).
        #[cfg(debug_assertions)]
        {
            debug_assert_eq!(
                l_idx, l.current_offset,
                "RowValues::compare only supports the current offset"
            );
            debug_assert_eq!(
                r_idx, r.current_offset,
                "RowValues::compare only supports the current offset"
            );
        }
        let _ = (l_idx, r_idx);
        l.current_slice().cmp(r.current_slice())
    }

    #[inline(always)]
    fn set_offset(&mut self, offset: usize) {
        // Refresh the cached byte-slice for the new row. Caller guarantees
        // `offset < len`. `Rows::row(idx).as_ref()` returns `&[u8]` into the
        // Arc-owned buffer heap, so the pointer we stow stays valid after
        // the temporary `Row` drops.
        let (ptr, len) = {
            let row = self.rows.row(offset);
            let bytes: &[u8] = row.as_ref();
            (bytes.as_ptr(), bytes.len())
        };
        self.current_ptr = ptr;
        self.current_len = len;
        #[cfg(debug_assertions)]
        {
            self.current_offset = offset;
        }
    }

    fn get_value(&self, idx: usize) -> OwnedRow {
        self.rows.row(idx).owned()
    }

    fn eq_to_single_row_value(l: &Self, l_idx: usize, r: &OwnedRow) -> bool {
        l.rows.row(l_idx) == r.row()
    }
}

/// An [`Array`] that can be converted into [`CursorValues`]
pub trait CursorArray: Array + 'static {
    type Values: CursorValues;

    fn values(&self) -> Self::Values;
}

impl<T: ArrowPrimitiveType> CursorArray for PrimitiveArray<T>
where
    T::Native: Unpin,
{
    type Values = PrimitiveValues<T::Native>;

    fn values(&self) -> Self::Values {
        PrimitiveValues::new(self.values().clone())
    }
}

/// [`CursorValues`] for a primitive column.
///
/// Caches the value at the current (and previous) offset, refreshed once per
/// [`Cursor::advance`] via [`CursorValues::set_offset`], so the hot loser-tree
/// comparisons read a cached field instead of indexing the buffer each time.
#[derive(Debug)]
pub struct PrimitiveValues<T: ArrowNativeTypeOp> {
    values: ScalarBuffer<T>,
    /// Cached `values[offset]`.
    current: T,
    /// Cached `values[offset - 1]` (read by `eq_to_previous`, only past offset 0).
    previous: T,
    /// Current offset; used only to `debug_assert!` the cache is read in sync.
    offset: usize,
}

impl<T: ArrowNativeTypeOp> PrimitiveValues<T> {
    fn new(values: ScalarBuffer<T>) -> Self {
        // Non-empty in practice; `unwrap_or_default` just avoids a panic.
        let first = values.first().copied().unwrap_or_default();
        Self {
            values,
            current: first,
            previous: first,
            offset: 0,
        }
    }
}

impl<T: ArrowNativeTypeOp + Unpin> CursorValues for PrimitiveValues<T> {
    // Already `Copy`, so no buffer is retained by holding one.
    type SingleRowValue = T;

    #[inline(always)]
    fn len(&self) -> usize {
        self.values.len()
    }

    #[inline(always)]
    fn eq(l: &Self, l_idx: usize, r: &Self, r_idx: usize) -> bool {
        // Arbitrary indices (cross-batch comparison), so index directly.
        l.values[l_idx].is_eq(r.values[r_idx])
    }

    #[inline(always)]
    fn eq_to_previous(cursor: &Self, idx: usize) -> bool {
        assert!(idx > 0);
        debug_assert_eq!(idx, cursor.offset);
        cursor.current.is_eq(cursor.previous)
    }

    #[inline(always)]
    fn compare(l: &Self, l_idx: usize, r: &Self, r_idx: usize) -> Ordering {
        debug_assert_eq!(l_idx, l.offset);
        debug_assert_eq!(r_idx, r.offset);
        l.current.compare(r.current)
    }

    #[inline(always)]
    fn set_offset(&mut self, offset: usize) {
        // The caller (`Cursor::advance`) guarantees `offset < len`; inlined, that
        // guard dominates the index below so its bounds check is elided — the
        // length is checked once per row, not per comparison. The old `current`
        // is `values[offset - 1]`, so it becomes `previous`.
        self.previous = self.current;
        self.current = self.values[offset];
        self.offset = offset;
    }

    #[inline(always)]
    fn get_value(&self, idx: usize) -> T {
        self.values[idx]
    }

    #[inline(always)]
    fn eq_to_single_row_value(l: &Self, l_idx: usize, r: &T) -> bool {
        l.values[l_idx].is_eq(*r)
    }
}

#[derive(Debug)]
pub struct ByteArrayValues<T: OffsetSizeTrait> {
    offsets: OffsetBuffer<T>,
    values: Buffer,
}

impl<T: OffsetSizeTrait> ByteArrayValues<T> {
    #[inline]
    fn value(&self, idx: usize) -> &[u8] {
        assert!(idx < self.len());
        // Safety: offsets are valid and checked bounds above
        unsafe {
            let start = self.offsets.get_unchecked(idx).as_usize();
            let end = self.offsets.get_unchecked(idx + 1).as_usize();
            self.values.get_unchecked(start..end)
        }
    }
}

impl<T: OffsetSizeTrait> CursorValues for ByteArrayValues<T> {
    type SingleRowValue = Box<[u8]>;

    #[inline]
    fn len(&self) -> usize {
        self.offsets.len() - 1
    }

    #[inline]
    fn eq(l: &Self, l_idx: usize, r: &Self, r_idx: usize) -> bool {
        l.value(l_idx) == r.value(r_idx)
    }

    #[inline]
    fn eq_to_previous(cursor: &Self, idx: usize) -> bool {
        assert!(idx > 0);
        cursor.value(idx) == cursor.value(idx - 1)
    }

    #[inline]
    fn compare(l: &Self, l_idx: usize, r: &Self, r_idx: usize) -> Ordering {
        l.value(l_idx).cmp(r.value(r_idx))
    }

    fn get_value(&self, idx: usize) -> Box<[u8]> {
        self.value(idx).into()
    }

    fn eq_to_single_row_value(l: &Self, l_idx: usize, r: &Box<[u8]>) -> bool {
        l.value(l_idx) == r.as_ref()
    }
}

impl<T: ByteArrayType> CursorArray for GenericByteArray<T> {
    type Values = ByteArrayValues<T::Offset>;

    fn values(&self) -> Self::Values {
        ByteArrayValues {
            offsets: self.offsets().clone(),
            values: self.values().clone(),
        }
    }
}

impl CursorArray for StringViewArray {
    type Values = StringViewArray;
    /// Shares the array, since a copy would hold memory that nothing reserves.
    /// Sorted runs put the values of their key in row order instead, see
    /// `ExternalSorter::sort_run`. Without values longer than 12 bytes, `gc`
    /// drops the data buffers without copying, so the views compare inline.
    fn values(&self) -> Self {
        if self.data_buffers().is_empty() || self.total_buffer_bytes_used() > 0 {
            self.clone()
        } else {
            self.gc()
        }
    }
}

impl CursorValues for StringViewArray {
    type SingleRowValue = Box<[u8]>;

    fn len(&self) -> usize {
        self.views().len()
    }

    #[inline(always)]
    fn eq(l: &Self, l_idx: usize, r: &Self, r_idx: usize) -> bool {
        // SAFETY: Both l_idx and r_idx are guaranteed to be within bounds,
        // and any null-checks are handled in the outer layers.
        // Fast path: Compare the lengths before full byte comparison.
        let l_view = unsafe { l.views().get_unchecked(l_idx) };
        let r_view = unsafe { r.views().get_unchecked(r_idx) };

        if l.data_buffers().is_empty() && r.data_buffers().is_empty() {
            return l_view == r_view;
        }

        let l_len = *l_view as u32;
        let r_len = *r_view as u32;
        if l_len != r_len {
            return false;
        }

        unsafe { GenericByteViewArray::compare_unchecked(l, l_idx, r, r_idx).is_eq() }
    }

    #[inline(always)]
    fn eq_to_previous(cursor: &Self, idx: usize) -> bool {
        // SAFETY: The caller guarantees that idx > 0 and the indices are valid.
        // Already checked it in is_eq_to_prev_one function
        // Fast path: Compare the lengths of the current and previous views.
        let l_view = unsafe { cursor.views().get_unchecked(idx) };
        let r_view = unsafe { cursor.views().get_unchecked(idx - 1) };
        if cursor.data_buffers().is_empty() {
            return l_view == r_view;
        }

        let l_len = *l_view as u32;
        let r_len = *r_view as u32;

        if l_len != r_len {
            return false;
        }

        unsafe {
            GenericByteViewArray::compare_unchecked(cursor, idx, cursor, idx - 1).is_eq()
        }
    }

    #[inline(always)]
    fn compare(l: &Self, l_idx: usize, r: &Self, r_idx: usize) -> Ordering {
        // SAFETY: Prior assertions guarantee that l_idx and r_idx are valid indices.
        // Null-checks are assumed to have been handled in the wrapper (e.g., ArrayValues).
        // And the bound is checked in is_finished, it is safe to call get_unchecked
        if l.data_buffers().is_empty() && r.data_buffers().is_empty() {
            let l_view = unsafe { l.views().get_unchecked(l_idx) };
            let r_view = unsafe { r.views().get_unchecked(r_idx) };
            return StringViewArray::inline_key_fast(*l_view)
                .cmp(&StringViewArray::inline_key_fast(*r_view));
        }

        unsafe { GenericByteViewArray::compare_unchecked(l, l_idx, r, r_idx) }
    }

    fn get_value(&self, idx: usize) -> Box<[u8]> {
        self.value(idx).as_bytes().into()
    }

    fn eq_to_single_row_value(l: &Self, l_idx: usize, r: &Box<[u8]>) -> bool {
        l.value(l_idx).as_bytes() == r.as_ref()
    }
}

/// A collection of sorted, nullable [`CursorValues`]
///
/// Note: comparing cursors with different `SortOptions` will yield an arbitrary ordering
#[derive(Debug)]
pub struct ArrayValues<T: CursorValues> {
    values: T,
    // If nulls first, the first non-null index
    // Otherwise, the first null index
    null_threshold: usize,
    options: SortOptions,
    /// `true` when this array has at least one null. When `false`, the hot
    /// `compare` / `eq` paths skip the two `is_null(idx)` checks entirely
    /// (sort keys are usually null-free, so this branch is common).
    has_nulls: bool,
}

impl<T: CursorValues> ArrayValues<T> {
    /// Create a new [`ArrayValues`] from the provided `values` sorted according
    /// to `options`.
    ///
    /// Panics if the array is empty
    pub fn new<A: CursorArray<Values = T>>(options: SortOptions, array: &A) -> Self {
        assert!(array.len() > 0, "Empty array passed to FieldCursor");
        let null_count = array.null_count();
        let null_threshold = match options.nulls_first {
            true => null_count,
            false => array.len() - null_count,
        };

        Self {
            values: array.values(),
            null_threshold,
            options,
            has_nulls: null_count > 0,
        }
    }

    #[inline(always)]
    fn is_null(&self, idx: usize) -> bool {
        (idx < self.null_threshold) == self.options.nulls_first
    }
}

impl<T: CursorValues> CursorValues for ArrayValues<T> {
    // `None` represents a null value.
    type SingleRowValue = Option<T::SingleRowValue>;

    #[inline(always)]
    fn len(&self) -> usize {
        self.values.len()
    }

    #[inline(always)]
    fn eq(l: &Self, l_idx: usize, r: &Self, r_idx: usize) -> bool {
        // Fast path: neither array has nulls, so the match below would take
        // the (false, false) arm every time.
        if !l.has_nulls && !r.has_nulls {
            return T::eq(&l.values, l_idx, &r.values, r_idx);
        }
        match (l.is_null(l_idx), r.is_null(r_idx)) {
            (true, true) => true,
            (false, false) => T::eq(&l.values, l_idx, &r.values, r_idx),
            _ => false,
        }
    }

    #[inline(always)]
    fn eq_to_previous(cursor: &Self, idx: usize) -> bool {
        assert!(idx > 0);
        if !cursor.has_nulls {
            return T::eq_to_previous(&cursor.values, idx);
        }
        match (cursor.is_null(idx), cursor.is_null(idx - 1)) {
            (true, true) => true,
            // Delegate to inner `eq_to_previous` so a caching cursor can answer
            // without indexing.
            (false, false) => T::eq_to_previous(&cursor.values, idx),
            _ => false,
        }
    }

    #[inline(always)]
    fn compare(l: &Self, l_idx: usize, r: &Self, r_idx: usize) -> Ordering {
        // Fast path: neither array has nulls, so skip both is_null checks.
        if !l.has_nulls && !r.has_nulls {
            return match l.options.descending {
                true => T::compare(&r.values, r_idx, &l.values, l_idx),
                false => T::compare(&l.values, l_idx, &r.values, r_idx),
            };
        }
        match (l.is_null(l_idx), r.is_null(r_idx)) {
            (true, true) => Ordering::Equal,
            (true, false) => match l.options.nulls_first {
                true => Ordering::Less,
                false => Ordering::Greater,
            },
            (false, true) => match l.options.nulls_first {
                true => Ordering::Greater,
                false => Ordering::Less,
            },
            (false, false) => match l.options.descending {
                true => T::compare(&r.values, r_idx, &l.values, l_idx),
                false => T::compare(&l.values, l_idx, &r.values, r_idx),
            },
        }
    }

    #[inline(always)]
    fn set_offset(&mut self, offset: usize) {
        // Forward to the wrapped values (e.g. caching `PrimitiveValues`).
        self.values.set_offset(offset);
    }

    #[inline(always)]
    fn get_value(&self, idx: usize) -> Option<T::SingleRowValue> {
        if self.is_null(idx) {
            None
        } else {
            Some(T::get_value(&self.values, idx))
        }
    }

    #[inline(always)]
    fn eq_to_single_row_value(
        l: &Self,
        l_idx: usize,
        r: &Option<T::SingleRowValue>,
    ) -> bool {
        match (l.is_null(l_idx), r) {
            (true, None) => true,
            (false, Some(r)) => T::eq_to_single_row_value(&l.values, l_idx, r),
            _ => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use datafusion_execution::memory_pool::{
        GreedyMemoryPool, MemoryConsumer, MemoryPool,
    };

    use super::*;

    fn new_primitive(
        options: SortOptions,
        values: ScalarBuffer<i32>,
        null_count: usize,
    ) -> Cursor<ArrayValues<PrimitiveValues<i32>>> {
        let null_threshold = match options.nulls_first {
            true => null_count,
            false => values.len() - null_count,
        };

        let values = ArrayValues {
            values: PrimitiveValues::new(values),
            null_threshold,
            options,
            has_nulls: null_count > 0,
        };

        Cursor::new(values)
    }

    /// Builds a `RowValues` cursor from a single string column, so tests can
    /// drive the multi-column `Rows` path with concrete data.
    fn new_row_values(strings: &[&str]) -> Cursor<RowValues> {
        use arrow::array::{ArrayRef, StringArray};
        use arrow::datatypes::DataType;
        use arrow::row::{RowConverter, SortField};

        let array: ArrayRef = Arc::new(StringArray::from(strings.to_vec()));
        let converter = RowConverter::new(vec![SortField::new(DataType::Utf8)]).unwrap();
        let rows = converter.convert_columns(&[array]).unwrap();

        let memory_pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1_000_000));
        let consumer = MemoryConsumer::new("test");
        let reservation = consumer.register(&memory_pool);
        reservation.grow(rows.size());

        Cursor::new(RowValues::new(Arc::new(rows), reservation))
    }

    /// The `(current_ptr, current_len)` cache refreshed on `advance` must yield
    /// exactly the same ordering as indexing the underlying `Rows` per compare.
    /// Drives the cache across every offset of a multi-row batch.
    #[test]
    fn test_row_values_cache_matches_rows_index() {
        // Deliberately unsorted so the comparisons exercise <, >, and ==.
        let a = new_row_values(&["banana", "apple", "cherry", "apple"]);
        let b = new_row_values(&["apricot", "apple", "blueberry", "date"]);

        // Reference comparison straight off the arrow `Rows`, no cache.
        let expected: Vec<Ordering> = (0..4)
            .map(|i| a.values.rows.row(i).cmp(&b.values.rows.row(i)))
            .collect();

        let mut a = a;
        let mut b = b;
        let mut got = Vec::with_capacity(4);
        for _ in 0..4 {
            got.push(a.cmp(&b));
            a.advance();
            b.advance();
        }
        assert_eq!(got, expected);

        // "apple" appears at index 1 in both and index 3 in `a`: the cross-batch
        // `eq` path (arbitrary indices, bypasses the cache) must still hold.
        assert!(RowValues::eq(&a.values, 1, &b.values, 1));
        assert!(RowValues::eq(&a.values, 3, &b.values, 1));
        assert!(!RowValues::eq(&a.values, 0, &b.values, 0));
    }

    /// A single-row `Rows` batch: `new` caches row 0 up front, and it must not
    /// index past the end.
    #[test]
    fn test_row_values_single_row_batch() {
        let cursor = new_row_values(&["solo"]);
        assert_eq!(cursor.values.len(), 1);
        assert!(!cursor.is_finished());
    }

    /// Debug builds must reject callers passing indices other than the current
    /// offset — the narrowed contract `RowValues::compare` relies on.
    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "only supports the current offset")]
    fn test_row_values_compare_rejects_non_current_offset() {
        let a = new_row_values(&["a", "b"]);
        let b = new_row_values(&["a", "b"]);
        // Both cursors are at offset 0; index 1 is in bounds but stale.
        RowValues::compare(&a.values, 1, &b.values, 1);
    }

    #[test]
    fn test_primitive_nulls_first() {
        let options = SortOptions {
            descending: false,
            nulls_first: true,
        };

        let buffer = ScalarBuffer::from(vec![i32::MAX, 1, 2, 3]);
        let mut a = new_primitive(options, buffer, 1);
        let buffer = ScalarBuffer::from(vec![1, 2, -2, -1, 1, 9]);
        let mut b = new_primitive(options, buffer, 2);

        // NULL == NULL
        assert_eq!(a.cmp(&b), Ordering::Equal);
        assert_eq!(a, b);

        // NULL == NULL
        b.advance();
        assert_eq!(a.cmp(&b), Ordering::Equal);
        assert_eq!(a, b);

        // NULL < -2
        b.advance();
        assert_eq!(a.cmp(&b), Ordering::Less);

        // 1 > -2
        a.advance();
        assert_eq!(a.cmp(&b), Ordering::Greater);

        // 1 > -1
        b.advance();
        assert_eq!(a.cmp(&b), Ordering::Greater);

        // 1 == 1
        b.advance();
        assert_eq!(a.cmp(&b), Ordering::Equal);
        assert_eq!(a, b);

        // 9 > 1
        b.advance();
        assert_eq!(a.cmp(&b), Ordering::Less);

        // 9 > 2
        a.advance();
        assert_eq!(a.cmp(&b), Ordering::Less);

        let options = SortOptions {
            descending: false,
            nulls_first: false,
        };

        let buffer = ScalarBuffer::from(vec![0, 1, i32::MIN, i32::MAX]);
        let mut a = new_primitive(options, buffer, 2);
        let buffer = ScalarBuffer::from(vec![-1, i32::MAX, i32::MIN]);
        let mut b = new_primitive(options, buffer, 2);

        // 0 > -1
        assert_eq!(a.cmp(&b), Ordering::Greater);

        // 0 < NULL
        b.advance();
        assert_eq!(a.cmp(&b), Ordering::Less);

        // 1 < NULL
        a.advance();
        assert_eq!(a.cmp(&b), Ordering::Less);

        // NULL = NULL
        a.advance();
        assert_eq!(a.cmp(&b), Ordering::Equal);
        assert_eq!(a, b);

        let options = SortOptions {
            descending: true,
            nulls_first: false,
        };

        let buffer = ScalarBuffer::from(vec![6, 1, i32::MIN, i32::MAX]);
        let mut a = new_primitive(options, buffer, 3);
        let buffer = ScalarBuffer::from(vec![67, -3, i32::MAX, i32::MIN]);
        let mut b = new_primitive(options, buffer, 2);

        // 6 > 67
        assert_eq!(a.cmp(&b), Ordering::Greater);

        // 6 < -3
        b.advance();
        assert_eq!(a.cmp(&b), Ordering::Less);

        // 6 < NULL
        b.advance();
        assert_eq!(a.cmp(&b), Ordering::Less);

        // 6 < NULL
        b.advance();
        assert_eq!(a.cmp(&b), Ordering::Less);

        // NULL == NULL
        a.advance();
        assert_eq!(a.cmp(&b), Ordering::Equal);
        assert_eq!(a, b);

        let options = SortOptions {
            descending: true,
            nulls_first: true,
        };

        let buffer = ScalarBuffer::from(vec![i32::MIN, i32::MAX, 6, 3]);
        let mut a = new_primitive(options, buffer, 2);
        let buffer = ScalarBuffer::from(vec![i32::MAX, 4546, -3]);
        let mut b = new_primitive(options, buffer, 1);

        // NULL == NULL
        assert_eq!(a.cmp(&b), Ordering::Equal);
        assert_eq!(a, b);

        // NULL == NULL
        a.advance();
        assert_eq!(a.cmp(&b), Ordering::Equal);
        assert_eq!(a, b);

        // NULL < 4546
        b.advance();
        assert_eq!(a.cmp(&b), Ordering::Less);

        // 6 > 4546
        a.advance();
        assert_eq!(a.cmp(&b), Ordering::Greater);

        // 6 < -3
        b.advance();
        assert_eq!(a.cmp(&b), Ordering::Less);
    }

    /// Builds a cursor over `values` positioned at `idx`.
    ///
    /// With `with_null`, the array carries one extra null in the slot where
    /// `options` sorts nulls, so `ArrayValues` takes its null-aware path while
    /// every value the test touches stays non-null. Both variants therefore
    /// hold the same logical value at `idx`, which is what lets the two paths
    /// be compared directly.
    fn new_primitive_at(
        options: SortOptions,
        values: &[i32],
        with_null: bool,
        idx: usize,
    ) -> Cursor<ArrayValues<PrimitiveValues<i32>>> {
        let (buffer, shift, null_count) = match (with_null, options.nulls_first) {
            (false, _) => (values.to_vec(), 0, 0),
            (true, true) => ([&[0i32][..], values].concat(), 1, 1),
            (true, false) => ([values, &[0i32][..]].concat(), 0, 1),
        };

        let mut cursor = new_primitive(options, ScalarBuffer::from(buffer), null_count);
        for _ in 0..idx + shift {
            cursor.advance();
        }
        cursor
    }

    /// Every `ArrayValues` method carrying a `has_nulls` fast path must answer
    /// exactly as the null-aware path does on the same values, for both sort
    /// directions and both null placements.
    #[test]
    fn test_array_values_has_nulls_fast_path_agrees_with_slow_path() {
        // Repeated values so `eq` / `eq_to_previous` see ties as well as
        // differences; `i32::MAX` catches a compare that overflows.
        let values = [1i32, 2, 2, 5, i32::MAX];

        for descending in [false, true] {
            for nulls_first in [false, true] {
                let options = SortOptions {
                    descending,
                    nulls_first,
                };

                for i in 0..values.len() {
                    for j in 0..values.len() {
                        let fast_l = new_primitive_at(options, &values, false, i);
                        let fast_r = new_primitive_at(options, &values, false, j);
                        let slow_l = new_primitive_at(options, &values, true, i);
                        let slow_r = new_primitive_at(options, &values, true, j);

                        assert!(!fast_l.values.has_nulls && !fast_r.values.has_nulls);
                        assert!(slow_l.values.has_nulls && slow_r.values.has_nulls);

                        assert_eq!(
                            fast_l.cmp(&fast_r),
                            slow_l.cmp(&slow_r),
                            "compare({i}, {j}) disagreed for {options:?}"
                        );
                        assert_eq!(
                            fast_l == fast_r,
                            slow_l == slow_r,
                            "eq({i}, {j}) disagreed for {options:?}"
                        );
                    }

                    if i > 0 {
                        let fast = new_primitive_at(options, &values, false, i);
                        let slow = new_primitive_at(options, &values, true, i);
                        assert_eq!(
                            fast.is_eq_to_prev_row(),
                            slow.is_eq_to_prev_row(),
                            "eq_to_previous({i}) disagreed for {options:?}"
                        );
                    }
                }
            }
        }
    }

    /// `Utf8View` cursors share the key's buffers. Without values longer than
    /// 12 bytes they drop the data buffers, so the views compare inline.
    #[test]
    fn test_string_view_values_share_buffers() {
        let array =
            StringViewArray::from_iter_values(["short", "longer than twelve bytes"]);
        let values = CursorArray::values(&array);
        assert_eq!(values.views().as_ptr(), array.views().as_ptr());
        assert_eq!(
            values.data_buffers()[0].as_ptr(),
            array.data_buffers()[0].as_ptr()
        );
        let inline = array.slice(0, 1);
        let values = CursorArray::values(&inline);
        assert_eq!(values.views().as_ptr(), inline.views().as_ptr());
        assert!(values.data_buffers().is_empty());
    }
}
