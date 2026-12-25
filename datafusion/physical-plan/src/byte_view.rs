// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Rewriting the data buffer list of `Utf8View` / `BinaryView` arrays without
//! copying bytes, shared by spilling, `BoundedWindowAggExec`, hash join `IN`
//! list pushdown and the hash join build.

use std::sync::Arc;

use arrow::array::{Array, GenericByteViewArray, NullBufferBuilder};
use arrow::buffer::{Buffer, ScalarBuffer};
use arrow::datatypes::ByteViewType;
use arrow_data::{ByteView, MAX_INLINE_VIEW_LEN};
use datafusion_common::HashMap;

/// The data buffers the views of an array reference, each once, in order of
/// first reference, and the new index of every referenced entry. Entries are
/// the same buffer when they have the same pointer and length. It holds the
/// array it scanned, so the remap can only be applied to that array.
pub(crate) struct ReferencedBuffers<'a, T: ByteViewType> {
    array: &'a GenericByteViewArray<T>,
    remap: Vec<u32>,
    kept: Vec<Buffer>,
}

impl<'a, T: ByteViewType> ReferencedBuffers<'a, T> {
    /// Scans the views of `array`; reads no values.
    pub(crate) fn of(array: &'a GenericByteViewArray<T>) -> Self {
        let mut kept = KeptBuffers::default();
        let remap = kept.remap(array);
        Self {
            array,
            remap,
            kept: kept.buffers,
        }
    }

    /// The referenced buffers.
    pub(crate) fn kept(&self) -> &[Buffer] {
        &self.kept
    }

    /// Whether the array scanned already references every entry it lists and
    /// lists no buffer twice, so [`Self::apply`] would drop no entry.
    pub(crate) fn is_unchanged(&self) -> bool {
        self.kept.len() == self.remap.len()
    }

    /// The array scanned, listing only the kept buffers. No bytes are
    /// copied: the kept entries are the original `Buffer`s and only the views
    /// are rewritten. Null views may point at a dropped entry, so they are
    /// zeroed.
    pub(crate) fn apply(self) -> GenericByteViewArray<T> {
        let Self { array, remap, kept } = self;
        let views: Vec<u128> = array
            .views()
            .iter()
            .enumerate()
            .map(|(index, raw)| remapped_view(array, index, raw, |entry| remap[entry]))
            .collect();
        let views = ScalarBuffer::from(views);
        let buffers: Arc<[Buffer]> = kept.into();

        #[cfg(debug_assertions)]
        T::validate(&views, &buffers).expect("remapped views stay valid");

        // SAFETY: every non-null, non-inline view keeps its offset and length
        // and points at an entry of `buffers` that holds the same bytes as the
        // entry it pointed at in `array` (same pointer and length); inline
        // views are unchanged, and null views are either unchanged inline views
        // or zeroed (inline empty views). The null buffer is the array's own,
        // of the same length as the views.
        unsafe {
            GenericByteViewArray::new_unchecked(views, buffers, array.nulls().cloned())
        }
    }
}

/// The buffers kept so far, each once, in the order they were first kept.
#[derive(Default)]
struct KeptBuffers {
    buffers: Vec<Buffer>,
    first_index: HashMap<(*const u8, usize), u32>,
}

impl KeptBuffers {
    const UNREFERENCED: u32 = u32::MAX;

    /// The new index of entry `entry` of `buffers`. The buffer is kept the
    /// first time it is asked for. `remap` holds the new indexes found so far
    /// for `buffers`, [`Self::UNREFERENCED`] otherwise.
    fn new_index(&mut self, buffers: &[Buffer], remap: &mut [u32], entry: usize) -> u32 {
        if remap[entry] == Self::UNREFERENCED {
            let buffer = &buffers[entry];
            remap[entry] = *self
                .first_index
                .entry((buffer.as_ptr(), buffer.len()))
                .or_insert_with(|| {
                    self.buffers.push(buffer.clone());
                    (self.buffers.len() - 1) as u32
                });
        }
        remap[entry]
    }

    /// Keeps the buffers the views of `array` reference, and returns the new
    /// index of every entry `array` lists, [`Self::UNREFERENCED`] for the
    /// entries that no view references.
    fn remap<T: ByteViewType>(&mut self, array: &GenericByteViewArray<T>) -> Vec<u32> {
        let buffers = array.data_buffers();
        let mut remap = vec![Self::UNREFERENCED; buffers.len()];
        for (index, raw) in array.views().iter().enumerate() {
            if is_referenced(array, index, raw) {
                let entry = ByteView::from(*raw).buffer_index as usize;
                self.new_index(buffers, &mut remap, entry);
            }
        }
        remap
    }
}

/// The view `raw` at `index` of `array`, pointing at the entry `new_index`
/// returns for the entry it references. A null view may point at a dropped
/// entry, so it is zeroed.
fn remapped_view<T: ByteViewType>(
    array: &GenericByteViewArray<T>,
    index: usize,
    raw: &u128,
    new_index: impl FnOnce(usize) -> u32,
) -> u128 {
    if !is_referenced(array, index, raw) {
        return if (*raw as u32) <= MAX_INLINE_VIEW_LEN {
            *raw
        } else {
            0
        };
    }
    let view = ByteView::from(*raw);
    ByteView {
        buffer_index: new_index(view.buffer_index as usize),
        ..view
    }
    .as_u128()
}

/// Whether the view at `index` points into a data buffer.
fn is_referenced<T: ByteViewType>(
    array: &GenericByteViewArray<T>,
    index: usize,
    raw: &u128,
) -> bool {
    (*raw as u32) > MAX_INLINE_VIEW_LEN && !array.is_null(index)
}

/// Returns `array` listing only the data buffers its views reference, each
/// once, or `None` if it already does (see [`ReferencedBuffers`]).
pub(crate) fn referenced_buffers<T: ByteViewType>(
    array: &GenericByteViewArray<T>,
) -> Option<GenericByteViewArray<T>> {
    let referenced = ReferencedBuffers::of(array);
    (!referenced.is_unchanged()).then(|| referenced.apply())
}

/// Packs an array with multiple data buffers into a single contiguous buffer
/// and shifts non-inline view offsets, without duplicating bytes shared by
/// multiple views. Returns `None` if `array` already has at most one data
/// buffer or if combined buffer bytes exceed `u32::MAX`.
///
/// Assumes unreferenced/duplicate buffers were already stripped (e.g., via
/// `spill::gc_array`).
pub(crate) fn merge_view_buffers<T: ByteViewType>(
    array: &GenericByteViewArray<T>,
) -> Option<GenericByteViewArray<T>> {
    let buffers = array.data_buffers();
    if buffers.len() <= 1 {
        return None;
    }

    let total_len = buffers
        .iter()
        .try_fold(0usize, |acc, b| acc.checked_add(b.len()))?;
    if u32::try_from(total_len).is_err() {
        return None;
    }

    let mut buffer_offsets = Vec::with_capacity(buffers.len());
    let mut merged = Vec::with_capacity(total_len);
    for buf in buffers.iter() {
        buffer_offsets.push(merged.len() as u32);
        merged.extend_from_slice(buf.as_slice());
    }

    let views: Vec<u128> = array
        .views()
        .iter()
        .enumerate()
        .map(|(index, raw)| {
            if !is_referenced(array, index, raw) {
                return if (*raw as u32) <= MAX_INLINE_VIEW_LEN {
                    *raw
                } else {
                    0
                };
            }
            let view = ByteView::from(*raw);
            ByteView {
                buffer_index: 0,
                offset: view.offset + buffer_offsets[view.buffer_index as usize],
                ..view
            }
            .as_u128()
        })
        .collect();
    let views = ScalarBuffer::from(views);
    let merged_buffers: Arc<[Buffer]> = vec![Buffer::from_vec(merged)].into();

    #[cfg(debug_assertions)]
    T::validate(&views, &merged_buffers).expect("merged views stay valid");

    // SAFETY: every non-null, non-inline view keeps its length and prefix and
    // points to the same bytes at `buffer_offsets[old_idx] + old_offset` in the
    // single merged buffer; inline views are unchanged and non-inline null views
    // are zeroed. The null buffer is the array's own, of the same length.
    Some(unsafe {
        GenericByteViewArray::new_unchecked(views, merged_buffers, array.nulls().cloned())
    })
}

/// Concatenates `arrays` like arrow's `concat`, but the result lists each
/// distinct data buffer of the inputs once, whether or not a view references it.
/// Buffers are the same when they have the same pointer and length. The views
/// are read and written once, and no data is copied.
///
/// `concat` lists the buffers of every input again. Inputs that share their
/// buffers, such as the batches a hash join emits, all list the same buffers,
/// so with `concat` the list grows by the number of inputs.
pub(crate) fn concat_distinct_buffers<T: ByteViewType>(
    arrays: &[&GenericByteViewArray<T>],
) -> GenericByteViewArray<T> {
    let len = arrays.iter().map(|array| array.len()).sum();
    let mut kept = KeptBuffers::default();
    let mut views = Vec::with_capacity(len);
    let mut nulls = NullBufferBuilder::new(len);
    for array in arrays {
        let buffers = array.data_buffers();
        let mut remap = vec![KeptBuffers::UNREFERENCED; buffers.len()];
        for entry in 0..buffers.len() {
            kept.new_index(buffers, &mut remap, entry);
        }
        let shift = remap.first().copied().unwrap_or(0);
        if remap.iter().zip(shift..).all(|(new, entry)| *new == entry) {
            // The indexes move by one constant (the list is new, or it repeats
            // a run of the kept buffers): no branch per view, as in arrow's
            // `concat`. The new index fits in 32 bits, so the sum never carries
            // into the offset.
            views.extend(array.views().iter().map(|raw| {
                let is_long = (*raw as u32) > MAX_INLINE_VIEW_LEN;
                raw + (u128::from(if is_long { shift } else { 0 }) << 64)
            }));
        } else {
            views.extend(array.views().iter().enumerate().map(|(index, raw)| {
                remapped_view(array, index, raw, |entry| remap[entry])
            }));
        }
        match array.nulls() {
            Some(array_nulls) => nulls.append_buffer(array_nulls),
            None => nulls.append_n_non_nulls(array.len()),
        }
    }
    let views = ScalarBuffer::from(views);
    let buffers: Arc<[Buffer]> = kept.buffers.into();

    #[cfg(debug_assertions)]
    T::validate(&views, &buffers).expect("remapped views stay valid");

    // SAFETY: every entry the inputs list is kept, so each non-inline view
    // keeps its offset and length and points at an entry of `buffers` that holds
    // the same bytes as the entry it pointed at in its array, or is null and
    // zeroed; inline views are unchanged. The nulls are those of the inputs, in
    // the order of the views.
    unsafe { GenericByteViewArray::new_unchecked(views, buffers, nulls.finish()) }
}

#[cfg(test)]
mod tests {
    use super::*;

    use arrow::array::make_view;
    use arrow::buffer::NullBuffer;
    use arrow::compute::concat;
    use arrow::datatypes::{BinaryViewType, StringViewType};

    const LONG_A: &str = "first value longer than twelve bytes";
    const LONG_B: &str = "second value longer than twelve bytes";
    const LONG_C: &str = "third value longer than twelve bytes";

    /// A slot of a hand-built array: the value its view holds or points at,
    /// the buffer the value is stored in (ignored for an inline value), and
    /// whether the slot is valid.
    #[derive(Clone, Copy)]
    struct Slot(&'static str, usize, bool);

    /// An array that lists `buffers.len()` data buffers, each holding the given
    /// string, with one view per slot.
    fn array<T: ByteViewType>(
        buffers: &[&str],
        slots: &[Slot],
    ) -> GenericByteViewArray<T> {
        let buffers: Vec<Buffer> = buffers
            .iter()
            .map(|data| Buffer::from(data.as_bytes()))
            .collect();
        let views: Vec<u128> = slots
            .iter()
            .map(|Slot(value, buffer, _)| {
                if value.len() > MAX_INLINE_VIEW_LEN as usize {
                    assert_eq!(buffers[*buffer].as_slice(), value.as_bytes());
                }
                make_view(value.as_bytes(), *buffer as u32, 0)
            })
            .collect();
        let nulls = slots
            .iter()
            .any(|slot| !slot.2)
            .then(|| NullBuffer::from_iter(slots.iter().map(|slot| slot.2)));
        GenericByteViewArray::try_new(ScalarBuffer::from(views), buffers, nulls).unwrap()
    }

    /// Runs `concat_distinct_buffers`, checks the result against arrow's `concat`,
    /// and returns it.
    fn concat_checked<T: ByteViewType>(
        arrays: &[&GenericByteViewArray<T>],
    ) -> GenericByteViewArray<T> {
        let result = concat_distinct_buffers(arrays);
        let dyn_arrays: Vec<&dyn Array> =
            arrays.iter().map(|array| *array as &dyn Array).collect();
        let plain = concat(&dyn_arrays).unwrap();
        assert_eq!(&result as &dyn Array, plain.as_ref());
        result.to_data().validate_full().unwrap();
        result
    }

    fn kept<T: ByteViewType>(array: &GenericByteViewArray<T>) -> Vec<&[u8]> {
        array.data_buffers().iter().map(|b| b.as_slice()).collect()
    }

    fn sliced_inputs_share_buffers<T: ByteViewType>() {
        let slots = [
            Slot(LONG_A, 0, true),
            Slot(LONG_B, 1, false),
            Slot(LONG_B, 1, true),
            Slot("short", 0, true),
            Slot(LONG_C, 2, true),
            Slot(LONG_A, 0, true),
        ];
        let source = array::<T>(&[LONG_A, LONG_B, LONG_C], &slots);
        let other = array::<T>(&[LONG_B], &[Slot(LONG_B, 0, true)]);

        // Slices of one array list the same three buffers; the result lists
        // them once, plus the buffer of the other array, which has the same
        // bytes at another address.
        let (head, middle, tail) =
            (source.slice(0, 2), source.slice(2, 2), source.slice(4, 2));
        let result = concat_checked(&[&head, &other, &middle, &tail]);
        assert_eq!(result.data_buffers().len(), 4);

        // A slice lists the buffers of the whole array.
        let result = concat_checked(&[&middle, &middle]);
        assert_eq!(kept(&result), [LONG_A, LONG_B, LONG_C].map(str::as_bytes));
    }

    fn null_view_keeps_its_buffer<T: ByteViewType>() {
        // The null slot holds a view into the second buffer, which no other
        // view references.
        let slots = [Slot(LONG_A, 0, true), Slot(LONG_B, 1, false)];
        let input = array::<T>(&[LONG_A, LONG_B], &slots);
        assert_ne!(input.views()[1], 0);

        let result = concat_checked(&[&input, &input]);
        assert_eq!(kept(&result), [LONG_A, LONG_B].map(str::as_bytes));
    }

    fn inline_views_are_unchanged<T: ByteViewType>() {
        let slots = [
            Slot("short", 0, true),
            Slot("", 0, false),
            Slot("tiny", 0, true),
        ];
        let first = array::<T>(&[LONG_A, LONG_B], &slots);
        let second = array::<T>(&[LONG_C], &slots[..2]);

        let result = concat_checked(&[&first, &second, &first]);
        assert_eq!(result.data_buffers().len(), 3);
    }

    /// The second input lists the buffers of the first in reverse, so its
    /// indexes do not all move by the same constant.
    fn shared_buffers_in_another_order<T: ByteViewType>() {
        let slots = [
            Slot(LONG_A, 0, true),
            Slot("short", 0, true),
            Slot(LONG_B, 1, false),
            Slot(LONG_B, 1, true),
        ];
        let first = array::<T>(&[LONG_A, LONG_B], &slots);
        let reversed: Vec<Buffer> = first.data_buffers().iter().rev().cloned().collect();
        let views = [(LONG_A, 1), ("short", 0), (LONG_B, 0), (LONG_B, 0)]
            .map(|(value, buffer)| make_view(value.as_bytes(), buffer, 0));
        let second = GenericByteViewArray::<T>::try_new(
            views.to_vec().into(),
            reversed,
            first.nulls().cloned(),
        )
        .unwrap();

        let result = concat_checked(&[&first, &second]);
        assert_eq!(kept(&result), [LONG_A, LONG_B].map(str::as_bytes));
    }

    /// A buffer and a shorter slice of it start at the same address, but a view
    /// into the longer one can end past the shorter one.
    fn prefix_slice_is_another_buffer<T: ByteViewType>() {
        let whole = Buffer::from([LONG_A, LONG_B].concat().as_bytes());
        let prefix = whole.slice_with_length(0, LONG_A.len());
        let array_of = |buffer: Buffer, value: &str, offset: usize| {
            let views = vec![make_view(value.as_bytes(), 0, offset as u32)];
            GenericByteViewArray::<T>::try_new(views.into(), vec![buffer], None).unwrap()
        };
        let short = array_of(prefix, LONG_A, 0);
        let long = array_of(whole, LONG_B, LONG_A.len());

        let result = concat_checked(&[&short, &long]);
        assert_eq!(result.data_buffers().len(), 2);
    }

    fn empty_input_adds_no_rows<T: ByteViewType>() {
        let input =
            array::<T>(&[LONG_A], &[Slot(LONG_A, 0, true), Slot("short", 0, true)]);
        // Empty inputs that list buffers: one built empty, one an empty slice.
        let empty = array::<T>(&[LONG_B, LONG_C], &[]);
        let empty_slice = array::<T>(&[LONG_C], &[Slot(LONG_C, 0, true)]).slice(1, 0);

        let result = concat_checked(&[&empty, &input, &empty_slice, &input, &empty]);
        assert_eq!(result.data_buffers().len(), 4);

        let result = concat_checked(&[&empty, &empty_slice]);
        assert!(result.is_empty());

        let result = concat_distinct_buffers::<T>(&[]);
        assert!(result.is_empty());
        assert!(result.data_buffers().is_empty());
    }

    macro_rules! both_view_types {
        ($($name:ident),* $(,)?) => {
            mod utf8_view {
                $(#[test]
                fn $name() {
                    super::$name::<super::StringViewType>();
                })*
            }
            mod binary_view {
                $(#[test]
                fn $name() {
                    super::$name::<super::BinaryViewType>();
                })*
            }
        };
    }

    both_view_types!(
        sliced_inputs_share_buffers,
        null_view_keeps_its_buffer,
        inline_views_are_unchanged,
        shared_buffers_in_another_order,
        prefix_slice_is_another_buffer,
        empty_input_adds_no_rows,
    );
}
