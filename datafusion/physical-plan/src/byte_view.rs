// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Rewriting the data buffer list of `Utf8View` / `BinaryView` arrays without
//! copying bytes, shared by spilling, `BoundedWindowAggExec`, and hash join
//! `IN` list pushdown.

use std::sync::Arc;

use arrow::array::{Array, GenericByteViewArray};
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
    const UNREFERENCED: u32 = u32::MAX;

    /// Scans the views of `array`; reads no values.
    pub(crate) fn of(array: &'a GenericByteViewArray<T>) -> Self {
        let buffers = array.data_buffers();
        let mut remap = vec![Self::UNREFERENCED; buffers.len()];
        let mut kept: Vec<Buffer> = Vec::new();
        let mut first_index: HashMap<(*const u8, usize), u32> = HashMap::new();
        for (index, raw) in array.views().iter().enumerate() {
            if !is_referenced(array, index, raw) {
                continue;
            }
            let entry = ByteView::from(*raw).buffer_index as usize;
            if remap[entry] == Self::UNREFERENCED {
                let buffer = &buffers[entry];
                remap[entry] = *first_index
                    .entry((buffer.as_ptr(), buffer.len()))
                    .or_insert_with(|| {
                        kept.push(buffer.clone());
                        (kept.len() - 1) as u32
                    });
            }
        }
        Self { array, remap, kept }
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
                    buffer_index: remap[view.buffer_index as usize],
                    ..view
                }
                .as_u128()
            })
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
