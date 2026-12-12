// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Rewriting the data buffer list of `Utf8View` / `BinaryView` arrays without
//! copying bytes, shared by spilling and by `BoundedWindowAggExec`.

use std::sync::Arc;

use arrow::array::{Array, GenericByteViewArray};
use arrow::buffer::{Buffer, ScalarBuffer};
use arrow::datatypes::ByteViewType;
use arrow_data::{ByteView, MAX_INLINE_VIEW_LEN};
use datafusion_common::HashMap;

/// The data buffers the views of an array reference, each once, in order of
/// first reference, and the new index of every referenced entry. Entries are
/// the same buffer when they have the same pointer and length.
pub(crate) struct ReferencedBuffers {
    remap: Vec<u32>,
    kept: Vec<Buffer>,
}

impl ReferencedBuffers {
    const UNREFERENCED: u32 = u32::MAX;

    /// Scans the views of `array`; reads no values.
    pub(crate) fn of<T: ByteViewType>(array: &GenericByteViewArray<T>) -> Self {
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
        Self { remap, kept }
    }

    /// The referenced buffers.
    pub(crate) fn kept(&self) -> &[Buffer] {
        &self.kept
    }

    /// Whether `array`, the array scanned, already references every entry it
    /// lists and lists no buffer twice, so [`Self::apply`] would change nothing.
    pub(crate) fn is_unchanged<T: ByteViewType>(
        &self,
        array: &GenericByteViewArray<T>,
    ) -> bool {
        self.kept.len() == array.data_buffers().len()
    }

    /// `array`, the array scanned, listing only the kept buffers. No bytes are
    /// copied: the kept entries are the original `Buffer`s and only the views
    /// are rewritten. Null views may point at a dropped entry, so they are
    /// zeroed.
    pub(crate) fn apply<T: ByteViewType>(
        self,
        array: &GenericByteViewArray<T>,
    ) -> GenericByteViewArray<T> {
        debug_assert_eq!(self.remap.len(), array.data_buffers().len());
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
                    buffer_index: self.remap[view.buffer_index as usize],
                    ..view
                }
                .as_u128()
            })
            .collect();
        let views = ScalarBuffer::from(views);
        let buffers: Arc<[Buffer]> = self.kept.into();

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
    (!referenced.is_unchanged(array)).then(|| referenced.apply(array))
}
