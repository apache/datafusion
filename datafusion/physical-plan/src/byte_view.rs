// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Rewriting the data buffer list of `Utf8View` / `BinaryView` arrays without
//! copying bytes, or copying only the values of chosen buffers, shared by
//! spilling, `BoundedWindowAggExec` and `TopK`.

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
    referenced_bytes: Vec<usize>,
}

impl<'a, T: ByteViewType> ReferencedBuffers<'a, T> {
    const UNREFERENCED: u32 = u32::MAX;

    /// Scans the views of `array`; reads no values.
    pub(crate) fn of(array: &'a GenericByteViewArray<T>) -> Self {
        let buffers = array.data_buffers();
        let mut remap = vec![Self::UNREFERENCED; buffers.len()];
        let mut kept: Vec<Buffer> = Vec::new();
        let mut referenced_bytes: Vec<usize> = Vec::new();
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
                        referenced_bytes.push(0);
                        (kept.len() - 1) as u32
                    });
            }
            referenced_bytes[remap[entry] as usize] += *raw as u32 as usize;
        }
        Self {
            array,
            remap,
            kept,
            referenced_bytes,
        }
    }

    /// The referenced buffers.
    pub(crate) fn kept(&self) -> &[Buffer] {
        &self.kept
    }

    /// The bytes the views reference in each kept buffer. Bytes that several
    /// views reference are counted once per view.
    pub(crate) fn referenced_bytes(&self) -> &[usize] {
        &self.referenced_bytes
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
        self.apply_copying(&[])
    }

    /// The bytes [`Self::apply_copying`] copies for `copy` (it copies nothing
    /// if this is more than `i32::MAX`).
    pub(crate) fn copy_bytes(&self, copy: &[bool]) -> usize {
        (copy.iter().zip(&self.referenced_bytes))
            .filter_map(|(copy, bytes)| copy.then_some(bytes))
            .sum()
    }

    /// Like [`Self::apply`], but the values in the kept buffers for which
    /// `copy` is true (one entry per kept buffer, missing entries are false)
    /// are copied into one new buffer, listed after the other kept buffers.
    /// The new buffer is allocated with exactly the bytes it holds, the sum of
    /// [`Self::referenced_bytes`] of the copied buffers. Nothing is copied if that sum
    /// exceeds `i32::MAX`, since view offsets could not address it.
    pub(crate) fn apply_copying(self, copy: &[bool]) -> GenericByteViewArray<T> {
        let copy_bytes = self.copy_bytes(copy);
        let copying = copy_bytes > 0 && i32::try_from(copy_bytes).is_ok();
        let Self {
            array, remap, kept, ..
        } = self;
        // The new index of each kept entry, `None` if its values are copied
        let (new_index, mut buffers): (Vec<Option<u32>>, Vec<Buffer>) = if copying {
            let mut new_index = Vec::with_capacity(kept.len());
            let mut buffers = Vec::with_capacity(kept.len() + 1);
            for (k, buffer) in kept.into_iter().enumerate() {
                if copy.get(k).copied().unwrap_or(false) {
                    new_index.push(None);
                } else {
                    new_index.push(Some(buffers.len() as u32));
                    buffers.push(buffer);
                }
            }
            (new_index, buffers)
        } else {
            ((0..kept.len()).map(|k| Some(k as u32)).collect(), kept)
        };
        let copied_index = buffers.len() as u32;
        let mut values: Vec<u8> =
            Vec::with_capacity(if copying { copy_bytes } else { 0 });
        let data = array.data_buffers();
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
                let entry = view.buffer_index as usize;
                if let Some(index) = new_index[remap[entry] as usize] {
                    return ByteView {
                        buffer_index: index,
                        ..view
                    }
                    .as_u128();
                }
                let start = view.offset as usize;
                let value = &data[entry].as_slice()[start..start + view.length as usize];
                let offset = values.len() as u32;
                values.extend_from_slice(value);
                ByteView {
                    buffer_index: copied_index,
                    offset,
                    ..view
                }
                .as_u128()
            })
            .collect();
        if copying {
            debug_assert_eq!(values.len(), copy_bytes);
            buffers.push(Buffer::from(values));
        }
        let views = ScalarBuffer::from(views);
        let buffers: Arc<[Buffer]> = buffers.into();

        #[cfg(debug_assertions)]
        T::validate(&views, &buffers).expect("remapped views stay valid");

        // SAFETY: every non-null, non-inline view either keeps its offset and
        // length and points at an entry of `buffers` that holds the same bytes
        // as the entry it pointed at in `array` (same pointer and length), or
        // keeps its length and points at the copy of its bytes in the last
        // entry, which holds at most `i32::MAX` bytes; inline views are
        // unchanged, and null views are either unchanged inline views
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

#[cfg(test)]
mod tests {
    use super::*;

    use arrow::array::{StringViewArray, StringViewBuilder};
    use arrow::buffer::NullBuffer;
    use arrow::compute::concat;

    fn long(i: usize) -> String {
        format!("a value longer than twelve bytes, number {i:06}")
    }

    /// Values of the copied buffer move into one new buffer of exactly their
    /// bytes, listed last; the other buffer is kept as it is, and a buffer only
    /// a null view references is dropped. Inline and null views are kept.
    #[test]
    fn apply_copying_copies_chosen_buffers() {
        let part = |values: Vec<Option<String>>| {
            let mut builder = StringViewBuilder::new().with_fixed_block_size(4096);
            builder.extend(values);
            builder.finish()
        };
        let a = part(vec![Some(long(0)), Some("inline".into()), Some(long(1))]);
        let b = part(vec![Some(long(2)), None, Some(long(3))]);
        let c = part(vec![None]);
        let d = part(vec![Some(long(4))]);
        let all = concat(&[&a as &dyn Array, &b, &c, &d]).unwrap();
        let all = all.as_any().downcast_ref::<StringViewArray>().unwrap();
        // Row 7 views `d`'s buffer but is null
        let nulls = NullBuffer::from_iter((0..8).map(|i| i != 7 && all.is_valid(i)));
        let all = StringViewArray::new(
            all.views().clone(),
            all.data_buffers().to_vec(),
            Some(nulls),
        );
        assert_eq!(all.data_buffers().len(), 3);

        let referenced = ReferencedBuffers::of(&all);
        assert_eq!(referenced.kept().len(), 2);
        let n = long(0).len();
        assert_eq!(referenced.referenced_bytes(), &[2 * n, 2 * n]);
        let copied = referenced.apply_copying(&[true, false]);

        assert_eq!(
            copied.iter().collect::<Vec<_>>(),
            all.iter().collect::<Vec<_>>()
        );
        let buffers = copied.data_buffers();
        assert_eq!(buffers.len(), 2);
        assert_eq!(buffers[0].as_ptr(), b.data_buffers()[0].as_ptr());
        assert_eq!(buffers[1].len(), 2 * n);

        // A slice that starts inside `a`, with the masked null last
        let sliced = all.slice(2, 6);
        let copied = ReferencedBuffers::of(&sliced).apply_copying(&[false, true]);
        assert_eq!(
            copied.iter().collect::<Vec<_>>(),
            sliced.iter().collect::<Vec<_>>()
        );
        let buffers = copied.data_buffers();
        assert_eq!(buffers.len(), 2);
        assert_eq!(buffers[0].as_ptr(), a.data_buffers()[0].as_ptr());
    }
}
