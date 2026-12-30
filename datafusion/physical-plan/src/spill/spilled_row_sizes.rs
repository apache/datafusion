// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Per-row sizes of a batch once it is written to a spill file.

use arrow::array::{
    AnyDictionaryArray, Array, ArrayRef, AsArray, RecordBatch, downcast_integer_array,
    make_array,
};
use arrow::buffer::{OffsetBuffer, ScalarBuffer};
use arrow::datatypes::{ArrowNativeType, DataType};
use arrow_data::MAX_INLINE_VIEW_LEN;

use super::VIEW_SIZE_BYTES;

/// Estimates how many bytes each row of a batch takes once written to a spill
/// file, where view arrays are compacted (see [`super::gc_view_arrays`]), and
/// so are the dictionaries of [`Self::compacted_columns`].
///
/// A row counts its fixed-width values, the offsets and bytes of its
/// variable-width values, the elements of its nested values, and the values
/// that the keys of compacted dictionaries reference. Buffers that every row
/// shares, such as validity bitmaps and the values of other dictionaries, are
/// not counted. Each view counts the bytes of its value, and each key the
/// value it references, so rows that share bytes are counted as if compaction
/// copied them, although it can write shared bytes only once.
pub(crate) struct SpilledRowSizes {
    /// Bytes that every row takes in the fixed-width columns
    fixed: usize,
    /// The other columns
    variable: Vec<ColumnSize>,
    /// See [`Self::max_row`]
    max_row: usize,
    /// See [`Self::compacted_columns`]
    compacted_columns: Vec<usize>,
}

impl SpilledRowSizes {
    pub(crate) fn new(batch: &RecordBatch) -> Self {
        let mut fixed = 0;
        let mut variable = vec![];
        let mut compacted_columns = vec![];
        for (index, column) in batch.columns().iter().enumerate() {
            let column = ColumnSize::new(column.as_ref());
            if column.compacted() {
                compacted_columns.push(index);
            }
            match column.fixed() {
                Some(width) => fixed += width,
                None => variable.push(column),
            }
        }
        let max_row = variable.iter().fold(fixed, |bytes, column| {
            bytes.saturating_add(column.max_row())
        });
        Self {
            fixed,
            variable,
            max_row,
            compacted_columns,
        }
    }

    /// Returns the size in bytes of row `row`.
    pub(crate) fn row(&self, row: usize) -> usize {
        self.variable.iter().fold(self.fixed, |bytes, column| {
            bytes + column.rows(row, row + 1)
        })
    }

    /// Returns the size in bytes of every row, if they all have the same size.
    pub(crate) fn fixed(&self) -> Option<usize> {
        self.variable.is_empty().then_some(self.fixed)
    }

    /// Returns an upper bound on the size in bytes of any row.
    pub(crate) fn max_row(&self) -> usize {
        self.max_row
    }

    /// Returns the columns with dictionaries whose values are mostly unique.
    /// Their rows count the values their keys reference, so batches taken
    /// from them must be compacted to hold only those values (see
    /// [`super::gc_columns`]).
    ///
    /// `take` keeps every value of a dictionary, so a batch of a few rows
    /// would otherwise hold the values of all rows, such as the `array_agg`
    /// states of every group. Compacting writes a value once per batch that
    /// references it, while a dictionary that consecutive batches share is
    /// written only once, so values that many keys reference stay shared.
    pub(crate) fn compacted_columns(&self) -> &[usize] {
        &self.compacted_columns
    }
}

/// Estimates the live in-memory referenced payload bytes of `batch` for
/// memory admission accounting, rather than exact retained Arrow allocation
/// size (for example, `Boolean` value bits and validity bitmaps are excluded).
///
/// Unlike [`SpilledRowSizes`], which estimates per-row spill chunk size when
/// dictionaries are compacted and therefore uses separate traversal logic, this
/// estimator counts each distinct dictionary value referenced by the batch at
/// most once—including for top-level shared dictionaries—and for zero-copy
/// slices counts only the slice's own offsets, keys, views, and referenced
/// values.
pub(crate) fn referenced_batch_memory_size(batch: &RecordBatch) -> usize {
    batch
        .columns()
        .iter()
        .map(|column| referenced_array_bytes(column.as_ref()))
        .fold(0usize, usize::saturating_add)
}

fn referenced_array_bytes(array: &dyn Array) -> usize {
    if array.is_empty() {
        return 0;
    }
    match array.data_type() {
        DataType::Utf8 => {
            let arr = array.as_string::<i32>();
            let offsets = arr.offsets();
            arr.len()
                .saturating_mul(size_of::<i32>())
                .saturating_add((offsets[arr.len()] - offsets[0]) as usize)
        }
        DataType::LargeUtf8 => {
            let arr = array.as_string::<i64>();
            let offsets = arr.offsets();
            arr.len()
                .saturating_mul(size_of::<i64>())
                .saturating_add((offsets[arr.len()] - offsets[0]) as usize)
        }
        DataType::Binary => {
            let arr = array.as_binary::<i32>();
            let offsets = arr.offsets();
            arr.len()
                .saturating_mul(size_of::<i32>())
                .saturating_add((offsets[arr.len()] - offsets[0]) as usize)
        }
        DataType::LargeBinary => {
            let arr = array.as_binary::<i64>();
            let offsets = arr.offsets();
            arr.len()
                .saturating_mul(size_of::<i64>())
                .saturating_add((offsets[arr.len()] - offsets[0]) as usize)
        }
        DataType::Utf8View => array
            .as_string_view()
            .views()
            .iter()
            .copied()
            .map(view_bytes)
            .fold(0usize, usize::saturating_add),
        DataType::BinaryView => array
            .as_binary_view()
            .views()
            .iter()
            .copied()
            .map(view_bytes)
            .fold(0usize, usize::saturating_add),
        DataType::List(_) => {
            let list = array.as_list::<i32>();
            let offsets = list.offsets();
            let start = offsets[0] as usize;
            let end = offsets[list.len()] as usize;
            let values_slice = list.values().slice(start, end - start);
            list.len()
                .saturating_mul(size_of::<i32>())
                .saturating_add(referenced_array_bytes(values_slice.as_ref()))
        }
        DataType::LargeList(_) => {
            let list = array.as_list::<i64>();
            let offsets = list.offsets();
            let start = offsets[0] as usize;
            let end = offsets[list.len()] as usize;
            let values_slice = list.values().slice(start, end - start);
            list.len()
                .saturating_mul(size_of::<i64>())
                .saturating_add(referenced_array_bytes(values_slice.as_ref()))
        }
        DataType::Map(_, _) => {
            let map = array.as_map();
            let offsets = map.offsets();
            let start = offsets[0] as usize;
            let end = offsets[map.len()] as usize;
            let entries_slice = map.entries().slice(start, end - start);
            map.len()
                .saturating_mul(size_of::<i32>())
                .saturating_add(referenced_array_bytes(&entries_slice))
        }
        DataType::FixedSizeList(_, _) => {
            // `FixedSizeListArray::values()` is already sliced to the parent's offset and length.
            referenced_array_bytes(array.as_fixed_size_list().values().as_ref())
        }
        DataType::Struct(_) => array
            .as_struct()
            .columns()
            .iter()
            .map(|field| referenced_array_bytes(field.as_ref()))
            .fold(0usize, usize::saturating_add),
        DataType::Dictionary(key, _) => {
            let width = key.primitive_width().unwrap_or_default();
            let dictionary = array.as_any_dictionary();
            let keys = dictionary.keys();
            let num_values = dictionary.values().len();
            let key_bytes = keys.len().saturating_mul(width);
            if num_values == 0 {
                return key_bytes;
            }
            let values_size = ColumnSize::new(dictionary.values().as_ref());
            let mut seen = vec![false; num_values];
            let mut value_bytes = 0usize;
            downcast_integer_array!(
                keys => {
                    for i in 0..keys.len() {
                        if keys.is_valid(i) {
                            let v = keys.value(i).as_usize();
                            if !seen[v] {
                                seen[v] = true;
                                value_bytes = value_bytes
                                    .saturating_add(values_size.rows(v, v + 1));
                            }
                        }
                    }
                },
                data_type => unreachable!("dictionary keys of type {data_type}")
            );
            key_bytes.saturating_add(value_bytes)
        }
        DataType::FixedSizeBinary(size) => array.len().saturating_mul(*size as usize),
        DataType::Null | DataType::Boolean => 0,
        data_type => {
            let width = data_type.primitive_width().unwrap_or_else(|| {
                let bytes = array.to_data().get_slice_memory_size().unwrap_or_default();
                bytes / array.len().max(1)
            });
            array.len().saturating_mul(width)
        }
    }
}

/// Size model of one column, see [`SpilledRowSizes`].
enum ColumnSize {
    /// Every row takes the same number of bytes.
    Fixed(usize),
    /// An offset per row, plus the bytes between consecutive offsets.
    Bytes(Offsets),
    /// A view per row, plus the bytes of values too long to be inlined.
    Views(ScalarBuffer<u128>),
    /// An offset per row, plus the elements between consecutive offsets.
    List(Offsets, Box<ColumnSize>),
    /// A fixed number of elements per row.
    FixedSizeList(usize, Box<ColumnSize>),
    /// A row of each field.
    Struct(Vec<ColumnSize>),
    /// A key of the given width per row, plus the value it references unless
    /// the key is null. Only dictionaries that are compacted are sized this
    /// way, the others take the bytes of their keys only.
    Dictionary(usize, ArrayRef, Box<ColumnSize>),
    /// Saturating prefix sums (length `num_rows + 1`) and maximum single-row
    /// byte size for a compacted list of dictionary values, counting each
    /// row's offset, keys, and each distinct dictionary value referenced by
    /// that row once.
    CompactedListDictionary(Vec<usize>, usize),
}

impl ColumnSize {
    fn new(array: &dyn Array) -> Self {
        match array.data_type() {
            DataType::Utf8 => Self::Bytes(array.as_string::<i32>().offsets().into()),
            DataType::LargeUtf8 => Self::Bytes(array.as_string::<i64>().offsets().into()),
            DataType::Binary => Self::Bytes(array.as_binary::<i32>().offsets().into()),
            DataType::LargeBinary => {
                Self::Bytes(array.as_binary::<i64>().offsets().into())
            }
            DataType::Utf8View => Self::Views(array.as_string_view().views().clone()),
            DataType::BinaryView => Self::Views(array.as_binary_view().views().clone()),
            DataType::List(_) => {
                let list = array.as_list::<i32>();
                list_column_size(
                    list.offsets().into(),
                    list.len(),
                    list.values().as_ref(),
                )
            }
            DataType::LargeList(_) => {
                let list = array.as_list::<i64>();
                list_column_size(
                    list.offsets().into(),
                    list.len(),
                    list.values().as_ref(),
                )
            }
            DataType::Map(_, _) => {
                let map = array.as_map();
                Self::List(map.offsets().into(), Box::new(Self::new(map.entries())))
            }
            DataType::FixedSizeList(_, size) => {
                let list = array.as_fixed_size_list();
                let size = *size as usize;
                if matches!(list.values().data_type(), DataType::Dictionary(_, _)) {
                    let dictionary = list.values().as_any_dictionary();
                    let key_width = dictionary_key_width(dictionary);
                    list_dictionary_column_size(
                        0,
                        list.len(),
                        |row| (row * size, (row + 1) * size),
                        dictionary,
                        key_width,
                    )
                    .unwrap_or_else(|| {
                        Self::FixedSizeList(size, Box::new(Self::Fixed(key_width)))
                    })
                } else {
                    Self::FixedSizeList(size, Box::new(Self::new(list.values())))
                }
            }
            DataType::Struct(_) => Self::Struct(
                array
                    .as_struct()
                    .columns()
                    .iter()
                    .map(|field| Self::new(field.as_ref()))
                    .collect(),
            ),
            DataType::Dictionary(key, _) => {
                let width = key.primitive_width().unwrap_or_default();
                let dictionary = array.as_any_dictionary();
                if should_compact(dictionary) {
                    Self::Dictionary(
                        width,
                        make_array(dictionary.keys().to_data()),
                        Box::new(Self::new(dictionary.values().as_ref())),
                    )
                } else {
                    Self::Fixed(width)
                }
            }
            DataType::FixedSizeBinary(size) => Self::Fixed(*size as usize),
            DataType::Null | DataType::Boolean => Self::Fixed(0),
            data_type => Self::Fixed(data_type.primitive_width().unwrap_or_else(|| {
                // Other layouts are spread evenly over their rows
                let bytes = array.to_data().get_slice_memory_size().unwrap_or_default();
                bytes / array.len().max(1)
            })),
        }
    }

    /// Returns whether this column has a dictionary that is compacted.
    fn compacted(&self) -> bool {
        match self {
            Self::Dictionary(_, _, _) | Self::CompactedListDictionary(_, _) => true,
            Self::List(_, values) | Self::FixedSizeList(_, values) => values.compacted(),
            Self::Struct(fields) => fields.iter().any(Self::compacted),
            Self::Fixed(_) | Self::Bytes(_) | Self::Views(_) => false,
        }
    }

    /// Returns the size in bytes of every row, if they all have the same size.
    fn fixed(&self) -> Option<usize> {
        match self {
            Self::Fixed(width) => Some(*width),
            Self::FixedSizeList(size, values) => values.fixed().map(|width| size * width),
            Self::Struct(fields) => fields.iter().map(Self::fixed).sum(),
            Self::Bytes(_)
            | Self::Views(_)
            | Self::List(_, _)
            | Self::Dictionary(_, _, _)
            | Self::CompactedListDictionary(_, _) => None,
        }
    }

    /// Returns an upper bound on the size in bytes of a row.
    fn max_row(&self) -> usize {
        match self {
            Self::Fixed(width) => *width,
            Self::Bytes(offsets) => offsets.width() + offsets.max_len(),
            Self::Views(views) => views
                .iter()
                .copied()
                .map(view_bytes)
                .max()
                .unwrap_or_default(),
            Self::List(offsets, values) => offsets
                .width()
                .saturating_add(offsets.max_len().saturating_mul(values.max_row())),
            Self::FixedSizeList(size, values) => size.saturating_mul(values.max_row()),
            Self::Struct(fields) => fields
                .iter()
                .fold(0, |bytes, field| bytes.saturating_add(field.max_row())),
            Self::Dictionary(width, _, values) => width.saturating_add(values.max_row()),
            Self::CompactedListDictionary(_, max_row) => *max_row,
        }
    }

    /// Returns the size in bytes of rows `start..end`.
    fn rows(&self, start: usize, end: usize) -> usize {
        let num_rows = end - start;
        match self {
            Self::Fixed(width) => num_rows * width,
            Self::Bytes(offsets) => {
                num_rows * offsets.width() + offsets.get(end) - offsets.get(start)
            }
            Self::Views(views) => views[start..end].iter().copied().map(view_bytes).sum(),
            Self::List(offsets, values) => {
                num_rows * offsets.width()
                    + values.rows(offsets.get(start), offsets.get(end))
            }
            Self::FixedSizeList(size, values) => values.rows(start * size, end * size),
            Self::Struct(fields) => {
                fields.iter().map(|field| field.rows(start, end)).sum()
            }
            Self::Dictionary(width, keys, values) => {
                let value_bytes = downcast_integer_array!(
                    keys => (start..end)
                        .filter(|&row| keys.is_valid(row))
                        .map(|row| {
                            let key = keys.value(row).as_usize();
                            values.rows(key, key + 1)
                        })
                        .sum::<usize>(),
                    data_type => unreachable!("dictionary keys of type {data_type}")
                );
                num_rows * width + value_bytes
            }
            Self::CompactedListDictionary(prefix, _) => {
                prefix[end].saturating_sub(prefix[start])
            }
        }
    }
}

fn dictionary_key_width(dictionary: &dyn AnyDictionaryArray) -> usize {
    let DataType::Dictionary(key, _) = dictionary.data_type() else {
        unreachable!()
    };
    key.primitive_width().unwrap_or_default()
}

fn list_column_size(offsets: Offsets, len: usize, values: &dyn Array) -> ColumnSize {
    if matches!(values.data_type(), DataType::Dictionary(_, _)) {
        let dictionary = values.as_any_dictionary();
        let key_width = dictionary_key_width(dictionary);
        list_dictionary_column_size(
            offsets.width(),
            len,
            |row| (offsets.get(row), offsets.get(row + 1)),
            dictionary,
            key_width,
        )
        .unwrap_or_else(|| {
            ColumnSize::List(offsets, Box::new(ColumnSize::Fixed(key_width)))
        })
    } else {
        ColumnSize::List(offsets, Box::new(ColumnSize::new(values)))
    }
}

/// Heuristic that decides whether a list of dictionary values should be
/// compacted by checking both distinct row references per value and a
/// byte-weighted sharing guard across rows. The byte-weighted guard compares
/// estimated per-row payload bytes against distinct referenced payload bytes
/// (rather than measuring serialized IPC bytes or guaranteeing a per-chunk
/// bound): values that repeat within one list row but are not shared across
/// list rows are compacted, while values shared across many rows—or dominant
/// large values whose duplication would amplify estimated payload bytes by 2x
/// or more—stay shared.
///
/// Returns `Some(ColumnSize::CompactedListDictionary)` when compacting, or
/// `None` when keeping the dictionary shared.
fn list_dictionary_column_size(
    offset_width: usize,
    num_rows: usize,
    range: impl Fn(usize) -> (usize, usize),
    dictionary: &dyn AnyDictionaryArray,
    key_width: usize,
) -> Option<ColumnSize> {
    let num_values = dictionary.values().len();
    if num_values == 0 || num_rows == 0 || num_rows >= u32::MAX as usize {
        return None;
    }

    let keys = dictionary.keys();
    let values_size = ColumnSize::new(dictionary.values().as_ref());
    let max_refs = 2usize.saturating_mul(num_values);
    let max_total_compacted_bytes =
        2usize.saturating_mul(values_size.rows(0, num_values));
    let mut last_seen = vec![u32::MAX; num_values];
    let mut row_value_refs = 0usize;
    let mut referenced_value_bytes = 0usize;
    let mut compacted_value_bytes = 0usize;
    let mut prefix: Vec<usize> = Vec::with_capacity(num_rows + 1);
    prefix.push(0);
    let mut max_row = 0usize;
    downcast_integer_array!(
        keys => {
            for row in 0..num_rows {
                let (start, end) = range(row);
                let mut bytes = offset_width.saturating_add((end - start).saturating_mul(key_width));
                let tag = row as u32;
                // Count valid child keys even on null parent list rows because
                // dictionary GC compacts the child values array directly and
                // retains values referenced by masked slots (e.g. FixedSizeList).
                for idx in start..end {
                    if keys.is_valid(idx) {
                        let v = keys.value(idx).as_usize();
                        if last_seen[v] != tag {
                            let first_in_batch = last_seen[v] == u32::MAX;
                            last_seen[v] = tag;
                            row_value_refs += 1;
                            if row_value_refs >= max_refs {
                                return None;
                            }
                            let val_bytes = values_size.rows(v, v + 1);
                            if first_in_batch {
                                referenced_value_bytes =
                                    referenced_value_bytes.saturating_add(val_bytes);
                            }
                            compacted_value_bytes =
                                compacted_value_bytes.saturating_add(val_bytes);
                            if compacted_value_bytes >= max_total_compacted_bytes {
                                return None;
                            }
                            bytes = bytes.saturating_add(val_bytes);
                        }
                    }
                }
                max_row = max_row.max(bytes);
                let total = prefix.last().unwrap().saturating_add(bytes);
                prefix.push(total);
            }
        },
        data_type => unreachable!("dictionary keys of type {data_type}")
    );
    if referenced_value_bytes > 0
        && compacted_value_bytes >= 2usize.saturating_mul(referenced_value_bytes)
    {
        return None;
    }
    Some(ColumnSize::CompactedListDictionary(prefix, max_row))
}

/// Returns whether to compact the batches of `dictionary`, which is when fewer
/// than two keys reference each of its values on average (see
/// [`SpilledRowSizes::compacted_columns`]).
fn should_compact(dictionary: &dyn AnyDictionaryArray) -> bool {
    let keys = dictionary.keys();
    keys.len() - keys.null_count() < 2 * dictionary.values().len()
}

/// Returns the size in bytes of a view, plus its value unless it is inlined.
fn view_bytes(view: u128) -> usize {
    let len = view as u32;
    if len > MAX_INLINE_VIEW_LEN {
        VIEW_SIZE_BYTES + len as usize
    } else {
        VIEW_SIZE_BYTES
    }
}

/// The offsets of a variable-width or list column.
enum Offsets {
    Small(ScalarBuffer<i32>),
    Large(ScalarBuffer<i64>),
}

impl Offsets {
    /// Returns the size in bytes of one offset.
    fn width(&self) -> usize {
        match self {
            Self::Small(_) => size_of::<i32>(),
            Self::Large(_) => size_of::<i64>(),
        }
    }

    fn get(&self, index: usize) -> usize {
        match self {
            Self::Small(offsets) => offsets[index] as usize,
            Self::Large(offsets) => offsets[index] as usize,
        }
    }

    /// Returns the largest distance between consecutive offsets.
    fn max_len(&self) -> usize {
        match self {
            Self::Small(offsets) => offsets
                .windows(2)
                .map(|pair| (pair[1] - pair[0]) as usize)
                .max(),
            Self::Large(offsets) => offsets
                .windows(2)
                .map(|pair| (pair[1] - pair[0]) as usize)
                .max(),
        }
        .unwrap_or_default()
    }
}

impl From<&OffsetBuffer<i32>> for Offsets {
    fn from(offsets: &OffsetBuffer<i32>) -> Self {
        Self::Small(offsets.inner().clone())
    }
}

impl From<&OffsetBuffer<i64>> for Offsets {
    fn from(offsets: &OffsetBuffer<i64>) -> Self {
        Self::Large(offsets.inner().clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{
        ArrayRef, BooleanArray, DictionaryArray, FixedSizeBinaryArray, Int32Array,
        Int64Array, ListArray, StringArray, StringViewArray, StructArray,
    };
    use arrow::buffer::{Buffer, NullBuffer};
    use arrow::datatypes::{Field, Int32Type, Int64Type};
    use std::sync::Arc;

    fn batch(columns: Vec<ArrayRef>) -> RecordBatch {
        RecordBatch::try_from_iter(
            columns
                .into_iter()
                .enumerate()
                .map(|(i, column)| (format!("c{i}"), column)),
        )
        .unwrap()
    }

    /// Returns the size of each row of a batch of `columns`, and the upper
    /// bound on the size of any row.
    fn row_sizes(columns: Vec<ArrayRef>) -> (Vec<usize>, usize) {
        let batch = batch(columns);
        let sizes = SpilledRowSizes::new(&batch);
        let rows = (0..batch.num_rows()).map(|row| sizes.row(row)).collect();
        (rows, sizes.max_row())
    }

    #[test]
    fn fixed_width_and_offsets() {
        let ints: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
        let strings: ArrayRef = Arc::new(StringArray::from(vec!["a", "bbbb"]));
        // 8 bytes of Int64, plus a 4 byte offset and the string bytes
        assert_eq!(row_sizes(vec![ints, strings]), (vec![13, 16], 16));
    }

    #[test]
    fn rows_of_fixed_width_columns_have_one_size() {
        let ints: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
        let fixed: ArrayRef = Arc::new(FixedSizeBinaryArray::new(
            3,
            Buffer::from(vec![0u8; 6]),
            None,
        ));
        let booleans: ArrayRef = Arc::new(BooleanArray::from(vec![true, false]));
        let strings: ArrayRef = Arc::new(StringArray::from(vec!["a", "bbbb"]));
        // 8 bytes of Int64 and 3 of FixedSizeBinary(3). The bits of booleans
        // are not counted.
        let columns = vec![Arc::clone(&ints), fixed, booleans];
        assert_eq!(row_sizes(columns.clone()), (vec![11, 11], 11));
        assert_eq!(SpilledRowSizes::new(&batch(columns)).fixed(), Some(11));
        assert_eq!(
            SpilledRowSizes::new(&batch(vec![ints, strings])).fixed(),
            None
        );
    }

    #[test]
    fn views_count_their_bytes_unless_inlined() {
        let long = "a string longer than twelve";
        let views: ArrayRef = Arc::new(StringViewArray::from(vec!["short", long]));
        let long_row = 16 + long.len();
        assert_eq!(row_sizes(vec![views]), (vec![16, long_row], long_row));
    }

    #[test]
    fn views_sharing_bytes_count_them_for_every_row() {
        // Three views of the same 100 bytes, stored once
        let value = "x".repeat(100);
        let one = StringViewArray::from(vec![value.as_str()]);
        let view = one.views()[0];
        let shared = StringViewArray::new(
            ScalarBuffer::from(vec![view; 3]),
            one.data_buffers().to_vec(),
            None,
        );
        // Compacting before spilling copies the bytes for each view
        assert_eq!(row_sizes(vec![Arc::new(shared)]), (vec![116; 3], 116));
    }

    #[test]
    fn lists_count_their_elements() {
        let list: ArrayRef =
            Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(vec![
                Some(vec![Some(1), Some(2), Some(3)]),
                Some(vec![]),
                Some(vec![Some(4)]),
            ]));
        // An offset plus the elements of the row. The bound is an offset plus
        // the most elements in a row, each of the largest size.
        assert_eq!(row_sizes(vec![Arc::clone(&list)]), (vec![28, 4, 12], 28));
        // A slice keeps the sizes of its own rows
        assert_eq!(row_sizes(vec![list.slice(1, 2)]), (vec![4, 12], 12));
    }

    #[test]
    fn nested_views_count_their_bytes() {
        let values =
            StringViewArray::from(vec!["x".repeat(20), "y".repeat(5), "z".repeat(30)]);
        let list: ArrayRef = Arc::new(ListArray::new(
            Arc::new(Field::new_list_field(DataType::Utf8View, true)),
            OffsetBuffer::new(vec![0, 2, 3].into()),
            Arc::new(values),
            None,
        ));
        // The bound takes two elements, the most in a row, of the largest size
        assert_eq!(
            row_sizes(vec![list]),
            (vec![4 + 36 + 16, 4 + 46], 4 + 2 * 46)
        );
    }

    #[test]
    fn struct_fields_add_up() {
        let fields: ArrayRef = Arc::new(StructArray::from(vec![
            (
                Arc::new(Field::new("a", DataType::Int32, false)),
                Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef,
            ),
            (
                Arc::new(Field::new("b", DataType::Utf8, false)),
                Arc::new(StringArray::from(vec!["", "abc"])) as ArrayRef,
            ),
        ]));
        assert_eq!(row_sizes(vec![fields]), (vec![8, 11], 11));
    }

    #[test]
    fn dictionaries_of_unique_values_count_them() {
        let values = StringArray::from(vec!["a long dictionary value", "b", "cc"]);
        let dictionary: ArrayRef = Arc::new(DictionaryArray::new(
            Int32Array::from(vec![Some(2), None, Some(0)]),
            Arc::new(values),
        ));
        // A 4 byte key, plus the 4 byte offset and the bytes of the value it
        // references. A null key references none.
        let long_row = 4 + 4 + 23;
        assert_eq!(
            row_sizes(vec![Arc::clone(&dictionary)]),
            (vec![4 + 4 + 2, 4, long_row], long_row)
        );
        let sizes = SpilledRowSizes::new(&batch(vec![dictionary]));
        assert_eq!(sizes.compacted_columns(), [0]);
    }

    #[test]
    fn dictionaries_of_shared_values_count_their_keys() {
        // Two keys reference each value, which every batch keeps
        let dictionary: ArrayRef = Arc::new(
            vec![
                "a long dictionary value",
                "b",
                "a long dictionary value",
                "b",
            ]
            .into_iter()
            .collect::<DictionaryArray<Int32Type>>(),
        );
        assert_eq!(row_sizes(vec![Arc::clone(&dictionary)]), (vec![4; 4], 4));
        let sizes = SpilledRowSizes::new(&batch(vec![dictionary]));
        assert!(sizes.compacted_columns().is_empty());
    }

    #[test]
    fn nested_dictionaries_count_their_values() {
        let values = DictionaryArray::new(
            Int32Array::from(vec![0, 1, 2]),
            Arc::new(StringArray::from(vec![
                "x".repeat(20),
                "y".repeat(5),
                "z".repeat(30),
            ])),
        );
        let list: ArrayRef = Arc::new(ListArray::new(
            Arc::new(Field::new_list_field(values.data_type().clone(), true)),
            OffsetBuffer::new(vec![0, 2, 3, 3].into()),
            Arc::new(values),
            None,
        ));
        // An offset, plus a key, an offset and the bytes of each distinct value
        // referenced by the row. The bound is the largest row.
        assert_eq!(
            row_sizes(vec![Arc::clone(&list)]),
            (vec![4 + 28 + 13, 4 + 38, 4], 4 + 28 + 13)
        );
        let sizes = SpilledRowSizes::new(&batch(vec![list]));
        assert_eq!(sizes.compacted_columns(), [0]);
    }

    #[test]
    fn nested_dictionary_repeated_within_group_is_compacted() {
        // Each dictionary value repeats 4 times within its own list row, but no
        // two rows share a value (1 referencing row per value < 2). It must be
        // compacted, and each row counts its distinct dictionary value once.
        let values = DictionaryArray::new(
            Int32Array::from(vec![0, 0, 0, 0, 1, 1, 1, 1]),
            Arc::new(StringArray::from(vec!["a".repeat(20), "b".repeat(30)])),
        );
        let list: ArrayRef = Arc::new(ListArray::new(
            Arc::new(Field::new_list_field(values.data_type().clone(), true)),
            OffsetBuffer::new(vec![0, 4, 8].into()),
            Arc::new(values),
            None,
        ));
        let row0 = 4 + 4 * 4 + (4 + 20);
        let row1 = 4 + 4 * 4 + (4 + 30);
        assert_eq!(row_sizes(vec![Arc::clone(&list)]), (vec![row0, row1], row1));
        let sizes = SpilledRowSizes::new(&batch(vec![list]));
        assert_eq!(sizes.compacted_columns(), [0]);
    }

    #[test]
    fn nested_dictionary_shared_across_groups_stays_shared() {
        // Two rows both reference every value (2 referencing rows per value), so
        // the dictionary stays shared and rows count only list offsets and keys.
        let values = DictionaryArray::new(
            Int32Array::from(vec![0, 1, 0, 1]),
            Arc::new(StringArray::from(vec!["a".repeat(20), "b".repeat(30)])),
        );
        let list: ArrayRef = Arc::new(ListArray::new(
            Arc::new(Field::new_list_field(values.data_type().clone(), true)),
            OffsetBuffer::new(vec![0, 2, 4].into()),
            Arc::new(values),
            None,
        ));
        assert_eq!(
            row_sizes(vec![Arc::clone(&list)]),
            (vec![4 + 2 * 4, 4 + 2 * 4], 4 + 2 * 4)
        );
        let sizes = SpilledRowSizes::new(&batch(vec![list]));
        assert!(sizes.compacted_columns().is_empty());
    }

    #[test]
    fn sliced_and_nullable_nested_dictionaries() {
        // Sliced List<Dictionary> with a null list row and a null dictionary key
        // inside the kept slice.
        let values = DictionaryArray::new(
            Int32Array::from(vec![Some(0), Some(1), None, Some(1)]),
            Arc::new(StringArray::from(vec!["a".repeat(10), "b".repeat(25)])),
        );
        let list = ListArray::new(
            Arc::new(Field::new_list_field(values.data_type().clone(), true)),
            OffsetBuffer::new(vec![0, 2, 2, 4].into()),
            Arc::new(values),
            Some(NullBuffer::from(vec![true, false, true])),
        );
        let sliced: ArrayRef = Arc::new(list.slice(1, 2));
        let row_null = 4;
        let row_val = 4 + 2 * 4 + (4 + 25);
        assert_eq!(
            row_sizes(vec![Arc::clone(&sliced)]),
            (vec![row_null, row_val], row_val)
        );
        assert_eq!(
            SpilledRowSizes::new(&batch(vec![sliced])).compacted_columns(),
            [0]
        );

        // Sliced FixedSizeList<Dictionary>: values are already sliced to row 0.
        let fsl_values = DictionaryArray::new(
            Int32Array::from(vec![0, 0, 1, 1]),
            Arc::new(StringArray::from(vec!["x".repeat(5), "y".repeat(40)])),
        );
        let fsl = arrow::array::FixedSizeListArray::new(
            Arc::new(Field::new_list_field(fsl_values.data_type().clone(), true)),
            2,
            Arc::new(fsl_values),
            None,
        );
        let sliced_fsl: ArrayRef = Arc::new(fsl.slice(1, 1));
        let expected = 2 * 4 + (4 + 40);
        assert_eq!(
            row_sizes(vec![Arc::clone(&sliced_fsl)]),
            (vec![expected], expected)
        );
        assert_eq!(
            SpilledRowSizes::new(&batch(vec![sliced_fsl])).compacted_columns(),
            [0]
        );

        // Null FixedSizeList<Dictionary> row with valid underlying keys still
        // counts the referenced dictionary values retained by dictionary GC.
        let null_fsl_values = DictionaryArray::new(
            Int32Array::from(vec![0, 0, 1, 1]),
            Arc::new(StringArray::from(vec!["p".repeat(15), "q".repeat(35)])),
        );
        let null_fsl: ArrayRef = Arc::new(arrow::array::FixedSizeListArray::new(
            Arc::new(Field::new_list_field(
                null_fsl_values.data_type().clone(),
                true,
            )),
            2,
            Arc::new(null_fsl_values),
            Some(NullBuffer::from(vec![false, true])),
        ));
        let null_row = 2 * 4 + (4 + 15);
        let valid_row = 2 * 4 + (4 + 35);
        assert_eq!(
            row_sizes(vec![Arc::clone(&null_fsl)]),
            (vec![null_row, valid_row], valid_row)
        );
        let col_size = ColumnSize::new(null_fsl.as_ref());
        assert_eq!(col_size.rows(0, 2), null_row + valid_row);
    }

    #[test]
    fn empty_nested_dictionaries_count_nothing() {
        // The values of null lists are an empty dictionary, without values
        let dictionary =
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
        let list: ArrayRef = Arc::new(ListArray::new_null(
            Arc::new(Field::new_list_field(dictionary, true)),
            2,
        ));
        assert_eq!(row_sizes(vec![list]), (vec![4, 4], 4));
    }

    #[test]
    fn nested_dictionary_dominant_shared_value_stays_shared() {
        // 128 rows [0, 0, i, i] where value 0 is 1 MiB and values 1..=128 are short.
        // Distinct row references (256) < 2 * 129, but compacting would duplicate
        // the dominant 1 MiB value across every chunk (~128 MiB vs ~1 MiB).
        let num_rows = 128usize;
        let mut dict_values = Vec::with_capacity(num_rows + 1);
        dict_values.push("x".repeat(1024 * 1024));
        for i in 1..=num_rows {
            dict_values.push(format!("v{i}"));
        }
        let mut keys = Vec::with_capacity(num_rows * 4);
        let mut offsets = Vec::with_capacity(num_rows + 1);
        offsets.push(0i32);
        for i in 1..=num_rows {
            keys.extend_from_slice(&[0, 0, i as i32, i as i32]);
            offsets.push((i * 4) as i32);
        }
        let values = DictionaryArray::new(
            Int32Array::from(keys),
            Arc::new(StringArray::from(dict_values)),
        );
        let list: ArrayRef = Arc::new(ListArray::new(
            Arc::new(Field::new_list_field(values.data_type().clone(), true)),
            OffsetBuffer::new(offsets.into()),
            Arc::new(values),
            None,
        ));
        let sizes = SpilledRowSizes::new(&batch(vec![list]));
        assert!(sizes.compacted_columns().is_empty());
    }

    #[test]
    fn sliced_large_list_dictionary_counts_8_byte_offsets_and_retained_values() {
        use arrow::array::LargeListArray;

        // Distinct string lengths before the slice (100, 50) and within the slice (17).
        let values = DictionaryArray::new(
            Int32Array::from(vec![0, 1, 2, 2]),
            Arc::new(StringArray::from(vec![
                "a".repeat(100),
                "b".repeat(50),
                "c".repeat(17),
            ])),
        );
        let list = LargeListArray::new(
            Arc::new(Field::new_list_field(values.data_type().clone(), true)),
            OffsetBuffer::new(vec![0i64, 2, 4].into()),
            Arc::new(values),
            None,
        );
        // Slice starting at row 1 (nonzero child offset = 2).
        let sliced: ArrayRef = Arc::new(list.slice(1, 1));
        // 8-byte LargeList offset + 2 * 4-byte Int32 keys + (4-byte Utf8 offset + 17 bytes).
        let expected = 8 + 2 * 4 + (4 + 17);
        assert_eq!(
            row_sizes(vec![Arc::clone(&sliced)]),
            (vec![expected], expected)
        );
        let b = batch(vec![sliced]);
        assert_eq!(SpilledRowSizes::new(&b).compacted_columns(), [0]);
        assert_eq!(referenced_batch_memory_size(&b), expected);
    }

    #[test]
    fn referenced_batch_memory_size_counts_distinct_dictionary_values_and_slices() {
        // 127 rows referencing 64 dictionary values of 256 KiB each:
        // 63 values referenced by 2 rows each, 1 value referenced by 1 row.
        let value_len = 256 * 1024;
        let num_values = 64usize;
        let num_rows = 127usize;
        let dict_values: Vec<String> = (0..num_values)
            .map(|i| format!("{i:04}{}", "x".repeat(value_len - 4)))
            .collect();
        let keys: Vec<i32> = (0..num_rows).map(|r| (r % num_values) as i32).collect();
        let offsets: Vec<i32> = (0..=num_rows as i32).collect();
        let values = DictionaryArray::new(
            Int32Array::from(keys),
            Arc::new(StringArray::from(dict_values)),
        );
        let list: ArrayRef = Arc::new(ListArray::new(
            Arc::new(Field::new_list_field(values.data_type().clone(), true)),
            OffsetBuffer::new(offsets.into()),
            Arc::new(values),
            None,
        ));
        let full = batch(vec![list]);
        // Live batch holds 64 distinct values (~16 MiB), not 127 (~32 MiB).
        let expected_full = num_rows * 4 + num_rows * 4 + num_values * (4 + value_len);
        assert_eq!(referenced_batch_memory_size(&full), expected_full);

        // A 1-row zero-copy slice only counts its own referenced dictionary value.
        let sliced = full.slice(10, 1);
        let expected_slice = 4 + 4 + (4 + value_len);
        assert_eq!(referenced_batch_memory_size(&sliced), expected_slice);
    }

    #[test]
    fn nested_dictionary_all_null_keys_compacts_unused_values() {
        // 128 rows with null dictionary keys and 128 unused 192 KiB values (~24 MiB).
        // When both referenced_value_bytes and compacted_value_bytes are 0, the
        // column must still be compacted so unused dictionary values are dropped.
        let num_rows = 128usize;
        let dict_values: Vec<String> = (0..num_rows)
            .map(|i| format!("{i:04}{}", "x".repeat(192 * 1024 - 4)))
            .collect();
        let keys = Int32Array::from(vec![None; num_rows]);
        let offsets: Vec<i32> = (0..=num_rows as i32).collect();
        let values = DictionaryArray::new(keys, Arc::new(StringArray::from(dict_values)));
        let list: ArrayRef = Arc::new(ListArray::new(
            Arc::new(Field::new_list_field(values.data_type().clone(), true)),
            OffsetBuffer::new(offsets.into()),
            Arc::new(values),
            None,
        ));
        let b = batch(vec![list]);
        let sizes = SpilledRowSizes::new(&b);
        assert_eq!(sizes.compacted_columns(), [0]);
        assert_eq!(sizes.row(0), 4 + 4);

        let compacted = crate::spill::gc_columns(&b, sizes.compacted_columns()).unwrap();
        let compacted_list = compacted
            .column(0)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        let compacted_dict = compacted_list.values().as_any_dictionary();
        assert_eq!(compacted_dict.keys().null_count(), num_rows);
        assert_eq!(compacted_dict.values().len(), 0);
        assert!(
            datafusion_common::utils::memory::get_record_batch_memory_size(&compacted)
                < 16 * 1024
        );
    }

    #[test]
    fn nested_dictionary_byte_weighted_threshold_boundary() {
        // 4 rows over 3 dictionary values (row_value_refs = 4 < 2 * 3 = 6):
        // rows 0..3 share value 0 (size S), row 3 uses value 1 (size U).
        // referenced_value_bytes = S + U, compacted_value_bytes = 3 * S + U.
        // Guard triggers iff 3 * S + U >= 2 * (S + U) <=> S >= U.
        let make_list = |shared_len: usize, unique_len: usize| -> RecordBatch {
            let dict_values = StringArray::from(vec![
                "s".repeat(shared_len),
                "u".repeat(unique_len),
                "z".to_string(),
            ]);
            let values = DictionaryArray::new(
                Int32Array::from(vec![0, 0, 0, 1]),
                Arc::new(dict_values),
            );
            let list: ArrayRef = Arc::new(ListArray::new(
                Arc::new(Field::new_list_field(values.data_type().clone(), true)),
                OffsetBuffer::new(vec![0, 1, 2, 3, 4].into()),
                Arc::new(values),
                None,
            ));
            batch(vec![list])
        };

        // Just below 2x: S = 100 (val_bytes = 104), U = 101 (val_bytes = 105)
        // referenced = 209, compacted = 417 < 418 -> compacted.
        assert_eq!(
            SpilledRowSizes::new(&make_list(100, 101)).compacted_columns(),
            [0]
        );
        // Exactly at 2x: S = 100 (val_bytes = 104), U = 100 (val_bytes = 104)
        // referenced = 208, compacted = 416 == 2 * 208 -> stays shared.
        assert!(
            SpilledRowSizes::new(&make_list(100, 100))
                .compacted_columns()
                .is_empty()
        );
    }

    #[test]
    fn referenced_batch_memory_size_top_level_and_sliced_dictionary() {
        // Top-level shared dictionary: 4 rows referencing 2 values of 100 and 200 bytes.
        // Unused value 2 (1000 bytes) must not be charged.
        let dict_values =
            StringArray::from(vec!["a".repeat(100), "b".repeat(200), "c".repeat(1000)]);
        let dict: ArrayRef = Arc::new(DictionaryArray::new(
            Int32Array::from(vec![Some(0), Some(1), Some(0), None]),
            Arc::new(dict_values),
        ));
        let full = batch(vec![dict]);
        // 4 * 4-byte keys + distinct referenced values (4 + 100) + (4 + 200)
        assert_eq!(
            referenced_batch_memory_size(&full),
            4 * 4 + (4 + 100) + (4 + 200)
        );
        // Slice [2..4] references only value 0 and a null key.
        let sliced = full.slice(2, 2);
        assert_eq!(referenced_batch_memory_size(&sliced), 2 * 4 + (4 + 100));
    }
}
