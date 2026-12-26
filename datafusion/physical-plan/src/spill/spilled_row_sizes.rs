// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Per-row sizes of a batch once it is written to a spill file.

use arrow::array::{AnyDictionaryArray, Array, AsArray, RecordBatch};
use arrow::datatypes::DataType;

/// Estimates how many bytes each row of a batch takes once written to a spill
/// file, where columns are compacted via [`arrow::compute::minify`].
///
/// Uses [`arrow::compute::row_sizes`] for all columns except dense shared
/// dictionaries (where fewer than half the keys are unique), which charge only
/// their key width because consecutive batches can share the dictionary.
pub(crate) struct SpilledRowSizes {
    /// Per-row byte sizes across all columns
    rows: Vec<u64>,
    /// Fixed row size when every row has the same size
    fixed: Option<usize>,
    /// Maximum size in bytes of any row
    max_row: usize,
    /// See [`Self::compacted_columns`]
    compacted_columns: Vec<usize>,
}

impl SpilledRowSizes {
    pub(crate) fn new(batch: &RecordBatch) -> Self {
        let mut rows = vec![0u64; batch.num_rows()];
        let mut compacted_columns = vec![];
        let mut all_fixed = true;

        for (index, column) in batch.columns().iter().enumerate() {
            if has_compacted_dictionary(column.as_ref()) {
                compacted_columns.push(index);
            }
            if let DataType::Dictionary(key, _) = column.data_type()
                && !should_compact(column.as_any_dictionary())
            {
                let width = key.primitive_width().unwrap_or_default() as u64;
                for size in &mut rows {
                    *size = size.saturating_add(width);
                }
                continue;
            }
            if !is_fixed_width(column.data_type()) {
                all_fixed = false;
            }
            let _ = arrow::compute::row_sizes(column.as_ref(), &mut rows);
        }

        let max_row = rows.iter().copied().max().unwrap_or_default() as usize;
        let fixed =
            all_fixed.then(|| rows.first().copied().unwrap_or_default() as usize);

        Self {
            rows,
            fixed,
            max_row,
            compacted_columns,
        }
    }

    /// Returns the size in bytes of row `row`.
    pub(crate) fn row(&self, row: usize) -> usize {
        self.rows[row] as usize
    }

    /// Returns the size in bytes of every row, if they all have the same size.
    pub(crate) fn fixed(&self) -> Option<usize> {
        self.fixed
    }

    /// Returns an upper bound on the size in bytes of any row.
    pub(crate) fn max_row(&self) -> usize {
        self.max_row
    }

    /// Returns the columns with dictionaries whose values are mostly unique.
    /// Their rows count the values their keys reference, so batches taken
    /// from them must be compacted to hold only those values (see
    /// [`super::gc_columns`]).
    pub(crate) fn compacted_columns(&self) -> &[usize] {
        &self.compacted_columns
    }
}

fn is_fixed_width(data_type: &DataType) -> bool {
    match data_type {
        DataType::Null | DataType::Boolean | DataType::FixedSizeBinary(_) => true,
        DataType::FixedSizeList(field, _) => is_fixed_width(field.data_type()),
        DataType::Struct(fields) => {
            fields.iter().all(|f| is_fixed_width(f.data_type()))
        }
        dt => dt.primitive_width().is_some(),
    }
}

fn has_compacted_dictionary(array: &dyn Array) -> bool {
    match array.data_type() {
        DataType::Dictionary(_, _) => should_compact(array.as_any_dictionary()),
        DataType::List(_) => has_compacted_dictionary(array.as_list::<i32>().values()),
        DataType::LargeList(_) => {
            has_compacted_dictionary(array.as_list::<i64>().values())
        }
        DataType::Map(_, _) => has_compacted_dictionary(array.as_map().entries()),
        DataType::FixedSizeList(_, _) => {
            has_compacted_dictionary(array.as_fixed_size_list().values())
        }
        DataType::Struct(_) => array
            .as_struct()
            .columns()
            .iter()
            .any(|c| has_compacted_dictionary(c.as_ref())),
        _ => false,
    }
}

/// Returns whether to compact the batches of `dictionary`, which is when fewer
/// than two keys reference each of its values on average (see
/// [`SpilledRowSizes::compacted_columns`]).
fn should_compact(dictionary: &dyn AnyDictionaryArray) -> bool {
    let keys = dictionary.keys();
    keys.len() - keys.null_count() < 2 * dictionary.values().len()
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{
        ArrayRef, BooleanArray, DictionaryArray, FixedSizeBinaryArray, Int32Array,
        Int64Array, ListArray, StringArray, StringViewArray, StructArray,
    };
    use arrow::buffer::{Buffer, OffsetBuffer, ScalarBuffer};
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
        // 8 bytes of Int64, 3 of FixedSizeBinary(3), plus 1 byte for the boolean
        // bitmap charged to row 0 by `arrow::compute::row_sizes`.
        let columns = vec![Arc::clone(&ints), fixed, booleans];
        assert_eq!(row_sizes(columns.clone()), (vec![12, 11], 12));
        assert_eq!(SpilledRowSizes::new(&batch(columns)).fixed(), Some(12));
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
        assert_eq!(row_sizes(vec![list]), (vec![4 + 36 + 16, 4 + 46], 4 + 36 + 16));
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
        // references (and 1 byte of null bitmap on row 0). A null key references none.
        let long_row = 4 + 4 + 23;
        assert_eq!(
            row_sizes(vec![Arc::clone(&dictionary)]),
            (vec![4 + 4 + 2 + 1, 4, long_row], long_row)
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
        assert_eq!(
            row_sizes(vec![Arc::clone(&list)]),
            (vec![4 + 28 + 13, 4 + 38, 4], 4 + 28 + 13)
        );
        let sizes = SpilledRowSizes::new(&batch(vec![list]));
        assert_eq!(sizes.compacted_columns(), [0]);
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
        // 4 bytes per offset plus 1 byte of null bitmap on row 0
        assert_eq!(row_sizes(vec![list]), (vec![5, 4], 5));
    }
}
