// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Utilities for building InList expressions from hash join build side data

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, StructArray};
use arrow::datatypes::{Field, FieldRef, Fields};
use arrow_schema::DataType;
use arrow_select::dictionary::garbage_collect_any_dictionary;
use datafusion_common::Result;

use crate::byte_view::compact_view_array;

pub(super) fn build_struct_fields(data_types: &[DataType]) -> Result<Fields> {
    data_types
        .iter()
        .enumerate()
        .map(|(i, dt)| Ok(Field::new(format!("c{i}"), dt.clone(), true)))
        .collect()
}

/// Builds InList values from join key column arrays.
///
/// If `join_key_arrays` is:
/// 1. A single array, let's say Int32, this will produce a flat
///    InList expression where the lookup is expected to be scalar Int32 values,
///    that is: this will produce `IN LIST (1, 2, 3)` expected to be used as `2 IN LIST (1, 2, 3)`.
/// 2. An Int32 array and a Utf8 array, this will produce a Struct InList expression
///    where the lookup is expected to be Struct values with two fields (Int32, Utf8),
///    that is: this will produce `IN LIST ((1, "a"), (2, "b"))` expected to be used as `(2, "b") IN LIST ((1, "a"), (2, "b"))`.
///    The field names of the struct are auto-generated as "c0", "c1", ... and should match the struct expression used in the join keys.
///
/// Note that this function does not deduplicate values - deduplication will happen later
/// when building an InList expression from this array via `InListExpr::try_new_from_array`.
///
/// Returns `None` if the estimated size exceeds `max_size_bytes` or if the number of rows
/// exceeds `max_distinct_values`.
pub(super) fn build_struct_inlist_values(
    join_key_arrays: &[ArrayRef],
) -> Result<Option<ArrayRef>> {
    // Build the source array/struct
    let source_array: ArrayRef = if join_key_arrays.len() == 1 {
        // Single column: use directly
        Arc::clone(&join_key_arrays[0])
    } else {
        // Multi-column: build StructArray once from all columns
        let fields = build_struct_fields(
            &join_key_arrays
                .iter()
                .map(|arr| arr.data_type().clone())
                .collect::<Vec<_>>(),
        )?;

        // Compact each column so 1-row `ScalarValue::Struct` slices built by
        // `InListExpr::try_new_from_array` do not pin concatenated build-side
        // view buffers or unused dictionary values across pruning passes.
        let arrays_with_fields: Vec<(FieldRef, ArrayRef)> = fields
            .iter()
            .cloned()
            .zip(join_key_arrays.iter())
            .map(|(field, arr)| Ok((field, compact_inlist_column(arr)?)))
            .collect::<Result<Vec<_>>>()?;

        Arc::new(StructArray::from(arrays_with_fields))
    };

    Ok(Some(source_array))
}

/// Compacts a multi-column `StructArray` `IN` list after concatenating
/// per-partition lists so shared view buffers and unused dictionary values are
/// not retained per entry.
pub(super) fn compact_struct_inlist_array(array: &ArrayRef) -> Result<ArrayRef> {
    let Some(struct_array) = array.as_struct_opt() else {
        return Ok(Arc::clone(array));
    };

    let mut mutated = false;
    let mut compacted_columns = Vec::with_capacity(struct_array.num_columns());
    for col in struct_array.columns() {
        let compacted = compact_inlist_column(col)?;
        mutated |= !Arc::ptr_eq(&compacted, col);
        compacted_columns.push(compacted);
    }

    if !mutated {
        return Ok(Arc::clone(array));
    }

    Ok(Arc::new(StructArray::try_new(
        struct_array.fields().clone(),
        compacted_columns,
        struct_array.nulls().cloned(),
    )?))
}

fn compact_inlist_column(array: &ArrayRef) -> Result<ArrayRef> {
    match array.data_type() {
        DataType::Utf8View => Ok(match compact_view_array(array.as_string_view(), 0) {
            Some(compacted) => Arc::new(compacted) as ArrayRef,
            None => Arc::clone(array),
        }),
        DataType::BinaryView => Ok(match compact_view_array(array.as_binary_view(), 0) {
            Some(compacted) => Arc::new(compacted) as ArrayRef,
            None => Arc::clone(array),
        }),
        DataType::Dictionary(_, _) => {
            let dictionary = array.as_any_dictionary();
            let gc_holder = (dictionary.values().len() > dictionary.len())
                .then(|| garbage_collect_any_dictionary(dictionary))
                .transpose()?;
            let active = gc_holder
                .as_ref()
                .map(|arr| arr.as_any_dictionary())
                .unwrap_or(dictionary);
            let shrunk =
                gc_holder.is_some() && active.values().len() < dictionary.values().len();
            let compacted_values = compact_inlist_column(active.values())?;
            let values_mutated = !Arc::ptr_eq(&compacted_values, active.values());
            if !shrunk && !values_mutated {
                return Ok(Arc::clone(array));
            }
            #[expect(clippy::disallowed_methods)]
            Ok(active.with_values(compacted_values))
        }
        DataType::Struct(_) => compact_struct_inlist_array(array),
        _ => Ok(Arc::clone(array)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{
        DictionaryArray, Int8Array, Int32Array, StringArray, StringDictionaryBuilder,
    };

    #[test]
    fn test_build_single_column_inlist_array() {
        let array = Arc::new(Int32Array::from(vec![1, 2, 3, 2, 1])) as ArrayRef;
        let result = build_struct_inlist_values(std::slice::from_ref(&array))
            .unwrap()
            .unwrap();

        assert!(array.eq(&result));
    }

    #[test]
    fn test_build_multi_column_inlist() {
        let array1 = Arc::new(Int32Array::from(vec![1, 2, 3, 2, 1])) as ArrayRef;
        let array2 =
            Arc::new(StringArray::from(vec!["a", "b", "c", "b", "a"])) as ArrayRef;

        let result = build_struct_inlist_values(&[array1, array2])
            .unwrap()
            .unwrap();

        assert_eq!(
            *result.data_type(),
            DataType::Struct(
                build_struct_fields(&[DataType::Int32, DataType::Utf8]).unwrap()
            )
        );
    }

    #[test]
    fn test_build_multi_column_inlist_with_dictionary() {
        let mut builder = StringDictionaryBuilder::<arrow::datatypes::Int8Type>::new();
        builder.append_value("foo");
        builder.append_value("foo");
        builder.append_value("foo");
        let dict_array = Arc::new(builder.finish()) as ArrayRef;

        let int_array = Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef;

        let result = build_struct_inlist_values(&[dict_array, int_array])
            .unwrap()
            .unwrap();

        assert_eq!(result.len(), 3);
        assert_eq!(
            *result.data_type(),
            DataType::Struct(
                build_struct_fields(&[
                    DataType::Dictionary(
                        Box::new(DataType::Int8),
                        Box::new(DataType::Utf8)
                    ),
                    DataType::Int32
                ])
                .unwrap()
            )
        );
    }

    #[test]
    fn test_build_single_column_dictionary_inlist() {
        let keys = Int8Array::from(vec![0i8, 0, 0]);
        let values = Arc::new(StringArray::from(vec!["foo"]));
        let dict_array = Arc::new(DictionaryArray::new(keys, values)) as ArrayRef;

        let result = build_struct_inlist_values(std::slice::from_ref(&dict_array))
            .unwrap()
            .unwrap();

        assert_eq!(result.len(), 3);
        assert_eq!(result.data_type(), dict_array.data_type());
    }

    fn concat_cast_utf8_views(batches: &[Vec<&str>]) -> ArrayRef {
        let arrays: Vec<ArrayRef> = batches
            .iter()
            .map(|batch| {
                let s = Arc::new(StringArray::from(batch.clone())) as ArrayRef;
                arrow::compute::cast(&s, &DataType::Utf8View).unwrap()
            })
            .collect();
        let refs: Vec<&dyn Array> = arrays.iter().map(|a| a.as_ref()).collect();
        arrow::compute::concat(&refs).unwrap()
    }

    #[test]
    fn test_build_multi_column_inlist_compacts_inline_utf8_view() {
        let batches: Vec<Vec<&str>> = (0..10).map(|_| vec!["k0001", "k0002"]).collect();
        let view_array = concat_cast_utf8_views(&batches);
        assert_eq!(view_array.as_string_view().data_buffers().len(), 10);

        let int_array = Arc::new(Int32Array::from_iter_values(0..view_array.len() as i32))
            as ArrayRef;
        let result = build_struct_inlist_values(&[view_array, int_array])
            .unwrap()
            .unwrap();

        let struct_arr = result.as_struct();
        let compacted_view = struct_arr.column(0).as_string_view();
        assert!(compacted_view.data_buffers().is_empty());
        assert_eq!(compacted_view.len(), 20);
        assert_eq!(compacted_view.value(0), "k0001");
        assert_eq!(compacted_view.value(19), "k0002");
    }

    #[test]
    fn test_build_multi_column_inlist_compacts_long_utf8_view() {
        let owned: Vec<Vec<String>> = (0..10)
            .map(|i| {
                vec![
                    format!("long-key-value-{i:04}-a"),
                    format!("long-key-value-{i:04}-b"),
                ]
            })
            .collect();
        let slices: Vec<Vec<&str>> = owned
            .iter()
            .map(|v| v.iter().map(String::as_str).collect())
            .collect();
        let view_array = concat_cast_utf8_views(&slices);
        assert_eq!(view_array.as_string_view().data_buffers().len(), 10);

        let int_array = Arc::new(Int32Array::from_iter_values(0..view_array.len() as i32))
            as ArrayRef;
        let result = build_struct_inlist_values(&[Arc::clone(&view_array), int_array])
            .unwrap()
            .unwrap();

        let struct_arr = result.as_struct();
        let compacted_view = struct_arr.column(0).as_string_view();
        assert_eq!(compacted_view.data_buffers().len(), 1);
        assert_eq!(compacted_view.len(), view_array.len());
        assert_eq!(compacted_view.value(0), "long-key-value-0000-a");
        assert_eq!(compacted_view.value(19), "long-key-value-0009-b");
    }

    #[test]
    fn test_build_multi_column_inlist_compacts_binary_view() {
        use arrow::array::BinaryArray;

        let inline_arrays: Vec<ArrayRef> = (0..5)
            .map(|_| {
                let b = Arc::new(BinaryArray::from_vec(vec![b"abc", b"def"])) as ArrayRef;
                arrow::compute::cast(&b, &DataType::BinaryView).unwrap()
            })
            .collect();
        let inline_refs: Vec<&dyn Array> =
            inline_arrays.iter().map(|a| a.as_ref()).collect();
        let inline_view = arrow::compute::concat(&inline_refs).unwrap();
        assert_eq!(inline_view.as_binary_view().data_buffers().len(), 5);

        let int_array =
            Arc::new(Int32Array::from_iter_values(0..inline_view.len() as i32))
                as ArrayRef;
        let result = build_struct_inlist_values(&[inline_view, int_array])
            .unwrap()
            .unwrap();
        assert!(
            result
                .as_struct()
                .column(0)
                .as_binary_view()
                .data_buffers()
                .is_empty()
        );

        let long_arrays: Vec<ArrayRef> = (0..5)
            .map(|i| {
                let s1 = format!("long-binary-payload-{i:04}");
                let s2 = format!("long-binary-other---{i:04}");
                let b =
                    Arc::new(BinaryArray::from_vec(vec![s1.as_bytes(), s2.as_bytes()]))
                        as ArrayRef;
                arrow::compute::cast(&b, &DataType::BinaryView).unwrap()
            })
            .collect();
        let long_refs: Vec<&dyn Array> = long_arrays.iter().map(|a| a.as_ref()).collect();
        let long_view = arrow::compute::concat(&long_refs).unwrap();
        assert_eq!(long_view.as_binary_view().data_buffers().len(), 5);

        let int_array =
            Arc::new(Int32Array::from_iter_values(0..long_view.len() as i32)) as ArrayRef;
        let result = build_struct_inlist_values(&[long_view, int_array])
            .unwrap()
            .unwrap();
        assert_eq!(
            result
                .as_struct()
                .column(0)
                .as_binary_view()
                .data_buffers()
                .len(),
            1
        );
    }

    #[test]
    fn test_build_multi_column_inlist_preserves_shared_bytes_views() {
        // 20 rows sharing a single 29-byte string in buffer 0 (`total_buffer_bytes_used` = 580 > 29),
        // concatenated with an unused second buffer (via slice). Compaction must drop the
        // unused buffer without calling `gc()`, which would duplicate the 29 bytes 20 times.
        let single = concat_cast_utf8_views(&[vec!["shared-long-string-0123456789"]]);
        let shared =
            arrow::compute::take(&single, &Int32Array::from(vec![0; 20]), None).unwrap();
        let extra = concat_cast_utf8_views(&[vec!["unused-long-string-0123456789"]]);
        let combined =
            arrow::compute::concat(&[shared.as_ref(), extra.as_ref()]).unwrap();
        let sliced = combined.slice(0, 20);
        assert_eq!(sliced.as_string_view().data_buffers().len(), 2);

        let int_array = Arc::new(Int32Array::from_iter_values(0..20)) as ArrayRef;
        let result = build_struct_inlist_values(&[sliced, int_array])
            .unwrap()
            .unwrap();

        let compacted = result.as_struct().column(0).as_string_view();
        assert_eq!(compacted.data_buffers().len(), 1);
        assert_eq!(compacted.data_buffers()[0].len(), 29);
    }

    #[test]
    fn test_build_multi_column_inlist_compacts_dictionary_of_utf8_view() {
        let batches: Vec<Vec<&str>> = (0..5)
            .map(|i| match i {
                0 => vec!["long-dict-value-0000", "long-dict-value-0001"],
                1 => vec!["long-dict-value-0002", "long-dict-value-0003"],
                2 => vec!["long-dict-value-0004", "long-dict-value-0005"],
                3 => vec!["long-dict-value-0006", "long-dict-value-0007"],
                _ => vec!["long-dict-value-0008", "long-dict-value-0009"],
            })
            .collect();
        let values = concat_cast_utf8_views(&batches);
        assert_eq!(values.as_string_view().data_buffers().len(), 5);

        let keys = Int32Array::from(vec![0, 5]);
        let dict_array = Arc::new(DictionaryArray::new(keys, values)) as ArrayRef;
        let int_array = Arc::new(Int32Array::from(vec![10, 20])) as ArrayRef;

        let result = build_struct_inlist_values(&[dict_array, int_array])
            .unwrap()
            .unwrap();

        let struct_arr = result.as_struct();
        let compacted_dict = struct_arr.column(0).as_any_dictionary();
        assert_eq!(compacted_dict.values().len(), 2);
        let compacted_values = compacted_dict.values().as_string_view();
        assert_eq!(compacted_values.data_buffers().len(), 1);
        assert_eq!(compacted_values.value(0), "long-dict-value-0000");
        assert_eq!(compacted_values.value(1), "long-dict-value-0005");
    }
}
