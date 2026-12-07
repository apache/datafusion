// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use super::GroupValuesColumn;
use arrow::array::{Array, ArrayRef, AsArray, UInt64Array};
use arrow::compute::take;
use arrow::downcast_dictionary_array;
use datafusion_common::Result;
use datafusion_common::utils::MAX_DICTIONARY_VALUES_PER_ROW;

impl<const STREAMING: bool> GroupValuesColumn<STREAMING> {
    /// Initializes a single dictionary column from one representative of each
    /// referenced key instead of allocating scratch for the full input batch.
    #[cold]
    #[inline(never)]
    pub(super) fn probe_compact_dictionary_bootstrap(
        &mut self,
        column: &ArrayRef,
        groups: &mut Vec<usize>,
    ) -> Result<bool> {
        let release_scratch = self.group_values[0].is_empty();
        let Some(compact) = compact_dictionary_bootstrap(column)? else {
            return Ok(false);
        };

        self.vectorized_intern::<true>(std::slice::from_ref(&compact), groups)?;
        if !self.group_values[0].try_map_dictionary_groups(column, groups) {
            return Ok(false);
        }

        // Release batch scratch once per empty-to-nonempty accumulation cycle.
        // Later compact batches retain their small buffers for reuse.
        if release_scratch {
            self.vectorized_operation_buffers.clear_shrink(0);
            self.hashes_buffer.clear();
            self.hashes_buffer.shrink_to_fit();
        }
        Ok(true)
    }
}

fn dictionary_compaction_is_worthwhile(array: &ArrayRef) -> bool {
    let Some(dictionary) = array.as_any_dictionary_opt() else {
        return false;
    };
    let max_compact_rows = dictionary.values().len().saturating_add(1);
    !array.is_empty() && max_compact_rows.saturating_mul(2) < array.len()
}

/// Returns one row for each referenced dictionary key, plus one null key.
#[cold]
#[inline(never)]
fn compact_dictionary_bootstrap(array: &ArrayRef) -> Result<Option<ArrayRef>> {
    let Some(dictionary) = array.as_any_dictionary_opt() else {
        return Ok(None);
    };
    if !dictionary_compaction_is_worthwhile(array) {
        return Ok(None);
    }
    let values_len = dictionary.values().len();

    let mut seen = vec![false; values_len];
    let mut saw_null = false;
    let mut rows = Vec::new();
    let array_ref = array.as_ref();
    downcast_dictionary_array! {
        array_ref => {
            for row in 0..array.len() {
                match array_ref.key(row) {
                    Some(key) if !seen[key] => {
                        seen[key] = true;
                        rows.push(row as u64);
                    }
                    None if !saw_null => {
                        saw_null = true;
                        rows.push(row as u64);
                    }
                    _ => {}
                }
            }
        },
        _ => unreachable!("checked dictionary array"),
    }

    // Preserve the values-to-rows bound used by dictionary hash creation while
    // keeping the bootstrap far smaller than the original batch.
    let min_rows = values_len.div_ceil(MAX_DICTIONARY_VALUES_PER_ROW);
    if rows.len() < min_rows {
        debug_assert!(!rows.is_empty());
        rows.resize(min_rows, rows[0]);
    }
    let rows = UInt64Array::from(rows);
    Ok(Some(take(array.as_ref(), &rows, None)?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::aggregates::group_values::GroupValues;
    use arrow::array::{DictionaryArray, Int8Array, StringArray};
    use arrow::datatypes::{DataType, Field, Int8Type, Schema};
    use std::sync::Arc;

    #[test]
    fn compact_bootstrap_avoids_full_batch_scratch() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "category",
            DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8)),
            true,
        )]));
        let dictionary = |values| -> ArrayRef {
            let keys = (0..8192)
                .map(|row| match row % 4 {
                    0 => Some(0),
                    1 => Some(1),
                    2 => Some(2),
                    _ => None,
                })
                .collect::<Vec<_>>();
            Arc::new(DictionaryArray::<Int8Type>::new(
                Int8Array::from(keys),
                values,
            ))
        };

        let mut group_values = GroupValuesColumn::<false>::try_new(schema).unwrap();
        let mut groups = vec![];
        let values: ArrayRef =
            Arc::new(StringArray::from(vec![Some("same"), Some("same"), None]));
        group_values
            .intern(&[dictionary(values)], &mut groups)
            .unwrap();

        let expected = (0..8192)
            .map(|row| if row % 4 < 2 { 0 } else { 1 })
            .collect::<Vec<_>>();
        assert_eq!(groups, expected);
        assert_eq!(group_values.len(), 2);
        assert_eq!(group_values.hashes_buffer.capacity(), 0);
        let buffers = &group_values.vectorized_operation_buffers;
        assert_eq!(buffers.append_row_indices.capacity(), 0);
        assert_eq!(buffers.equal_to_row_indices.capacity(), 0);
        assert_eq!(buffers.equal_to_group_indices.capacity(), 0);
        assert_eq!(buffers.equal_to_results.capacity(), 0);
        assert_eq!(buffers.remaining_row_indices.capacity(), 0);

        let values: ArrayRef =
            Arc::new(StringArray::from(vec![Some("next"), Some("next"), None]));
        group_values
            .intern(&[dictionary(values)], &mut groups)
            .unwrap();
        assert!(group_values.hashes_buffer.capacity() > 0);
        assert!(group_values.hashes_buffer.capacity() < 8192);
    }

    #[test]
    fn near_full_dictionary_is_not_compacted() {
        let input: ArrayRef = Arc::new(DictionaryArray::<Int8Type>::new(
            Int8Array::from(vec![0, 1, 0, 1]),
            Arc::new(StringArray::from(vec!["a", "b"])),
        ));
        assert!(compact_dictionary_bootstrap(&input).unwrap().is_none());
    }
}
