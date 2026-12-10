// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use super::{GroupIndexView, GroupValuesColumn};
use crate::aggregates::group_values::GroupValues;
use arrow::array::{
    Array, ArrayRef, AsArray, BooleanBufferBuilder, DictionaryArray, Int32Array,
};
use arrow::datatypes::{Int32Type, SchemaRef};
use datafusion_common::float_semantics::{self, has_float_leaf};
#[cfg(not(feature = "force_hash_collisions"))]
use datafusion_common::hash_utils::scatter_dictionary_hashes;
use datafusion_common::{Result, exec_datafusion_err};
use datafusion_execution::memory_pool::proxy::HashTableAllocExt;
use datafusion_expr::{EmitTo, GroupSelection};
use std::sync::Arc;

/// Single-column dictionary group values with a compact bootstrap path.
pub(in crate::aggregates::group_values) struct CompactInt32DictionaryGroupValues {
    inner: GroupValuesColumn<false>,
}

impl CompactInt32DictionaryGroupValues {
    pub(in crate::aggregates::group_values) fn try_new(
        schema: SchemaRef,
    ) -> Result<Self> {
        Ok(Self {
            inner: GroupValuesColumn::try_new(schema)?,
        })
    }

    #[inline(never)]
    fn fallback_intern(
        &mut self,
        cols: &[ArrayRef],
        groups: &mut Vec<usize>,
    ) -> Result<()> {
        self.inner.intern(cols, groups)
    }
}

impl GroupValues for CompactInt32DictionaryGroupValues {
    fn intern(&mut self, cols: &[ArrayRef], groups: &mut Vec<usize>) -> Result<()> {
        debug_assert_eq!(cols.len(), 1);
        let Some(dictionary) = cols[0]
            .as_any()
            .downcast_ref::<DictionaryArray<Int32Type>>()
        else {
            return self.fallback_intern(cols, groups);
        };
        if !dictionary_compaction_is_worthwhile(dictionary) {
            return self.fallback_intern(cols, groups);
        }

        let normalized = (cols[0].data_type().is_nested()
            && has_float_leaf(cols[0].data_type()))
        .then(|| float_semantics::normalize(Arc::clone(&cols[0])));
        let column = normalized.as_ref().unwrap_or(&cols[0]);
        if self.inner.group_values[0].try_map_dictionary_groups(column, groups) {
            return Ok(());
        }

        let compact = compact_dictionary_bootstrap(column)
            .expect("checked compact Int32 dictionary");
        if self
            .inner
            .probe_compact_dictionary_bootstrap(column, &compact, groups)?
        {
            Ok(())
        } else {
            self.fallback_intern(cols, groups)
        }
    }

    fn lookup(&mut self, cols: &[ArrayRef], groups: &mut Vec<usize>) -> Result<()> {
        self.inner.lookup(cols, groups)
    }

    fn supports_lookup(&self) -> bool {
        true
    }

    fn size(&self) -> usize {
        self.inner.size()
    }

    fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    fn len(&self) -> usize {
        self.inner.len()
    }

    fn emit(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        self.inner.emit(emit_to)
    }

    fn values_preserving(
        &mut self,
        selection: GroupSelection<'_>,
    ) -> Result<Vec<ArrayRef>> {
        self.inner.values_preserving(selection)
    }

    fn supports_values_preserving(&self) -> bool {
        true
    }

    fn clear_shrink(&mut self, num_rows: usize) {
        self.inner.clear_shrink(num_rows)
    }

    fn shrink_to_fit(&mut self) {
        self.inner.shrink_to_fit()
    }
}

impl GroupValuesColumn<false> {
    /// Initializes a single dictionary column from one representative of each
    /// referenced key instead of allocating scratch for the full input batch.
    #[cold]
    #[inline(never)]
    fn probe_compact_dictionary_bootstrap(
        &mut self,
        column: &ArrayRef,
        compact: &ArrayRef,
        groups: &mut Vec<usize>,
    ) -> Result<bool> {
        let release_scratch = self.group_values[0].is_empty();

        self.intern_compact_dictionary(compact, groups)?;
        self.cache_compact_dictionary_groups(compact, groups);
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

    /// Interns compact dictionary rows while preserving the non-streaming
    /// hash table's inline/list collision representation.
    #[cold]
    #[inline(never)]
    fn intern_compact_dictionary(
        &mut self,
        compact: &ArrayRef,
        groups: &mut Vec<usize>,
    ) -> Result<()> {
        debug_assert_eq!(self.group_values.len(), 1);

        groups.clear();
        groups.try_reserve(compact.len()).map_err(|e| {
            exec_datafusion_err!(
                "failed to reserve {} compact dictionary group ids: {e}",
                compact.len()
            )
        })?;

        let mut batch_hashes = std::mem::take(&mut self.hashes_buffer);
        batch_hashes.clear();
        batch_hashes.resize(compact.len(), 0);
        let cols = std::slice::from_ref(compact);
        let dictionary = compact.as_dictionary::<Int32Type>();
        let result = {
            let value_hashes = self.group_values[0]
                .dictionary_hashes(dictionary.values(), true)
                .expect("dictionary arrays use dictionary group columns");
            scatter_compact_hashes(dictionary, value_hashes, &mut batch_hashes)
        };
        let result =
            result.and_then(|()| self.intern_compact_rows(cols, &batch_hashes, groups));
        self.hashes_buffer = batch_hashes;
        result
    }

    fn cache_compact_dictionary_groups(&mut self, compact: &ArrayRef, groups: &[usize]) {
        debug_assert_eq!(compact.len(), groups.len());
        let rows = (0..compact.len()).collect::<Vec<_>>();
        let mut equal_to_results = BooleanBufferBuilder::new(compact.len());
        equal_to_results.append_n(compact.len(), true);
        self.group_values[0].vectorized_equal_to(
            groups,
            compact,
            &rows,
            &mut equal_to_results,
        );
        debug_assert!((0..compact.len()).all(|idx| equal_to_results.get_bit(idx)));
    }

    fn intern_compact_rows(
        &mut self,
        cols: &[ArrayRef],
        batch_hashes: &[u64],
        groups: &mut Vec<usize>,
    ) -> Result<()> {
        for (row, &target_hash) in batch_hashes.iter().enumerate() {
            let existing_view = self
                .map
                .find(target_hash, |(exist_hash, _)| target_hash == *exist_hash)
                .map(|(_, view)| *view);

            if let Some(group_idx) =
                existing_view.and_then(|view| self.compact_row_group(view, &cols[0], row))
            {
                groups.push(group_idx);
                continue;
            }

            let group_idx = self.group_values[0].len();
            self.group_values[0].append_val(&cols[0], row)?;

            if existing_view.is_none() {
                self.map.insert_accounted(
                    (target_hash, GroupIndexView::new_inlined(group_idx as u64)),
                    |(hash, _)| *hash,
                    &mut self.map_size,
                );
            } else {
                let (_, view) = self
                    .map
                    .find_mut(target_hash, |(exist_hash, _)| target_hash == *exist_hash)
                    .expect("hash entry was present before append");
                if view.is_non_inlined() {
                    let list_offset = view.value() as usize;
                    self.group_index_lists[list_offset].push(group_idx);
                } else {
                    let list_offset = self.group_index_lists.len();
                    self.group_index_lists
                        .push(vec![view.value() as usize, group_idx]);
                    *view = GroupIndexView::new_non_inlined(list_offset as u64);
                }
            }

            groups.push(group_idx);
        }
        Ok(())
    }

    fn compact_row_group(
        &self,
        view: GroupIndexView,
        column: &ArrayRef,
        row: usize,
    ) -> Option<usize> {
        if view.is_non_inlined() {
            self.group_index_lists[view.value() as usize]
                .iter()
                .copied()
                .find(|&group_idx| self.group_values[0].equal_to(group_idx, column, row))
        } else {
            let group_idx = view.value() as usize;
            self.group_values[0]
                .equal_to(group_idx, column, row)
                .then_some(group_idx)
        }
    }
}

fn dictionary_compaction_is_worthwhile(dictionary: &DictionaryArray<Int32Type>) -> bool {
    let max_compact_rows = dictionary.values().len().saturating_add(1);
    !dictionary.is_empty() && max_compact_rows.saturating_mul(2) < dictionary.len()
}

/// Returns one row for each referenced Int32 dictionary key, plus one null key.
#[cold]
#[inline(never)]
fn compact_dictionary_bootstrap(array: &ArrayRef) -> Option<ArrayRef> {
    let dictionary = array
        .as_any()
        .downcast_ref::<DictionaryArray<Int32Type>>()?;
    if !dictionary_compaction_is_worthwhile(dictionary) {
        return None;
    }

    Some(compact_dictionary(dictionary))
}

fn compact_dictionary(dictionary: &DictionaryArray<Int32Type>) -> ArrayRef {
    let values_len = dictionary.values().len();
    let mut seen = vec![false; values_len];
    let mut saw_null = false;
    let mut keys = Vec::new();
    for row in 0..dictionary.len() {
        match dictionary.key(row) {
            Some(key) if !seen[key] => {
                seen[key] = true;
                keys.push(Some(dictionary.keys().value(row)));
            }
            None if !saw_null => {
                saw_null = true;
                keys.push(None);
            }
            _ => {}
        }
    }

    let keys = Int32Array::from(keys);
    Arc::new(DictionaryArray::<Int32Type>::new(
        keys,
        Arc::clone(dictionary.values()),
    ))
}

#[cfg(not(feature = "force_hash_collisions"))]
fn scatter_compact_hashes(
    dictionary: &DictionaryArray<Int32Type>,
    value_hashes: &[u64],
    batch_hashes: &mut [u64],
) -> Result<()> {
    scatter_dictionary_hashes(dictionary, value_hashes, batch_hashes, false)
}

#[cfg(feature = "force_hash_collisions")]
fn scatter_compact_hashes(
    _dictionary: &DictionaryArray<Int32Type>,
    _value_hashes: &[u64],
    batch_hashes: &mut [u64],
) -> Result<()> {
    batch_hashes.fill(0);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::aggregates::group_values::GroupValues;
    use arrow::array::{FixedSizeListArray, Float64Array, Int8Array, StringArray};
    use arrow::datatypes::{DataType, Field, Int8Type, Schema};
    use datafusion_expr::EmitTo;

    #[test]
    fn compact_bootstrap_avoids_full_batch_scratch() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "category",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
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
            Arc::new(DictionaryArray::<Int32Type>::new(
                Int32Array::from(keys),
                values,
            ))
        };

        let mut group_values =
            CompactInt32DictionaryGroupValues::try_new(schema).unwrap();
        let mut groups = vec![];
        let values: ArrayRef =
            Arc::new(StringArray::from(vec![Some("same"), Some("same"), None]));
        group_values
            .intern(&[dictionary(values)], &mut groups)
            .unwrap();

        let expected = (0..8192)
            .map(|row| usize::from(row % 4 >= 2))
            .collect::<Vec<_>>();
        assert_eq!(groups, expected);
        assert_eq!(group_values.len(), 2);
        assert_eq!(group_values.inner.hashes_buffer.capacity(), 0);
        let buffers = &group_values.inner.vectorized_operation_buffers;
        assert_eq!(buffers.append_row_indices.capacity(), 0);
        assert_eq!(buffers.equal_to_row_indices.capacity(), 0);
        assert_eq!(buffers.equal_to_group_indices.capacity(), 0);
        assert_eq!(buffers.equal_to_results.capacity(), 0);
        assert_eq!(buffers.remaining_row_indices.capacity(), 0);
        #[cfg(feature = "force_hash_collisions")]
        assert_eq!(
            group_values.inner.get_indices_by_hash(0).unwrap().0,
            vec![0, 1]
        );

        let values: ArrayRef =
            Arc::new(StringArray::from(vec![Some("next"), Some("next"), None]));
        group_values
            .intern(&[dictionary(values)], &mut groups)
            .unwrap();
        let expected = (0..8192)
            .map(|row| 1 + usize::from(row % 4 < 2))
            .collect::<Vec<_>>();
        assert_eq!(groups, expected);
        assert_eq!(group_values.len(), 3);
        assert!(group_values.inner.hashes_buffer.capacity() > 0);
        assert!(group_values.inner.hashes_buffer.capacity() < 8192);

        group_values.emit(EmitTo::All).unwrap();
        let values: ArrayRef =
            Arc::new(StringArray::from(vec![Some("fresh"), Some("fresh"), None]));
        group_values
            .intern(&[dictionary(values)], &mut groups)
            .unwrap();
        let expected = (0..8192)
            .map(|row| usize::from(row % 4 >= 2))
            .collect::<Vec<_>>();
        assert_eq!(groups, expected);
        assert_eq!(group_values.len(), 2);
        assert_eq!(group_values.inner.hashes_buffer.capacity(), 0);
    }

    #[test]
    fn near_full_nested_float_dictionary_uses_fallback() {
        let item = Arc::new(Field::new("item", DataType::Float64, false));
        let values: ArrayRef = Arc::new(FixedSizeListArray::new(
            item,
            1,
            Arc::new(Float64Array::from(vec![-0.0, 0.0])),
            None,
        ));
        let input: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::new(
            Int32Array::from(vec![0, 1, 0, 1]),
            values,
        ));
        assert!(compact_dictionary_bootstrap(&input).is_none());

        let schema = Arc::new(Schema::new(vec![Field::new(
            "category",
            input.data_type().clone(),
            false,
        )]));
        let mut group_values =
            CompactInt32DictionaryGroupValues::try_new(schema).unwrap();
        let mut groups = vec![];
        group_values.intern(&[input], &mut groups).unwrap();
        assert_eq!(groups, [0, 0, 0, 0]);
        assert_eq!(group_values.len(), 1);
        assert!(group_values.inner.hashes_buffer.capacity() >= 4);
    }

    #[test]
    fn non_int32_dictionary_is_not_compacted() {
        let input: ArrayRef = Arc::new(DictionaryArray::<Int8Type>::new(
            Int8Array::from(vec![0; 8192]),
            Arc::new(StringArray::from(vec!["a"])),
        ));
        assert!(compact_dictionary_bootstrap(&input).is_none());
    }

    #[test]
    fn sparse_keys_reuse_values_without_padding() {
        let values: ArrayRef = Arc::new(StringArray::from(vec!["v"; 129]));
        let input: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::new(
            Int32Array::from(vec![128; 8192]),
            Arc::clone(&values),
        ));

        let compact = compact_dictionary_bootstrap(&input).unwrap();
        let compact = compact
            .as_any()
            .downcast_ref::<DictionaryArray<Int32Type>>()
            .unwrap();
        assert_eq!(compact.len(), 1);
        assert_eq!(compact.keys().value(0), 128);
        assert!(Arc::ptr_eq(compact.values(), &values));
    }
}
