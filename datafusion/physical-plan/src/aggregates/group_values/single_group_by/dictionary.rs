// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::marker::PhantomData;
use std::mem::size_of;
use std::sync::{Arc, Weak};

use arrow::array::{
    Array, ArrayData, ArrayRef, AsArray, DictionaryArray, Int64Array, PrimitiveArray,
    make_array, new_empty_array,
};
use arrow::compute::take;
use arrow::datatypes::{
    ArrowDictionaryKeyType, ArrowNativeType, DataType, Field, Int8Type, Int16Type,
    Int32Type, Int64Type, Schema, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use datafusion_common::{Result, exec_err};
use datafusion_expr::{EmitTo, GroupSelection};
use hashbrown::{HashMap, HashSet};

use crate::aggregates::group_values::dictionary::{is_cached, key_type_fits};
use crate::aggregates::group_values::row::encode_array_if_necessary;
use crate::aggregates::group_values::{
    GroupValues, MISSING_GROUP, new_group_values as new_inner_group_values,
};
use crate::aggregates::order::GroupClustering;

const UNRESOLVED: usize = usize::MAX;
const PENDING: usize = usize::MAX - 1;
const PENDING_NULL: usize = usize::MAX - 2;
// Sparse entries store both the dictionary index and group id plus hash-table
// metadata, so prefer the faster dense cache until it would be over 4x larger.
const SPARSE_CACHE_RATIO: usize = 4;

fn restore_data_type(data: ArrayData, data_type: &DataType) -> Result<ArrayData> {
    if matches!(data_type, DataType::Dictionary(_, _)) {
        let array = make_array(data);
        return Ok(encode_array_if_necessary(&array, data_type)?.to_data());
    }

    let child_types = match data_type {
        DataType::List(field)
        | DataType::ListView(field)
        | DataType::LargeList(field)
        | DataType::LargeListView(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _) => vec![field.data_type()],
        DataType::Struct(fields) => {
            fields.iter().map(|field| field.data_type()).collect()
        }
        DataType::Union(fields, _) => {
            fields.iter().map(|(_, field)| field.data_type()).collect()
        }
        DataType::RunEndEncoded(run_ends, values) => {
            vec![run_ends.data_type(), values.data_type()]
        }
        _ => vec![],
    };
    if data.child_data().len() != child_types.len() {
        return exec_err!(
            "Expected {} children for {data_type}, found {}",
            child_types.len(),
            data.child_data().len()
        );
    }
    let children = data
        .child_data()
        .iter()
        .cloned()
        .zip(child_types)
        .map(|(child, data_type)| restore_data_type(child, data_type))
        .collect::<Result<Vec<_>>>()?;
    Ok(data
        .into_builder()
        .data_type(data_type.clone())
        .child_data(children)
        .build()?)
}

enum ValueToGroup {
    Dense { groups: Vec<usize>, offset: usize },
    Sparse(HashMap<usize, usize>),
}

impl ValueToGroup {
    fn new(num_values: usize, num_keys: usize) -> Self {
        // A dense cache has a much cheaper hot-path lookup and less overhead per
        // entry. Use a sparse cache only when initializing the dense cache would
        // touch substantially more entries than this batch can reference.
        if num_values <= num_keys.saturating_mul(SPARSE_CACHE_RATIO) {
            Self::Dense {
                groups: vec![UNRESOLVED; num_values],
                offset: 0,
            }
        } else {
            Self::Sparse(HashMap::new())
        }
    }

    fn maybe_promote(&mut self, num_values: usize) {
        let Self::Sparse(values) = self else {
            return;
        };
        if num_values > values.len().saturating_mul(SPARSE_CACHE_RATIO) {
            return;
        }

        let mut groups = vec![UNRESOLVED; num_values];
        for (&value_index, &group_index) in values.iter() {
            groups[value_index] = group_index;
        }
        *self = Self::Dense { groups, offset: 0 };
    }
    #[inline]
    fn get(&self, value_index: usize) -> usize {
        match self {
            Self::Dense { groups, offset } => match groups[value_index] {
                UNRESOLVED => UNRESOLVED,
                PENDING => PENDING,
                group if group < *offset => UNRESOLVED,
                group => group - *offset,
            },
            Self::Sparse(values) => {
                values.get(&value_index).copied().unwrap_or(UNRESOLVED)
            }
        }
    }

    #[inline]
    fn insert(&mut self, value_index: usize, group_index: usize) {
        match self {
            Self::Dense { groups, offset } => {
                if group_index >= PENDING {
                    groups[value_index] = group_index;
                    return;
                }
                if offset
                    .checked_add(group_index)
                    .is_none_or(|group| group >= PENDING_NULL)
                {
                    for group in groups.iter_mut() {
                        if *group < PENDING_NULL {
                            *group = group.checked_sub(*offset).unwrap_or(UNRESOLVED);
                        }
                    }
                    *offset = 0;
                }
                groups[value_index] = *offset + group_index;
            }
            Self::Sparse(values) => {
                values.insert(value_index, group_index);
            }
        }
    }

    fn reset(&mut self, value_index: usize) {
        match self {
            Self::Dense { groups, .. } => groups[value_index] = UNRESOLVED,
            Self::Sparse(values) => {
                values.remove(&value_index);
            }
        }
    }

    fn allocation_size(&self) -> usize {
        match self {
            Self::Dense { groups, .. } => groups.capacity() * size_of::<usize>(),
            Self::Sparse(values) => values.allocation_size(),
        }
    }

    fn remove_groups(&mut self, n: usize) {
        match self {
            Self::Dense { groups, offset } => {
                if offset
                    .checked_add(n)
                    .is_none_or(|group| group >= PENDING_NULL)
                {
                    for group in groups.iter_mut() {
                        if *group < PENDING_NULL {
                            *group = group.checked_sub(*offset).unwrap_or(UNRESOLVED);
                        }
                    }
                    *offset = 0;
                }
                *offset += n;
            }
            Self::Sparse(values) => {
                values.retain(|_, group| {
                    if *group < n {
                        false
                    } else {
                        *group -= n;
                        true
                    }
                });
            }
        }
    }
}

impl Default for ValueToGroup {
    fn default() -> Self {
        Self::Dense {
            groups: vec![],
            offset: 0,
        }
    }
}

enum PendingValue {
    Value(usize),
    NullKey,
}

/// [`GroupValues`] for a single dictionary-encoded group key.
struct GroupValuesDictionary<K: ArrowDictionaryKeyType + Send + Sync> {
    /// Group values stored using the specialized single-column implementation
    /// for the dictionary's value type.
    values: Box<dyn GroupValues>,
    /// Maps a value index in `cached_values` to its group id.
    value_to_group: ValueToGroup,
    /// Weak identity cache for the current dictionary values array.
    cached_values: Option<Weak<dyn Array>>,
    /// Group id for both null keys and keys that point to null values.
    null_group: Option<usize>,
    /// Dictionary value type used to build empty output arrays.
    value_type: DataType,
    _phantom: PhantomData<K>,
}

impl<K: ArrowDictionaryKeyType + Send + Sync> GroupValuesDictionary<K> {
    fn try_new(value_field: Field, group_clustering: &GroupClustering) -> Result<Self> {
        let value_type = value_field.data_type().clone();
        let schema = Arc::new(Schema::new(vec![value_field]));
        let values = new_inner_group_values(schema, group_clustering)?;
        Ok(Self {
            values,
            value_to_group: ValueToGroup::default(),
            cached_values: None,
            null_group: None,
            value_type,
            _phantom: PhantomData,
        })
    }

    fn build_output_dictionary<I>(
        &self,
        mut values: ArrayRef,
        groups: I,
    ) -> Result<ArrayRef>
    where
        I: IntoIterator<Item = Option<usize>>,
    {
        // Arrow row decoding can leave nested children flattened while the outer
        // array still reports the declared type, so nested values must recurse.
        if values.data_type() != &self.value_type || self.value_type.is_nested() {
            values = make_array(restore_data_type(values.to_data(), &self.value_type)?);
        }
        let keys: PrimitiveArray<K> = groups
            .into_iter()
            .map(|group| group.map(K::Native::usize_as))
            .collect();
        Ok(Arc::new(DictionaryArray::<K>::new(keys, values)))
    }

    fn group_from_inner(&self, inner_group: usize) -> usize {
        if self
            .null_group
            .is_some_and(|null_group| inner_group >= null_group)
        {
            inner_group + 1
        } else {
            inner_group
        }
    }

    fn inner_from_group(&self, group: usize) -> usize {
        if self.null_group.is_some_and(|null_group| group > null_group) {
            group - 1
        } else {
            group
        }
    }

    fn sync_cache(&mut self, values: &ArrayRef, num_keys: usize) {
        if is_cached(self.cached_values.as_ref(), values) {
            return;
        }

        self.value_to_group = ValueToGroup::new(values.len(), num_keys);
        self.cached_values = Some(Arc::downgrade(values));
    }

    fn clear_cache(&mut self) {
        self.value_to_group = ValueToGroup::default();
        self.cached_values = None;
        self.null_group = None;
    }

    fn reset_pending(&mut self, pending: &[PendingValue]) {
        for value in pending {
            if let PendingValue::Value(value_index) = value {
                self.value_to_group.reset(*value_index);
            }
        }
    }

    #[inline]
    fn group_or_queue(
        &mut self,
        value_index: usize,
        pending: &mut Vec<PendingValue>,
    ) -> usize {
        match self.value_to_group.get(value_index) {
            UNRESOLVED => {
                self.value_to_group.insert(value_index, PENDING);
                pending.push(PendingValue::Value(value_index));
                PENDING
            }
            PENDING => PENDING,
            group_index => group_index,
        }
    }

    fn check_key_overflow(&self) -> Result<()> {
        let non_null_count = self.values.len();
        if !key_type_fits::<K>(non_null_count) {
            return exec_err!(
                "Dictionary key type {:?} cannot represent {} distinct values",
                K::DATA_TYPE,
                non_null_count
            );
        }
        Ok(())
    }

    fn remove_groups(&mut self, emit_to: EmitTo) {
        match emit_to {
            EmitTo::All => self.clear_cache(),
            EmitTo::First(n) => {
                self.value_to_group.remove_groups(n);
                self.null_group = self.null_group.and_then(|group| group.checked_sub(n));
            }
        }
    }
}

impl<K: ArrowDictionaryKeyType + Send + Sync> GroupValues for GroupValuesDictionary<K> {
    fn intern(&mut self, cols: &[ArrayRef], groups: &mut Vec<usize>) -> Result<()> {
        assert_eq!(cols.len(), 1);
        let dictionary = cols[0].as_dictionary::<K>();
        let values = dictionary.values();
        let keys = dictionary.keys();
        self.sync_cache(values, keys.len() - keys.null_count());

        groups.clear();
        groups.resize(dictionary.len(), PENDING_NULL);
        let mut pending = vec![];
        let mut null_key_pending = false;
        let raw_keys = keys.values();
        if keys.null_count() == 0 {
            for (group, key) in groups.iter_mut().zip(raw_keys) {
                *group = self.group_or_queue(key.as_usize(), &mut pending);
            }
        } else {
            let nulls = keys.nulls().unwrap();
            for (row, group) in groups.iter_mut().enumerate() {
                if nulls.is_null(row) {
                    if let Some(null_group) = self.null_group {
                        *group = null_group;
                    } else if !null_key_pending {
                        pending.push(PendingValue::NullKey);
                        null_key_pending = true;
                    }
                } else {
                    *group = self.group_or_queue(raw_keys[row].as_usize(), &mut pending);
                }
            }
        }

        if !pending.is_empty() {
            let referenced_indices: Int64Array = pending
                .iter()
                .filter_map(|pending| match pending {
                    PendingValue::Value(value_index) => Some(*value_index as i64),
                    PendingValue::NullKey => None,
                })
                .collect();
            let referenced_values = match take(values.as_ref(), &referenced_indices, None)
            {
                Ok(values) => values,
                Err(error) => {
                    self.reset_pending(&pending);
                    return Err(error.into());
                }
            };
            let referenced_nulls = referenced_values.logical_nulls();
            let mut referenced_index = 0;
            let pending_is_null = pending
                .iter()
                .map(|pending| match pending {
                    PendingValue::Value(_) => {
                        let is_null = referenced_nulls
                            .as_ref()
                            .is_some_and(|nulls| nulls.is_null(referenced_index));
                        referenced_index += 1;
                        is_null
                    }
                    PendingValue::NullKey => true,
                })
                .collect::<Vec<_>>();
            let mut referenced_index = 0;
            let non_null_pending = pending
                .iter()
                .enumerate()
                .filter_map(|(pending_index, pending)| {
                    if matches!(pending, PendingValue::Value(_)) {
                        let value_index = referenced_index;
                        referenced_index += 1;
                        (!pending_is_null[pending_index])
                            .then_some((pending_index, value_index))
                    } else {
                        None
                    }
                })
                .collect::<Vec<_>>();
            let old_inner_len = self.values.len();
            let mut pending_inner_groups = vec![None; pending.len()];
            if !non_null_pending.is_empty() {
                let pending_values = if non_null_pending.len() == referenced_values.len()
                {
                    Arc::clone(&referenced_values)
                } else {
                    let indices: Int64Array = non_null_pending
                        .iter()
                        .map(|(_, value_index)| *value_index as i64)
                        .collect();
                    match take(referenced_values.as_ref(), &indices, None) {
                        Ok(values) => values,
                        Err(error) => {
                            self.reset_pending(&pending);
                            return Err(error.into());
                        }
                    }
                };
                let mut inner_groups = Vec::with_capacity(non_null_pending.len());
                if let Err(error) =
                    self.values.intern(&[pending_values], &mut inner_groups)
                {
                    self.reset_pending(&pending);
                    return Err(error);
                }
                debug_assert_eq!(inner_groups.len(), non_null_pending.len());
                for ((pending_index, _), inner_group) in
                    non_null_pending.iter().zip(inner_groups)
                {
                    pending_inner_groups[*pending_index] = Some(inner_group);
                }
            }

            if self.null_group.is_none()
                && let Some(first_null) =
                    pending_is_null.iter().position(|is_null| *is_null)
            {
                let new_groups_before_null = pending_inner_groups[..first_null]
                    .iter()
                    .flatten()
                    .filter(|&&group| group >= old_inner_len)
                    .copied()
                    .collect::<HashSet<_>>()
                    .len();
                self.null_group = Some(old_inner_len + new_groups_before_null);
            }

            for (pending_index, pending) in pending.iter().enumerate() {
                if let PendingValue::Value(value_index) = pending {
                    let group = if pending_is_null[pending_index] {
                        self.null_group.expect("null value was resolved")
                    } else {
                        self.group_from_inner(
                            pending_inner_groups[pending_index]
                                .expect("non-null value was interned"),
                        )
                    };
                    self.value_to_group.insert(*value_index, group);
                }
            }
            self.value_to_group.maybe_promote(values.len());

            for (row, group) in groups.iter_mut().enumerate() {
                if *group == PENDING_NULL {
                    *group = self.null_group.expect("null key was resolved");
                } else if *group == PENDING {
                    *group = self.value_to_group.get(raw_keys[row].as_usize());
                }
            }
        }

        debug_assert!(
            groups
                .iter()
                .all(|&group| group != PENDING && group != PENDING_NULL)
        );
        self.check_key_overflow()
    }

    fn lookup(&mut self, cols: &[ArrayRef], groups: &mut Vec<usize>) -> Result<()> {
        assert_eq!(cols.len(), 1);
        let dictionary = cols[0].as_dictionary::<K>();
        let values = dictionary.values();
        let keys = dictionary.keys();
        self.sync_cache(values, keys.len() - keys.null_count());

        groups.clear();
        groups.resize(dictionary.len(), MISSING_GROUP);
        let mut pending = vec![];
        let raw_keys = keys.values();
        let nulls = keys.nulls();
        for (row, group) in groups.iter_mut().enumerate() {
            if nulls.is_some_and(|nulls| nulls.is_null(row)) {
                *group = self.null_group.unwrap_or(MISSING_GROUP);
                continue;
            }
            let value_index = raw_keys[row].as_usize();
            *group = self.group_or_queue(value_index, &mut pending);
        }

        if !pending.is_empty() {
            let referenced_indices: Int64Array = pending
                .iter()
                .map(|pending| match pending {
                    PendingValue::Value(value_index) => *value_index as i64,
                    PendingValue::NullKey => {
                        unreachable!("lookup does not queue null keys")
                    }
                })
                .collect();
            let referenced_values = match take(values.as_ref(), &referenced_indices, None)
            {
                Ok(values) => values,
                Err(error) => {
                    self.reset_pending(&pending);
                    return Err(error.into());
                }
            };
            let referenced_nulls = referenced_values.logical_nulls();
            let non_null_indices = (0..referenced_values.len())
                .filter(|&index| {
                    !referenced_nulls
                        .as_ref()
                        .is_some_and(|nulls| nulls.is_null(index))
                })
                .collect::<Vec<_>>();
            let mut inner_groups = vec![];
            if !non_null_indices.is_empty() {
                let non_null_values = if non_null_indices.len() == referenced_values.len()
                {
                    Arc::clone(&referenced_values)
                } else {
                    let indices = Int64Array::from_iter_values(
                        non_null_indices.iter().map(|&index| index as i64),
                    );
                    match take(referenced_values.as_ref(), &indices, None) {
                        Ok(values) => values,
                        Err(error) => {
                            self.reset_pending(&pending);
                            return Err(error.into());
                        }
                    }
                };
                if let Err(error) =
                    self.values.lookup(&[non_null_values], &mut inner_groups)
                {
                    self.reset_pending(&pending);
                    return Err(error);
                }
            }

            let mut inner_index = 0;
            for (pending_index, pending_value) in pending.iter().enumerate() {
                let PendingValue::Value(value_index) = pending_value else {
                    unreachable!("lookup does not queue null keys")
                };
                let is_null = referenced_nulls
                    .as_ref()
                    .is_some_and(|nulls| nulls.is_null(pending_index));
                let group = if is_null {
                    self.null_group.unwrap_or(MISSING_GROUP)
                } else {
                    let inner_group = inner_groups[inner_index];
                    inner_index += 1;
                    if inner_group == MISSING_GROUP {
                        MISSING_GROUP
                    } else {
                        self.group_from_inner(inner_group)
                    }
                };
                if group == MISSING_GROUP {
                    self.value_to_group.reset(*value_index);
                } else {
                    self.value_to_group.insert(*value_index, group);
                }
            }

            for (row, group) in groups.iter_mut().enumerate() {
                if *group == PENDING {
                    *group = self.value_to_group.get(raw_keys[row].as_usize());
                }
            }
        }
        Ok(())
    }

    fn supports_lookup(&self) -> bool {
        self.values.supports_lookup()
    }

    fn size(&self) -> usize {
        self.values.size() + self.value_to_group.allocation_size() + size_of::<Self>()
    }

    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn len(&self) -> usize {
        self.values.len() + self.null_group.is_some() as usize
    }

    fn emit(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        let n = match emit_to {
            EmitTo::All => self.len(),
            EmitTo::First(n) => n,
        };
        let emitted_null = match emit_to {
            EmitTo::All => self.null_group,
            EmitTo::First(n) => self.null_group.filter(|&group| group < n),
        };
        let inner_n = n - emitted_null.is_some() as usize;
        let values = if inner_n == 0 {
            new_empty_array(&self.value_type)
        } else {
            let inner_emit_to = match emit_to {
                EmitTo::All => EmitTo::All,
                EmitTo::First(_) => EmitTo::First(inner_n),
            };
            let mut output = self.values.emit(inner_emit_to)?;
            debug_assert_eq!(output.len(), 1);
            output.pop().expect("one dictionary value column")
        };
        let mut next_value = 0;
        let groups = (0..n).map(|group| {
            if emitted_null == Some(group) {
                None
            } else {
                let value = next_value;
                next_value += 1;
                Some(value)
            }
        });
        let output = self.build_output_dictionary(values, groups)?;
        self.remove_groups(emit_to);
        Ok(vec![output])
    }

    fn values_preserving(
        &mut self,
        selection: GroupSelection<'_>,
    ) -> Result<Vec<ArrayRef>> {
        selection.validate_num_groups(self.len())?;

        if self.null_group.is_none() && selection.iter().eq(0..self.len()) {
            let mut output = self.values.values_preserving(selection)?;
            debug_assert_eq!(output.len(), 1);
            let values = output.pop().expect("one dictionary value column");
            let groups = (0..values.len()).map(Some);
            return Ok(vec![self.build_output_dictionary(values, groups)?]);
        }

        let mut inner_to_unique = HashMap::with_capacity(selection.len());
        let mut unique_inner_groups = Vec::with_capacity(selection.len());
        let mut selected_groups = Vec::with_capacity(selection.len());
        for group in selection.iter() {
            if self.null_group == Some(group) {
                selected_groups.push(None);
                continue;
            }
            let inner_group = self.inner_from_group(group);
            let unique_index = *inner_to_unique.entry(inner_group).or_insert_with(|| {
                let unique_index = unique_inner_groups.len();
                unique_inner_groups.push(inner_group);
                unique_index
            });
            selected_groups.push(Some(unique_index));
        }

        let values = if unique_inner_groups.is_empty() {
            new_empty_array(&self.value_type)
        } else {
            let unique_selection = GroupSelection::try_from_indices(
                &unique_inner_groups,
                self.values.len(),
            )?;
            let mut output = self.values.values_preserving(unique_selection)?;
            debug_assert_eq!(output.len(), 1);
            output.pop().expect("one dictionary value column")
        };
        Ok(vec![self.build_output_dictionary(values, selected_groups)?])
    }

    fn supports_values_preserving(&self) -> bool {
        self.values.supports_values_preserving()
    }

    fn clear_shrink(&mut self, num_rows: usize) {
        self.values.clear_shrink(num_rows);
        self.value_to_group = ValueToGroup::default();
        self.cached_values = None;
        self.null_group = None;
    }

    fn shrink_to_fit(&mut self) {
        self.values.shrink_to_fit();
        self.value_to_group = ValueToGroup::default();
        self.cached_values = None;
    }
}

pub(in crate::aggregates::group_values) fn new_group_values(
    field: &Field,
    group_clustering: &GroupClustering,
) -> Result<Box<dyn GroupValues>> {
    let DataType::Dictionary(key_type, value_type) = field.data_type() else {
        unreachable!("single dictionary group values require a dictionary field")
    };
    let value_field = Field::new("", value_type.as_ref().clone(), true);

    macro_rules! single_dict {
        ($K:ty) => {
            Ok(Box::new(GroupValuesDictionary::<$K>::try_new(
                value_field,
                group_clustering,
            )?) as Box<dyn GroupValues>)
        };
    }

    match key_type.as_ref() {
        DataType::Int8 => single_dict!(Int8Type),
        DataType::Int16 => single_dict!(Int16Type),
        DataType::Int32 => single_dict!(Int32Type),
        DataType::Int64 => single_dict!(Int64Type),
        DataType::UInt8 => single_dict!(UInt8Type),
        DataType::UInt16 => single_dict!(UInt16Type),
        DataType::UInt32 => single_dict!(UInt32Type),
        DataType::UInt64 => single_dict!(UInt64Type),
        _ => datafusion_common::not_impl_err!(
            "Dictionary key type {key_type} not supported in single-column group values"
        ),
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{
        ArrayRef, BooleanArray, DictionaryArray, Int8Array, Int32Array, Int64Array,
        RunArray, StringArray, UnionArray,
    };
    use arrow::buffer::ScalarBuffer;
    use arrow::compute::cast;
    use arrow::datatypes::{Int8Type, Int32Type, Int64Type, UnionFields};

    use super::*;

    fn i32_dict(keys: &[Option<i32>], values: &[Option<&str>]) -> ArrayRef {
        Arc::new(DictionaryArray::<Int32Type>::new(
            Int32Array::from(keys.to_vec()),
            Arc::new(StringArray::from(values.to_vec())),
        ))
    }

    fn str_values(arr: &ArrayRef) -> Vec<Option<String>> {
        let plain = cast(arr.as_ref(), &DataType::Utf8).unwrap();
        plain
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .iter()
            .map(|v| v.map(|s| s.to_owned()))
            .collect()
    }

    fn i8_dict(keys: Vec<Option<i8>>, values: Vec<String>) -> ArrayRef {
        Arc::new(DictionaryArray::<Int8Type>::new(
            Int8Array::from(keys),
            Arc::new(StringArray::from(values)),
        ))
    }

    #[test]
    fn handles_dictionary_changes_and_emit() {
        let field = Field::new(
            "group",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            true,
        );
        let mut group_values = new_group_values(&field, &GroupClustering::None).unwrap();
        assert!(group_values.supports_values_preserving());

        let mut groups = vec![];
        let batch = i32_dict(
            &[Some(0), Some(1), Some(0), None, Some(2)],
            &[Some("a"), Some("b"), None, Some("unused")],
        );
        group_values.intern(&[batch], &mut groups).unwrap();
        assert_eq!(groups, vec![0, 1, 0, 2, 2]);
        assert_eq!(group_values.len(), 3);

        // A later batch can use a different dictionary and key ordering.
        let batch = i32_dict(
            &[Some(0), Some(1), Some(2), Some(3)],
            &[Some("b"), Some("c"), Some("a"), None],
        );
        group_values.intern(&[batch], &mut groups).unwrap();
        assert_eq!(groups, vec![1, 3, 0, 2]);

        let selected = group_values
            .values_preserving(
                GroupSelection::try_from_indices(&[3, 2, 0, 1, 3], 4).unwrap(),
            )
            .unwrap();
        assert_eq!(
            str_values(&selected[0]),
            vec![
                Some("c".into()),
                None,
                Some("a".into()),
                Some("b".into()),
                Some("c".into()),
            ]
        );

        let emitted = group_values.emit(EmitTo::First(2)).unwrap();
        assert_eq!(
            str_values(&emitted[0]),
            vec![Some("a".into()), Some("b".into())]
        );
        assert_eq!(group_values.len(), 2);

        // Group ids restart at zero for the retained groups after a partial emit.
        let batch = i32_dict(&[Some(0), Some(1), Some(2)], &[Some("c"), None, Some("d")]);
        group_values.intern(&[batch], &mut groups).unwrap();
        assert_eq!(groups, vec![1, 0, 2]);

        let emitted = group_values.emit(EmitTo::All).unwrap();
        assert_eq!(
            str_values(&emitted[0]),
            vec![None, Some("c".into()), Some("d".into())]
        );
        assert!(group_values.is_empty());
    }

    #[test]
    fn null_does_not_consume_dictionary_key_capacity() {
        let field = Field::new(
            "group",
            DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8)),
            true,
        );
        let mut group_values = new_group_values(&field, &GroupClustering::None).unwrap();
        let mut keys = (0..=i8::MAX).map(Some).collect::<Vec<_>>();
        keys.push(None);
        let values = (0..=i8::MAX).map(|value| format!("v{value}")).collect();
        let mut groups = vec![];

        group_values
            .intern(&[i8_dict(keys, values)], &mut groups)
            .unwrap();
        assert_eq!(group_values.len(), i8::MAX as usize + 2);

        let selection = (0..group_values.len()).collect::<Vec<_>>();
        let selected = group_values
            .values_preserving(
                GroupSelection::try_from_indices(&selection, selection.len()).unwrap(),
            )
            .unwrap();
        assert_eq!(selected[0].len(), selection.len());

        group_values.emit(EmitTo::First(1)).unwrap();
        group_values
            .intern(
                &[i8_dict(vec![Some(0)], vec!["replacement".to_string()])],
                &mut groups,
            )
            .unwrap();
        assert_eq!(group_values.len(), i8::MAX as usize + 2);

        let error = group_values
            .intern(
                &[i8_dict(vec![Some(0)], vec!["overflow".to_string()])],
                &mut groups,
            )
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("cannot represent 129 distinct values")
        );
    }

    #[test]
    fn cache_does_not_retain_dictionary_values() {
        let field = Field::new(
            "group",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            true,
        );
        let mut group_values = new_group_values(&field, &GroupClustering::None).unwrap();
        let input = i32_dict(&[Some(0)], &[Some("value")]);
        let values = Arc::clone(input.as_dictionary::<Int32Type>().values());
        let weak_values = Arc::downgrade(&values);
        let mut groups = vec![];

        group_values.intern(&[input], &mut groups).unwrap();
        drop(values);
        assert!(weak_values.upgrade().is_none());
    }

    #[test]
    fn partial_emit_reuses_lazy_shifted_cache() {
        let value_field = Field::new("", DataType::Utf8, true);
        let mut group_values = GroupValuesDictionary::<Int32Type>::try_new(
            value_field,
            &GroupClustering::None,
        )
        .unwrap();
        let values: ArrayRef = Arc::new(StringArray::from(vec!["a", "b", "c"]));
        let dictionary: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::new(
            Int32Array::from(vec![0, 1, 2]),
            Arc::clone(&values),
        ));
        let mut groups = vec![];
        group_values.intern(&[dictionary], &mut groups).unwrap();

        let emitted = group_values.emit(EmitTo::First(1)).unwrap();
        assert_eq!(str_values(&emitted[0]), vec![Some("a".into())]);
        let ValueToGroup::Dense {
            groups: cache,
            offset,
        } = &group_values.value_to_group
        else {
            panic!("small dictionaries use the dense cache");
        };
        assert_eq!(*offset, 1);
        assert_eq!(cache, &[0, 1, 2]);
        assert_eq!(group_values.value_to_group.get(0), UNRESOLVED);
        assert_eq!(group_values.value_to_group.get(1), 0);
        assert_eq!(group_values.value_to_group.get(2), 1);

        let dictionary: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::new(
            Int32Array::from(vec![1, 2]),
            values,
        ));
        group_values.intern(&[dictionary], &mut groups).unwrap();
        assert_eq!(groups, vec![0, 1]);
    }

    #[test]
    fn oversized_dictionary_uses_sparse_cache() {
        let value_field = Field::new("", DataType::Utf8, true);
        let mut group_values = GroupValuesDictionary::<Int32Type>::try_new(
            value_field,
            &GroupClustering::None,
        )
        .unwrap();
        let values: ArrayRef = Arc::new(StringArray::from_iter_values(
            (0..1_000).map(|value| format!("value_{value}")),
        ));
        let dictionary: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::new(
            Int32Array::from(vec![999, 999]),
            Arc::clone(&values),
        ));
        let mut groups = vec![];

        group_values.intern(&[dictionary], &mut groups).unwrap();

        assert_eq!(groups, vec![0, 0]);
        let ValueToGroup::Sparse(cache) = &group_values.value_to_group else {
            panic!("oversized dictionary should not allocate a dense cache");
        };
        assert_eq!(cache.len(), 1);
        assert_eq!(cache.get(&999), Some(&0));

        // Reusing the same values array with enough referenced entries promotes
        // the cache, preserving the mappings learned while it was sparse.
        let dictionary: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::new(
            Int32Array::from_iter_values(0..249),
            values,
        ));
        group_values.intern(&[dictionary], &mut groups).unwrap();
        assert!(matches!(
            group_values.value_to_group,
            ValueToGroup::Dense { .. }
        ));
        assert_eq!(groups, (1..250).collect::<Vec<_>>());
    }

    #[test]
    fn outer_null_key_with_non_nullable_run_values() {
        let run_ends = Int32Array::from(vec![1]);
        let run_values = StringArray::from(vec!["value"]);
        let run_array = RunArray::<Int32Type>::try_new(&run_ends, &run_values).unwrap();
        let (_, run_ends, run_values) = run_array.into_parts();
        let run_type = DataType::RunEndEncoded(
            Arc::new(Field::new("run_ends", DataType::Int32, false)),
            Arc::new(Field::new("values", DataType::Utf8, false)),
        );
        // SAFETY: these parts came from a valid run array, and its values contain no nulls.
        let run_array = unsafe {
            RunArray::<Int32Type>::new_unchecked(run_type, run_ends, run_values)
        };
        let dictionary: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::new(
            Int32Array::from(vec![Some(0), None]),
            Arc::new(run_array),
        ));
        let schema = Arc::new(Schema::new(vec![Field::new(
            "group",
            dictionary.data_type().clone(),
            true,
        )]));
        let mut group_values = crate::aggregates::group_values::new_group_values(
            Arc::clone(&schema),
            &GroupClustering::None,
        )
        .unwrap();
        let mut groups = vec![];

        group_values.intern(&[dictionary], &mut groups).unwrap();

        assert_eq!(groups, vec![0, 1]);
        let emitted = group_values.emit(EmitTo::All).unwrap();
        assert_eq!(emitted[0].data_type(), schema.field(0).data_type());
        assert_eq!(str_values(&emitted[0]), vec![Some("value".into()), None]);
    }

    #[test]
    fn nullable_run_values_only_materialize_referenced_slots() {
        let run_ends = Int32Array::from(vec![100_000_000]);
        let run_values = StringArray::from(vec![None::<&str>]);
        let values: ArrayRef =
            Arc::new(RunArray::<Int32Type>::try_new(&run_ends, &run_values).unwrap());
        let dictionary: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::new(
            Int32Array::from(vec![99_999_999]),
            values,
        ));
        let field = Field::new("group", dictionary.data_type().clone(), true);
        let mut group_values = new_group_values(&field, &GroupClustering::None).unwrap();
        let mut groups = vec![];

        group_values.intern(&[dictionary], &mut groups).unwrap();

        assert_eq!(groups, vec![0]);
        let emitted = group_values.emit(EmitTo::All).unwrap();
        assert_eq!(emitted[0].logical_null_count(), 1);
    }

    #[test]
    fn maximum_run_end_dictionary_index_does_not_alias_pending_rows() -> Result<()> {
        let run_ends = Int64Array::from(vec![i64::MAX]);
        let run_values = Int32Array::from(vec![42]);
        let values: ArrayRef =
            Arc::new(RunArray::<Int64Type>::try_new(&run_ends, &run_values)?);

        for (keys, expected) in [
            (vec![Some(i64::MAX - 1)], vec![0]),
            (vec![Some(i64::MAX - 1), None], vec![0, 1]),
        ] {
            let dictionary: ArrayRef = Arc::new(DictionaryArray::<Int64Type>::try_new(
                Int64Array::from(keys),
                Arc::clone(&values),
            )?);
            dictionary.to_data().validate_full()?;
            let field = Field::new("group", dictionary.data_type().clone(), true);
            let mut group_values =
                new_group_values(&field, &GroupClustering::None).unwrap();
            let mut groups = vec![];

            group_values.intern(&[dictionary], &mut groups)?;

            assert_eq!(groups, expected);
        }
        Ok(())
    }

    #[test]
    fn outer_null_key_with_non_nullable_union_child() {
        let union_fields = UnionFields::try_new(
            vec![5],
            vec![Field::new("value", DataType::Int32, false)],
        )
        .unwrap();
        let union: ArrayRef = Arc::new(
            UnionArray::try_new(
                union_fields,
                ScalarBuffer::from(vec![5]),
                Some(ScalarBuffer::from(vec![0])),
                vec![Arc::new(Int32Array::from(vec![42]))],
            )
            .unwrap(),
        );
        let dictionary: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::new(
            Int32Array::from(vec![Some(0), None]),
            union,
        ));
        let schema = Arc::new(Schema::new(vec![Field::new(
            "group",
            dictionary.data_type().clone(),
            true,
        )]));
        let mut group_values = crate::aggregates::group_values::new_group_values(
            Arc::clone(&schema),
            &GroupClustering::None,
        )
        .unwrap();
        let mut groups = vec![];

        group_values.intern(&[dictionary], &mut groups).unwrap();

        assert_eq!(groups, vec![0, 1]);
        let emitted = group_values.emit(EmitTo::All).unwrap();
        assert_eq!(emitted[0].data_type(), schema.field(0).data_type());
        let dictionary = emitted[0].as_dictionary::<Int32Type>();
        assert_eq!(dictionary.keys(), &Int32Array::from(vec![Some(0), None]));
        let union = dictionary
            .values()
            .as_any()
            .downcast_ref::<UnionArray>()
            .unwrap();
        assert_eq!(union.child(5).as_primitive::<Int32Type>().values(), &[42]);
    }

    #[test]
    fn dense_union_dictionary_child_is_reencoded() {
        let string_child: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::new(
            Int32Array::from(vec![0]),
            Arc::new(StringArray::from(vec!["a"])),
        ));
        let boolean_child: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::new(
            Int32Array::from(vec![0]),
            Arc::new(BooleanArray::from(vec![true])),
        ));
        let union_fields = UnionFields::try_new(
            vec![5, 7],
            vec![
                Field::new("string", string_child.data_type().clone(), false),
                Field::new("boolean", boolean_child.data_type().clone(), false),
            ],
        )
        .unwrap();
        let union: ArrayRef = Arc::new(
            UnionArray::try_new(
                union_fields,
                ScalarBuffer::from(vec![5, 7]),
                Some(ScalarBuffer::from(vec![0, 0])),
                vec![string_child, boolean_child],
            )
            .unwrap(),
        );
        let dictionary: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::new(
            Int32Array::from(vec![0, 1]),
            union,
        ));
        let schema = Arc::new(Schema::new(vec![Field::new(
            "group",
            dictionary.data_type().clone(),
            false,
        )]));
        let mut group_values = crate::aggregates::group_values::new_group_values(
            Arc::clone(&schema),
            &GroupClustering::None,
        )
        .unwrap();
        let mut groups = vec![];

        group_values.intern(&[dictionary], &mut groups).unwrap();

        assert_eq!(groups, vec![0, 1]);
        let emitted = group_values.emit(EmitTo::All).unwrap();
        assert_eq!(emitted[0].data_type(), schema.field(0).data_type());
        emitted[0].to_data().validate_full().unwrap();
        let dictionary = emitted[0].as_dictionary::<Int32Type>();
        let union = dictionary
            .values()
            .as_any()
            .downcast_ref::<UnionArray>()
            .unwrap();
        let string_child = union.child(5).as_dictionary::<Int32Type>();
        assert_eq!(string_child.keys(), &Int32Array::from(vec![0]));
        assert_eq!(
            string_child.values().as_string::<i32>(),
            &StringArray::from(vec!["a"])
        );
        let boolean_child = union.child(7).as_dictionary::<Int32Type>();
        assert_eq!(boolean_child.keys(), &Int32Array::from(vec![0]));
        assert_eq!(
            boolean_child.values().as_boolean(),
            &BooleanArray::from(vec![true])
        );
    }

    #[test]
    fn outer_null_key_with_non_nullable_run_union_child() {
        let run_ends = Int32Array::from(vec![1]);
        let run_values = StringArray::from(vec!["value"]);
        let run_array = RunArray::<Int32Type>::try_new(&run_ends, &run_values).unwrap();
        let (_, run_ends, run_values) = run_array.into_parts();
        let run_type = DataType::RunEndEncoded(
            Arc::new(Field::new("run_ends", DataType::Int32, false)),
            Arc::new(Field::new("values", DataType::Utf8, false)),
        );
        // SAFETY: these parts came from a valid run array, and its values contain no nulls.
        let run_array = unsafe {
            RunArray::<Int32Type>::new_unchecked(run_type.clone(), run_ends, run_values)
        };
        let union_fields =
            UnionFields::try_new(vec![5], vec![Field::new("value", run_type, false)])
                .unwrap();
        let union: ArrayRef = Arc::new(
            UnionArray::try_new(
                union_fields,
                ScalarBuffer::from(vec![5]),
                Some(ScalarBuffer::from(vec![0])),
                vec![Arc::new(run_array)],
            )
            .unwrap(),
        );
        let dictionary: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::new(
            Int32Array::from(vec![Some(0), None]),
            union,
        ));
        let schema = Arc::new(Schema::new(vec![Field::new(
            "group",
            dictionary.data_type().clone(),
            true,
        )]));
        let mut group_values = crate::aggregates::group_values::new_group_values(
            Arc::clone(&schema),
            &GroupClustering::None,
        )
        .unwrap();
        let mut groups = vec![];

        group_values.intern(&[dictionary], &mut groups).unwrap();

        assert_eq!(groups, vec![0, 1]);
        let emitted = group_values.emit(EmitTo::All).unwrap();
        assert_eq!(emitted[0].data_type(), schema.field(0).data_type());
        emitted[0].to_data().validate_full().unwrap();
        assert_eq!(emitted[0].logical_null_count(), 1);
    }

    #[test]
    fn outer_null_and_union_value_null_share_group() {
        let union_fields = UnionFields::try_new(
            vec![5, 7],
            vec![
                Field::new("int", DataType::Int32, false),
                Field::new("string", DataType::Utf8, true),
            ],
        )
        .unwrap();
        let union: ArrayRef = Arc::new(
            UnionArray::try_new(
                union_fields,
                ScalarBuffer::from(vec![7]),
                Some(ScalarBuffer::from(vec![0])),
                vec![
                    Arc::new(Int32Array::from(Vec::<i32>::new())),
                    Arc::new(StringArray::from(vec![None::<&str>])),
                ],
            )
            .unwrap(),
        );
        let dictionary: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::new(
            Int32Array::from(vec![None, Some(0)]),
            union,
        ));
        let schema = Arc::new(Schema::new(vec![Field::new(
            "group",
            dictionary.data_type().clone(),
            true,
        )]));
        let mut group_values = crate::aggregates::group_values::new_group_values(
            Arc::clone(&schema),
            &GroupClustering::None,
        )
        .unwrap();
        let mut groups = vec![];

        group_values.intern(&[dictionary], &mut groups).unwrap();

        assert_eq!(groups, vec![0, 0]);
        assert_eq!(group_values.len(), 1);
        let emitted = group_values.emit(EmitTo::All).unwrap();
        assert_eq!(emitted[0].data_type(), schema.field(0).data_type());
        let dictionary = emitted[0].as_dictionary::<Int32Type>();
        assert_eq!(dictionary.keys(), &Int32Array::from(vec![None]));
        assert!(dictionary.values().is_empty());
    }

    #[test]
    fn nested_dictionary_value_null_does_not_consume_outer_key_capacity() {
        let field = Field::new(
            "group",
            DataType::Dictionary(
                Box::new(DataType::Int8),
                Box::new(DataType::Dictionary(
                    Box::new(DataType::Int32),
                    Box::new(DataType::Utf8),
                )),
            ),
            true,
        );
        let mut group_values = new_group_values(&field, &GroupClustering::None).unwrap();
        let inner_values = (0..i8::MAX)
            .map(|value| Some(format!("v{value}")))
            .chain(std::iter::once(None))
            .collect::<Vec<_>>();
        let inner: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::new(
            Int32Array::from_iter_values(0..=i8::MAX as i32),
            Arc::new(StringArray::from(inner_values)),
        ));
        let first_batch: ArrayRef = Arc::new(DictionaryArray::<Int8Type>::new(
            Int8Array::from_iter_values(0..=i8::MAX),
            inner,
        ));
        let mut groups = vec![];
        group_values.intern(&[first_batch], &mut groups).unwrap();

        let inner: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::new(
            Int32Array::from(vec![0]),
            Arc::new(StringArray::from(vec!["v127"])),
        ));
        let second_batch: ArrayRef = Arc::new(DictionaryArray::<Int8Type>::new(
            Int8Array::from(vec![0]),
            inner,
        ));
        group_values.intern(&[second_batch], &mut groups).unwrap();

        assert_eq!(group_values.len(), i8::MAX as usize + 2);
        let emitted = group_values.emit(EmitTo::All).unwrap();
        assert_eq!(emitted[0].logical_null_count(), 1);
    }
}
