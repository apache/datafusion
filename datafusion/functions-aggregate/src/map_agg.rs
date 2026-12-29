// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! `MAP_AGG` aggregate implementation: [`MapAgg`]
//!
//! Aggregates key/value pairs into a `Map`, analogous to how `array_agg`
//! aggregates values into a `List`.
//!
//! # Accumulators
//!
//! Two accumulators implement the function, selected in
//! [`MapAgg::accumulator`] by whether the aggregate carries an `ORDER BY`:
//!
//! * [`MapAggAccumulator`] keeps the pairs in input order and serializes its
//!   state as a single `Map` column.
//! * [`OrderSensitiveMapAggAccumulator`] additionally records the values of the
//!   ordering expressions for every pair. Its state therefore has two columns,
//!   the `Map` plus a `List<Struct<ordering...>>` that lets partial states from
//!   every partition be sorted together at output, so the final
//!   entry order stays deterministic under parallelism.
//!
//! [`MapAgg::order_sensitivity`] is [`AggregateOrderSensitivity::SoftRequirement`],
//! so when a plan's input already satisfies the ordering the accumulator is
//! marked through [`AggregateUDFImpl::with_beneficial_ordering`] and the pairs
//! are not sorted again unless partial states are merged.
//!
//! # De-duplication
//!
//! Duplicate keys are removed during unordered updates or after sorting ordered
//! input. Without `ORDER BY`, neither entry order nor the duplicate winner is
//! guaranteed. With `ORDER BY`, the first pair in the requested ordering wins;
//! ties require additional ordering expressions for deterministic selection.
//!
//! # Nulls
//!
//! Both accumulators reject `NULL` keys in `update_batch` with
//! `map key cannot be null`.
//! `NULL` values are ordinary map values and are kept. An empty group
//! evaluates to a `NULL` map, matching `array_agg`.

use std::collections::HashSet;
use std::mem::{size_of, size_of_val};
use std::sync::Arc;

use arrow::array::{
    Array, ArrayData, ArrayRef, AsArray, FixedSizeListArray, GenericListArray,
    GenericListViewArray, MapArray, OffsetSizeTrait, StructArray, UInt64Array,
    downcast_dictionary_array, make_array, new_empty_array,
};
use arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow::compute::{SortOptions, cast, concat, take};
use arrow::datatypes::{DataType, Field, FieldRef, Fields};
use arrow::row::{RowConverter, SortField};

use crate::array_agg::compact_payload;
use datafusion_common::cast::as_map_array;
use datafusion_common::nested_struct::compact_list_view_values;
use datafusion_common::utils::{
    MAX_DICTIONARY_VALUES_PER_ROW, SingleRowListArrayBuilder, compact_dictionary,
    take_function_args,
};
use datafusion_common::{
    Result, ScalarValue, assert_eq_or_internal_err, exec_err, internal_err, not_impl_err,
};
use datafusion_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion_expr::utils::format_state_name;
use datafusion_expr::{
    Accumulator, AggregateUDFImpl, DistinctHandling, Documentation, Signature, Volatility,
};
use datafusion_functions_aggregate_common::order::AggregateOrderSensitivity;
use datafusion_functions_aggregate_common::utils::ordering_fields;
use datafusion_macros::user_doc;
use datafusion_physical_expr_common::sort_expr::LexOrdering;
make_udaf_expr_and_func!(
    MapAgg,
    map_agg,
    key value,
    "Aggregates keys and values into a map",
    map_agg_udaf
);

#[user_doc(
    doc_section(label = "General Functions"),
    description = "Returns a map created from the key and value expression elements. \
For each row, the key expression becomes a map key and the value expression becomes the corresponding map value. \
Without `ORDER BY`, neither entry order nor the value retained for a duplicate key is guaranteed. \
With `ORDER BY`, the first entry for each key in the requested ordering is kept; ties are not deterministic. \
NULL keys cause an error, NULL values are retained, and empty input returns NULL. \
DISTINCT is not supported.",
    syntax_example = "map_agg(key, value [ORDER BY expression])",
    sql_example = r#"```sql
> SELECT map_agg(k, v ORDER BY k) AS m FROM (VALUES ('a', 1)) t(k, v);
+--------+
| m      |
+--------+
| {a: 1} |
+--------+
```"#,
    argument(
        name = "key",
        description = "Expression used as the map key. Can be a column or any valid expression."
    ),
    argument(
        name = "value",
        description = "Expression used as the map value. Can be a column or any valid expression."
    )
)]
#[derive(Debug, PartialEq, Eq, Hash)]
/// MAP_AGG aggregate expression
pub struct MapAgg {
    /// Accepts two arguments of any type: the key and the value.
    signature: Signature,
    /// Whether the input is known to arrive already ordered by the `ORDER BY`
    /// inside the aggregate.
    is_input_pre_ordered: bool,
}

impl Default for MapAgg {
    fn default() -> Self {
        Self {
            signature: Signature::any(2, Volatility::Immutable),
            is_input_pre_ordered: false,
        }
    }
}

impl MapAgg {
    /// Create a new MAP_AGG aggregate function
    pub fn new() -> Self {
        Self::default()
    }

    fn map_entries_field(key_field: &Field, value_field: &Field) -> FieldRef {
        Arc::new(Field::new(
            "entries",
            DataType::Struct(Fields::from(vec![
                Arc::new(key_field.clone().with_name("key").with_nullable(false))
                    as FieldRef,
                Arc::new(value_field.clone().with_name("value").with_nullable(true))
                    as FieldRef,
            ])),
            false,
        ))
    }

    /// Build the Arrow `Map` data type for `map_agg(key, value)`
    fn map_data_type_from_fields(key_field: &Field, value_field: &Field) -> DataType {
        DataType::Map(Self::map_entries_field(key_field, value_field), false)
    }

    /// Build the Arrow `Map` data type for `map_agg(key, value)`
    fn map_data_type(key_type: &DataType, value_type: &DataType) -> DataType {
        Self::map_data_type_from_fields(
            &Field::new("key", key_type.clone(), false),
            &Field::new("value", value_type.clone(), true),
        )
    }
}

impl AggregateUDFImpl for MapAgg {
    fn name(&self) -> &str {
        "map_agg"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        let [key_type, value_type] = take_function_args(self.name(), arg_types)?;
        Ok(Self::map_data_type(key_type, value_type))
    }

    fn return_field(&self, arg_fields: &[FieldRef]) -> Result<FieldRef> {
        let [key_field, value_field] = take_function_args(self.name(), arg_fields)?;
        Ok(Field::new(
            self.name(),
            Self::map_data_type_from_fields(key_field.as_ref(), value_field.as_ref()),
            true,
        )
        .into())
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        let map_type = Self::map_data_type_from_fields(
            args.input_fields[0].as_ref(),
            args.input_fields[1].as_ref(),
        );

        let mut fields = vec![
            Field::new(
                format_state_name(args.name, "map_agg"),
                // Nullable so empty groups can produce a NULL map
                map_type,
                true,
            )
            .into(),
        ];

        if args.ordering_fields.is_empty() {
            return Ok(fields);
        }

        let orderings = args.ordering_fields.to_vec();
        fields.push(
            Field::new_list(
                format_state_name(args.name, "map_agg_orderings"),
                Field::new_list_field(DataType::Struct(Fields::from(orderings)), true),
                false,
            )
            .into(),
        );

        Ok(fields)
    }

    fn distinct_handling(&self) -> DistinctHandling {
        DistinctHandling::Unsupported
    }

    fn accumulator(&self, acc_args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        if acc_args.is_distinct {
            return not_impl_err!("map_agg does not support DISTINCT");
        }
        let [key_field, value_field] =
            take_function_args(self.name(), acc_args.expr_fields)?;
        let key_field = Arc::clone(key_field);
        let value_field = Arc::clone(value_field);

        let Some(ordering) = LexOrdering::new(acc_args.order_bys.to_vec()) else {
            return MapAggAccumulator::try_new_with_fields(key_field, value_field)
                .map(|acc| Box::new(acc) as _);
        };

        let ordering_dtypes = ordering
            .iter()
            .map(|e| e.expr.data_type(acc_args.schema))
            .collect::<Result<Vec<_>>>()?;

        Ok(Box::new(OrderSensitiveMapAggAccumulator::new_with_fields(
            key_field,
            value_field,
            ordering_dtypes,
            ordering,
            self.is_input_pre_ordered,
        )))
    }

    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        AggregateOrderSensitivity::SoftRequirement
    }

    fn reverse_expr(&self) -> datafusion_expr::ReversedUDAF {
        // Not Supported because order matters for aggregate first-wins semantics for duplicate keys
        datafusion_expr::ReversedUDAF::NotSupported
    }

    fn with_beneficial_ordering(
        self: Arc<Self>,
        beneficial_ordering: bool,
    ) -> Result<Option<Arc<dyn AggregateUDFImpl>>> {
        Ok(Some(Arc::new(Self {
            signature: self.signature.clone(),
            is_input_pre_ordered: beneficial_ordering,
        })))
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.doc()
    }
}

/// Accumulates key/value pairs for [`MapAgg`].
///
/// Only the first pair for each key is retained, in compact array batches.
#[derive(Debug)]
pub struct MapAggAccumulator {
    key_field: FieldRef,
    value_field: FieldRef,
    batches: Vec<Vec<ArrayRef>>,
    seen: HashSet<ScalarValue>,
}

impl MapAggAccumulator {
    /// Create a new map_agg accumulator for the given key and value types
    pub fn try_new(key_type: DataType, value_type: DataType) -> Result<Self> {
        Self::try_new_with_fields(
            Arc::new(Field::new("key", key_type, false)),
            Arc::new(Field::new("value", value_type, true)),
        )
    }

    pub fn try_new_with_fields(
        key_field: FieldRef,
        value_field: FieldRef,
    ) -> Result<Self> {
        Ok(Self {
            key_field,
            value_field,
            batches: vec![],
            seen: HashSet::new(),
        })
    }
}

impl Accumulator for MapAggAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        assert_eq_or_internal_err!(values.len(), 2, "map_agg expects (key, value)");

        let keys = cast(&values[0], self.key_field.data_type())?;
        let vals = cast(&values[1], self.value_field.data_type())?;

        assert_eq_or_internal_err!(keys.len(), vals.len(), "key/value length mismatch");
        if keys.logical_null_count() != 0 {
            return exec_err!("map key cannot be null");
        }
        let mut indices = Vec::new();
        let nested_keys = self.key_field.data_type().is_nested();
        // Dictionary GC builds a remapping table for each row below. Trim sparse
        // dictionaries once per batch so those tables don't cover unused values.
        let keys = if nested_keys {
            compact_sparse_key_dictionaries(&keys.to_data())?
                .map(make_array)
                .unwrap_or(keys)
        } else {
            keys
        };
        for row in 0..keys.len() {
            let key = if nested_keys {
                // Scalar compaction alone leaves nested dictionary values shared
                // with the input, so size() would count them for every key.
                let index = UInt64Array::from(vec![row as u64]);
                let key = take_compact(keys.as_ref(), &index)?;
                ScalarValue::try_from_array(&key, 0)?
            } else {
                ScalarValue::try_from_array(&keys, row)?.compacted()
            };
            if self.seen.insert(key) {
                indices.push(row as u64);
            }
        }
        if !indices.is_empty() {
            let indices = UInt64Array::from(indices);
            self.batches.push(
                [keys, vals]
                    .into_iter()
                    .map(|array| take_compact(array.as_ref(), &indices))
                    .collect::<Result<_>>()?,
            );
        }

        Ok(())
    }
    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        if states.is_empty() {
            return Ok(());
        }

        assert_eq_or_internal_err!(states.len(), 1, "expects single state");

        let map_arr = as_map_array(states[0].as_ref())?;
        for row in 0..map_arr.len() {
            // Partial states are nullable so empty groups can produce a NULL map
            if map_arr.is_null(row) {
                continue;
            }
            self.update_batch(&map_row_to_arrays(map_arr, row))?;
        }

        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![self.evaluate()?])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let keys = concat_column(&self.batches, 0, self.key_field.data_type())?;
        let values = concat_column(&self.batches, 1, self.value_field.data_type())?;
        build_single_map_with_fields(keys, values, &self.key_field, &self.value_field)
    }

    fn size(&self) -> usize {
        // HashSet capacity excludes the empty buckets reserved for probing.
        let buckets = if self.seen.capacity() == 0 {
            0
        } else {
            self.seen.capacity().next_power_of_two()
        };
        size_of_val(self) + batches_size(&self.batches) + self.key_field.size()
            - size_of_val(self.key_field.as_ref())
            + self.value_field.size()
            - size_of_val(self.value_field.as_ref())
            + buckets * (size_of::<ScalarValue>() + 1)
            + self
                .seen
                .iter()
                .map(|s| s.size() - size_of::<ScalarValue>())
                .sum::<usize>()
    }
}

/// Accumulator used when `map_agg` has an `ORDER BY`. Stores the ordering column
/// values alongside each pair so the input can be globally sorted (across
/// partitions).
#[derive(Debug)]
pub struct OrderSensitiveMapAggAccumulator {
    key_field: FieldRef,
    value_field: FieldRef,
    /// Key, value, and ordering columns, retained as compact batches.
    batches: Vec<Vec<ArrayRef>>,
    /// Data types of the ordering expressions, used to build the state field.
    ordering_dtypes: Vec<DataType>,
    /// The `ORDER BY` requirement inside the aggregate.
    ordering_req: LexOrdering,
    /// When true the input already satisfies `ordering_req`, so the pairs do
    /// not have to be sorted again before de-duplication.
    is_input_pre_ordered: bool,
}

impl OrderSensitiveMapAggAccumulator {
    /// Create a new accumulator for `map_agg(key, value ORDER BY ...)`.
    ///
    /// `ordering_dtypes` must hold one data type per entry of `ordering_req`.
    pub fn new(
        key_type: DataType,
        value_type: DataType,
        ordering_dtypes: Vec<DataType>,
        ordering_req: LexOrdering,
        is_input_pre_ordered: bool,
    ) -> Self {
        Self::new_with_fields(
            Arc::new(Field::new("key", key_type, false)),
            Arc::new(Field::new("value", value_type, true)),
            ordering_dtypes,
            ordering_req,
            is_input_pre_ordered,
        )
    }

    pub fn new_with_fields(
        key_field: FieldRef,
        value_field: FieldRef,
        ordering_dtypes: Vec<DataType>,
        ordering_req: LexOrdering,
        is_input_pre_ordered: bool,
    ) -> Self {
        Self {
            key_field,
            value_field,
            batches: Vec::new(),
            ordering_dtypes,
            ordering_req,
            is_input_pre_ordered,
        }
    }

    /// Sort options of each ordering expression, used when sorting the pairs
    /// and when merging partial states.
    fn sort_options(&self) -> Vec<SortOptions> {
        self.ordering_req.iter().map(|s| s.options).collect()
    }

    /// Sorts and de-duplicates all columns using the same row indices.
    #[allow(clippy::allow_attributes, clippy::mutable_key_type)] // ScalarValue has interior mutability but is intentionally used as hash key
    fn sorted_deduped(&self) -> Result<Vec<ArrayRef>> {
        // Track (batch, row) positions so sorting and de-duplication never
        // concatenate dictionary columns before losing rows are discarded.
        let mut rows: Vec<(usize, usize)> = self
            .batches
            .iter()
            .enumerate()
            .flat_map(|(batch, columns)| {
                (0..columns[0].len()).map(move |row| (batch, row))
            })
            .collect();
        if !self.is_input_pre_ordered {
            let converter = RowConverter::new(
                self.ordering_dtypes
                    .iter()
                    .zip(self.sort_options())
                    .map(|(dtype, options)| {
                        SortField::new_with_options(dtype.clone(), options)
                    })
                    .collect(),
            )?;
            let ordering_rows = self
                .batches
                .iter()
                .map(|batch| Ok(converter.convert_columns(&batch[2..])?))
                .collect::<Result<Vec<_>>>()?;
            rows.sort_by(|&(batch_a, row_a), &(batch_b, row_b)| {
                ordering_rows[batch_a]
                    .row(row_a)
                    .cmp(&ordering_rows[batch_b].row(row_b))
            });
        }
        let mut seen = HashSet::new();
        let mut winners: Vec<(usize, usize)> = Vec::new();
        for (batch, row) in rows {
            if seen.insert(ScalarValue::try_from_array(
                self.batches[batch][0].as_ref(),
                row,
            )?) {
                winners.push((batch, row));
            }
        }

        // Take only surviving rows from each batch before concatenating, then
        // permute back into the sorted winner order across batches.
        let mut per_batch_rows: Vec<Vec<u64>> = vec![Vec::new(); self.batches.len()];
        let mut batch_ranks = Vec::with_capacity(winners.len());
        for &(batch, row) in &winners {
            let batch_rows = &mut per_batch_rows[batch];
            batch_ranks.push((batch, batch_rows.len() as u64));
            batch_rows.push(row as u64);
        }
        let mut offsets = Vec::with_capacity(per_batch_rows.len());
        let mut offset = 0_u64;
        for batch_rows in &per_batch_rows {
            offsets.push(offset);
            offset += batch_rows.len() as u64;
        }
        let order = UInt64Array::from_iter_values(
            batch_ranks
                .into_iter()
                .map(|(batch, rank)| offsets[batch] + rank),
        );
        let order_is_identity = order.values().iter().copied().eq(0..order.len() as u64);
        let batch_indices: Vec<UInt64Array> =
            per_batch_rows.into_iter().map(UInt64Array::from).collect();

        std::iter::once(self.key_field.data_type())
            .chain(std::iter::once(self.value_field.data_type()))
            .chain(self.ordering_dtypes.iter())
            .enumerate()
            .map(|(column, dtype)| {
                let taken = self
                    .batches
                    .iter()
                    .zip(&batch_indices)
                    .filter(|(_, indices)| !indices.is_empty())
                    .map(|(batch, indices)| {
                        if indices
                            .values()
                            .iter()
                            .copied()
                            .eq(0..batch[0].len() as u64)
                        {
                            Ok(Arc::clone(&batch[column]))
                        } else {
                            take_compact(batch[column].as_ref(), indices)
                        }
                    })
                    .collect::<Result<Vec<_>>>()?;
                let array = match taken.as_slice() {
                    [] => new_empty_array(dtype),
                    [single] => Arc::clone(single),
                    _ => concat(&taken.iter().map(|a| a.as_ref()).collect::<Vec<_>>())?,
                };
                if order_is_identity {
                    Ok(array)
                } else {
                    Ok(take(&array, &order, None)?)
                }
            })
            .collect()
    }

    /// Builds the `List<Struct<ordering...>>` state column from the given
    /// ordering values. These must be the de-duplicated ordering values that
    /// align with the map state, so both pieces of state describe the same rows.
    fn evaluate_orderings(&self, ordering_values: &[ArrayRef]) -> Result<ScalarValue> {
        let fields = ordering_fields(&self.ordering_req, &self.ordering_dtypes);
        let struct_array =
            StructArray::try_new(Fields::from(fields), ordering_values.to_vec(), None)?;
        Ok(SingleRowListArrayBuilder::new(Arc::new(struct_array)).build_list_scalar())
    }
}

impl Accumulator for OrderSensitiveMapAggAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        assert_eq_or_internal_err!(
            values.len(),
            2 + self.ordering_dtypes.len(),
            "map_agg column count mismatch"
        );
        let keys = cast(&values[0], self.key_field.data_type())?;
        let vals = cast(values[1].as_ref(), self.value_field.data_type())?;

        for array in &values[1..] {
            assert_eq_or_internal_err!(
                keys.len(),
                array.len(),
                "map_agg column length mismatch"
            );
        }
        if keys.logical_null_count() != 0 {
            return exec_err!("map key cannot be null");
        }
        if !keys.is_empty() {
            let indices = UInt64Array::from_iter_values(0..keys.len() as u64);
            let mut batch = Vec::with_capacity(values.len());
            batch.push(take_compact(keys.as_ref(), &indices)?);
            batch.push(take_compact(vals.as_ref(), &indices)?);
            for (array, dtype) in values[2..].iter().zip(&self.ordering_dtypes) {
                batch.push(take_compact(cast(array, dtype)?.as_ref(), &indices)?);
            }
            self.batches.push(batch);
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        if states.is_empty() {
            return Ok(());
        }
        if states.len() != 2 {
            return exec_err!(
                "map_agg ordered merge expects 2 state columns, got {}",
                states.len()
            );
        }

        let map_array = states[0].as_map();
        let orderings = states[1].as_list::<i32>();

        // Individually ordered partitions are not globally ordered. Sort once
        // at output, including when the raw input was marked pre-ordered.
        self.is_input_pre_ordered = false;
        for row in 0..map_array.len() {
            if map_array.is_null(row) {
                continue;
            }
            let mut columns = map_row_to_arrays(map_array, row).to_vec();
            columns.extend_from_slice(orderings.value(row).as_struct().columns());
            self.update_batch(&columns)?;
        }
        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let rows = self.sorted_deduped()?;
        let orderings = self.evaluate_orderings(&rows[2..])?;
        let map = build_single_map_with_fields(
            Arc::clone(&rows[0]),
            Arc::clone(&rows[1]),
            &self.key_field,
            &self.value_field,
        )?;
        Ok(vec![map, orderings])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let rows = self.sorted_deduped()?;
        build_single_map_with_fields(
            Arc::clone(&rows[0]),
            Arc::clone(&rows[1]),
            &self.key_field,
            &self.value_field,
        )
    }

    fn size(&self) -> usize {
        let mut total =
            size_of_val(self) + batches_size(&self.batches) + self.key_field.size()
                - size_of_val(self.key_field.as_ref())
                + self.value_field.size()
                - size_of_val(self.value_field.as_ref());

        // ordering_dtypes: Vec spine plus the heap owned by each DataType.
        total += size_of::<DataType>() * self.ordering_dtypes.capacity();
        for dtype in &self.ordering_dtypes {
            total += dtype.size() - size_of_val(dtype);
        }

        total
    }
}

/// Builds a single-row `Map` array holding `keys` and `values`.
///
/// An empty input yields a one-row array that is NULL, so empty groups
/// evaluate to a NULL map just like [`MapAggAccumulator`] does.
fn build_single_map_with_fields(
    keys: ArrayRef,
    values: ArrayRef,
    key_field: &Field,
    value_field: &Field,
) -> Result<ScalarValue> {
    let entries_field = MapAgg::map_entries_field(key_field, value_field);
    let DataType::Struct(entry_fields) = entries_field.data_type() else {
        return internal_err!(
            "map_agg expected struct entries, got {}",
            entries_field.data_type()
        );
    };

    let entries = StructArray::try_new(entry_fields.clone(), vec![keys, values], None)?;

    let Ok(num_entries) = i32::try_from(entries.len()) else {
        return internal_err!(
            "map_agg produced {} entries which exceeds the map offset range",
            entries.len()
        );
    };
    let offsets = OffsetBuffer::new(ScalarBuffer::from(vec![0_i32, num_entries]));
    let nulls = entries.is_empty().then(|| NullBuffer::from(vec![false]));

    Ok(ScalarValue::Map(Arc::new(MapArray::try_new(
        entries_field,
        offsets,
        entries,
        nulls,
        false,
    )?)))
}

fn map_row_to_arrays(map: &MapArray, row: usize) -> [ArrayRef; 2] {
    let entries = map.value(row);
    [Arc::clone(entries.column(0)), Arc::clone(entries.column(1))]
}

/// Returns replacement data only when a dictionary in the array was compacted.
fn compact_sparse_key_dictionaries(data: &ArrayData) -> Result<Option<ArrayData>> {
    compact_sparse_key_dictionaries_range(data, 0, data.len())
}

/// Returns a replacement for `data.slice(offset, len)` when a dictionary in the
/// referenced range was compacted.
///
/// `offset` and `len` identify the logical range of `data` that is actually
/// referenced by parent arrays. This prevents sliced list/map parents from
/// causing sparsity checks and compaction to scan child elements outside the
/// visible range.
fn compact_sparse_key_dictionaries_range(
    data: &ArrayData,
    offset: usize,
    len: usize,
) -> Result<Option<ArrayData>> {
    match data.data_type() {
        DataType::Dictionary(_, _) => compact_dictionary_range(data, offset, len),
        DataType::List(_) | DataType::LargeList(_) | DataType::Map(_, _) => {
            compact_variable_sized_list_range(data, offset, len)
        }
        DataType::FixedSizeList(_, _) => compact_fixed_size_list_range(data, offset, len),
        DataType::ListView(_) | DataType::LargeListView(_) => {
            compact_list_view_range(data, offset, len)
        }
        DataType::Struct(_) => compact_struct_range(data, offset, len),
        _ => compact_generic_children_range(data, offset, len),
    }
}

fn slice_data(data: &ArrayData, offset: usize, len: usize) -> ArrayData {
    if offset == 0 && len == data.len() {
        data.clone()
    } else {
        data.slice(offset, len)
    }
}

fn compact_dictionary_range(
    data: &ArrayData,
    offset: usize,
    len: usize,
) -> Result<Option<ArrayData>> {
    let sliced = slice_data(data, offset, len);
    let compacted = if !sliced.child_data().is_empty()
        && sliced.child_data()[0].len()
            > MAX_DICTIONARY_VALUES_PER_ROW.saturating_mul(sliced.len())
    {
        let dictionary = make_array(sliced.clone());
        let array = dictionary.as_ref();
        Some(downcast_dictionary_array! {
            array => compact_dictionary(array)?.into_data(),
            t => return internal_err!("expected a dictionary array, got {t}"),
        })
    } else {
        None
    };

    let base = compacted.as_ref().unwrap_or(&sliced);
    let mut children = None;
    for (i, child) in base.child_data().iter().enumerate() {
        if let Some(child) = compact_sparse_key_dictionaries_range(child, 0, child.len())?
        {
            children.get_or_insert_with(|| base.child_data().to_vec())[i] = child;
        }
    }
    match children {
        Some(children) => Ok(Some(
            base.clone().into_builder().child_data(children).build()?,
        )),
        None => Ok(compacted),
    }
}

fn compact_variable_sized_list_range(
    data: &ArrayData,
    offset: usize,
    len: usize,
) -> Result<Option<ArrayData>> {
    let view = slice_data(data, offset, len);
    let child = &view.child_data()[0];
    let (child_offset, child_len) = match data.data_type() {
        DataType::List(_) | DataType::Map(_, _) => list_child_range::<i32>(&view, child)?,
        DataType::LargeList(_) => list_child_range::<i64>(&view, child)?,
        t => return internal_err!("expected list-like type, got {t}"),
    };

    let Some(new_child) =
        compact_sparse_key_dictionaries_range(child, child_offset, child_len)?
    else {
        return Ok(None);
    };

    let offsets = rebased_offsets(&view, child_offset)?;
    Ok(Some(
        view.into_builder()
            .buffers(vec![offsets])
            .child_data(vec![new_child])
            .build()?,
    ))
}

fn list_child_range<O: OffsetSizeTrait>(
    list_data: &ArrayData,
    child: &ArrayData,
) -> Result<(usize, usize)> {
    let offsets = list_data.buffers()[0].typed_data::<O>();
    let start = offsets
        .first()
        .ok_or_else(|| {
            datafusion_common::internal_datafusion_err!("list offsets buffer was empty")
        })?
        .as_usize();
    let end = offsets
        .last()
        .ok_or_else(|| {
            datafusion_common::internal_datafusion_err!("list offsets buffer was empty")
        })?
        .as_usize();
    let _ = child;
    Ok((start, end.saturating_sub(start)))
}

fn rebased_offsets(
    list_data: &ArrayData,
    child_offset: usize,
) -> Result<arrow::buffer::Buffer> {
    match list_data.data_type() {
        DataType::List(_) | DataType::Map(_, _) => {
            rebased_offsets_typed::<i32>(list_data, child_offset)
        }
        DataType::LargeList(_) => rebased_offsets_typed::<i64>(list_data, child_offset),
        t => internal_err!("expected list-like type, got {t}"),
    }
}

fn rebased_offsets_typed<O: OffsetSizeTrait>(
    list_data: &ArrayData,
    child_offset: usize,
) -> Result<arrow::buffer::Buffer> {
    let offsets = list_data.buffers()[0].typed_data::<O>();
    let base = O::usize_as(child_offset);
    let rebased: ScalarBuffer<O> = offsets.iter().map(|&o| o - base).collect();
    Ok(rebased.into_inner())
}

fn compact_fixed_size_list_range(
    data: &ArrayData,
    offset: usize,
    len: usize,
) -> Result<Option<ArrayData>> {
    let view = slice_data(data, offset, len);
    let DataType::FixedSizeList(_, size) = view.data_type().clone() else {
        return internal_err!("expected FixedSizeList");
    };
    let value_len = size as usize;
    let child_offset = view.offset() * value_len;
    let child_len = view.len() * value_len;
    let child = &view.child_data()[0];
    let Some(new_child) =
        compact_sparse_key_dictionaries_range(child, child_offset, child_len)?
    else {
        return Ok(None);
    };
    Ok(Some(
        view.into_builder().child_data(vec![new_child]).build()?,
    ))
}

fn compact_list_view_range(
    data: &ArrayData,
    offset: usize,
    len: usize,
) -> Result<Option<ArrayData>> {
    let view = slice_data(data, offset, len);
    let child = &view.child_data()[0];
    let (child_offset, child_len) = list_view_child_range(&view)?;
    let Some((child_offset, child_len)) = child_offset.zip(child_len) else {
        return Ok(None);
    };
    let Some(new_child) =
        compact_sparse_key_dictionaries_range(child, child_offset, child_len)?
    else {
        return Ok(None);
    };

    let (offsets_buffer, sizes_buffer) = rebased_list_view_buffers(&view, child_offset)?;
    Ok(Some(
        view.into_builder()
            .buffers(vec![offsets_buffer, sizes_buffer])
            .child_data(vec![new_child])
            .build()?,
    ))
}

fn list_view_child_range(data: &ArrayData) -> Result<(Option<usize>, Option<usize>)> {
    match data.data_type() {
        DataType::ListView(_) => list_view_child_range_typed::<i32>(data),
        DataType::LargeListView(_) => list_view_child_range_typed::<i64>(data),
        t => internal_err!("expected ListView type, got {t}"),
    }
}

fn list_view_child_range_typed<O: OffsetSizeTrait>(
    data: &ArrayData,
) -> Result<(Option<usize>, Option<usize>)> {
    let offsets = data.buffers()[0].typed_data::<O>();
    let sizes = data.buffers()[1].typed_data::<O>();
    let nulls = data.nulls();
    let mut min_start: Option<usize> = None;
    let mut max_end: usize = 0;
    for i in 0..data.len() {
        if nulls.is_some_and(|n| n.is_null(i)) {
            continue;
        }
        let size = sizes[i].as_usize();
        if size == 0 {
            continue;
        }
        let start = offsets[i].as_usize();
        let end = start + size;
        min_start = Some(min_start.map_or(start, |m| m.min(start)));
        max_end = max_end.max(end);
    }
    let Some(min_start) = min_start else {
        return Ok((None, None));
    };
    Ok((Some(min_start), Some(max_end - min_start)))
}

fn rebased_list_view_buffers(
    data: &ArrayData,
    child_offset: usize,
) -> Result<(arrow::buffer::Buffer, arrow::buffer::Buffer)> {
    match data.data_type() {
        DataType::ListView(_) => {
            rebased_list_view_buffers_typed::<i32>(data, child_offset)
        }
        DataType::LargeListView(_) => {
            rebased_list_view_buffers_typed::<i64>(data, child_offset)
        }
        t => internal_err!("expected ListView type, got {t}"),
    }
}

fn rebased_list_view_buffers_typed<O: OffsetSizeTrait>(
    data: &ArrayData,
    child_offset: usize,
) -> Result<(arrow::buffer::Buffer, arrow::buffer::Buffer)> {
    let offsets = data.buffers()[0].typed_data::<O>();
    let sizes = data.buffers()[1].typed_data::<O>();
    let base = O::usize_as(child_offset);
    let rebased: ScalarBuffer<O> = offsets.iter().map(|&o| o - base).collect();
    let sizes_buf: ScalarBuffer<O> = sizes.iter().copied().collect();
    Ok((rebased.into_inner(), sizes_buf.into_inner()))
}

fn compact_struct_range(
    data: &ArrayData,
    offset: usize,
    len: usize,
) -> Result<Option<ArrayData>> {
    let view = slice_data(data, offset, len);
    let mut children = None;
    for (i, child) in view.child_data().iter().enumerate() {
        if let Some(child) =
            compact_sparse_key_dictionaries_range(child, view.offset(), view.len())?
        {
            children.get_or_insert_with(|| view.child_data().to_vec())[i] = child;
        }
    }
    match children {
        Some(children) => Ok(Some(view.into_builder().child_data(children).build()?)),
        None => Ok(None),
    }
}

fn compact_generic_children_range(
    data: &ArrayData,
    offset: usize,
    len: usize,
) -> Result<Option<ArrayData>> {
    if data.child_data().is_empty() {
        return Ok(None);
    }
    let view = slice_data(data, offset, len);
    let mut children = None;
    for (i, child) in view.child_data().iter().enumerate() {
        // Without type-specific knowledge, preserve prior behavior by
        // traversing the full child.
        if let Some(child) = compact_sparse_key_dictionaries_range(child, 0, child.len())?
        {
            children.get_or_insert_with(|| view.child_data().to_vec())[i] = child;
        }
    }
    match children {
        Some(children) => Ok(Some(view.into_builder().child_data(children).build()?)),
        None => Ok(None),
    }
}

fn contains_list_view(data_type: &DataType) -> bool {
    match data_type {
        DataType::ListView(_) | DataType::LargeListView(_) => true,
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _) => contains_list_view(field.data_type()),
        DataType::Struct(fields) => fields
            .iter()
            .any(|field| contains_list_view(field.data_type())),
        _ => false,
    }
}

fn take_compact(array: &dyn Array, indices: &UInt64Array) -> Result<ArrayRef> {
    if !contains_list_view(array.data_type()) {
        return compact_payload(take(array, indices, None)?);
    }

    // Arrow's List take copies each nested ListView range independently. Gather
    // child rows together so overlapping views can still share their payload.
    match array.data_type() {
        DataType::ListView(field) => take_list_view::<i32>(array, field, indices),
        DataType::LargeListView(field) => take_list_view::<i64>(array, field, indices),
        DataType::List(_) => take_list(array.as_list::<i32>(), indices),
        DataType::LargeList(_) => take_list(array.as_list::<i64>(), indices),
        DataType::Map(field, ordered) => {
            let array = array.as_map();
            let (offsets, entries, nulls) = take_list_children(
                array,
                array.value_offsets(),
                array.entries(),
                indices,
            )?;
            Ok(Arc::new(MapArray::try_new(
                Arc::clone(field),
                offsets,
                entries.as_struct().clone(),
                nulls,
                *ordered,
            )?))
        }
        DataType::FixedSizeList(field, size) => {
            let array = array.as_fixed_size_list();
            let stride = *size as u64;
            let child_indices =
                UInt64Array::from_iter_values(indices.values().iter().flat_map(|&row| {
                    let start = row * stride;
                    start..start + stride
                }));
            Ok(Arc::new(FixedSizeListArray::try_new_with_length(
                Arc::clone(field),
                *size,
                take_compact(array.values().as_ref(), &child_indices)?,
                take_nulls(array, indices),
                indices.len(),
            )?))
        }
        DataType::Struct(fields) => {
            let array = array.as_struct();
            let columns = array
                .columns()
                .iter()
                .map(|child| take_compact(child.as_ref(), indices))
                .collect::<Result<Vec<_>>>()?;
            Ok(Arc::new(StructArray::try_new_with_length(
                fields.clone(),
                columns,
                take_nulls(array, indices),
                indices.len(),
            )?))
        }
        _ => unreachable!(),
    }
}

fn take_nulls(array: &dyn Array, indices: &UInt64Array) -> Option<NullBuffer> {
    let nulls = array.nulls()?;
    Some(
        indices
            .values()
            .iter()
            .map(|&row| nulls.is_valid(row as usize))
            .collect(),
    )
}

fn take_list<O: OffsetSizeTrait>(
    list: &GenericListArray<O>,
    indices: &UInt64Array,
) -> Result<ArrayRef> {
    let (offsets, values, nulls) =
        take_list_children(list, list.value_offsets(), list.values().as_ref(), indices)?;
    Ok(Arc::new(GenericListArray::try_new(
        Arc::clone(list.value_field()),
        offsets,
        values,
        nulls,
    )?))
}

fn take_list_children<O: OffsetSizeTrait>(
    array: &dyn Array,
    offsets: &[O],
    child: &dyn Array,
    indices: &UInt64Array,
) -> Result<(OffsetBuffer<O>, ArrayRef, Option<NullBuffer>)> {
    let mut child_indices = Vec::new();
    let mut new_offsets = Vec::with_capacity(indices.len() + 1);
    new_offsets.push(O::usize_as(0));
    for &row in indices.values() {
        let row = row as usize;
        if array.is_valid(row) {
            child_indices.extend(
                offsets[row].as_usize() as u64..offsets[row + 1].as_usize() as u64,
            );
        }
        new_offsets.push(O::from_usize(child_indices.len()).ok_or_else(|| {
            arrow::error::ArrowError::OffsetOverflowError(child_indices.len())
        })?);
    }
    Ok((
        OffsetBuffer::new(new_offsets.into()),
        take_compact(child, &UInt64Array::from(child_indices))?,
        take_nulls(array, indices),
    ))
}

fn take_list_view<O: OffsetSizeTrait>(
    array: &dyn Array,
    field: &FieldRef,
    indices: &UInt64Array,
) -> Result<ArrayRef> {
    let taken = take(array, indices, None)?;
    let list = taken.as_list_view::<O>();
    let (offsets, sizes, values) = match compact_list_view_values(list, take_compact)? {
        Some(compacted) => compacted,
        None => {
            // Even a fully referenced child may be a slice of a larger allocation.
            let indices = UInt64Array::from_iter_values(0..list.values().len() as u64);
            (
                list.offsets().clone(),
                list.sizes().clone(),
                take_compact(list.values().as_ref(), &indices)?,
            )
        }
    };
    Ok(Arc::new(GenericListViewArray::try_new(
        Arc::clone(field),
        offsets,
        sizes,
        values,
        list.nulls().cloned(),
    )?))
}

fn concat_column(
    batches: &[Vec<ArrayRef>],
    column: usize,
    dtype: &DataType,
) -> Result<ArrayRef> {
    if batches.is_empty() {
        return Ok(new_empty_array(dtype));
    }
    if batches.len() == 1 {
        return Ok(Arc::clone(&batches[0][column]));
    }
    let arrays = batches
        .iter()
        .map(|batch| batch[column].as_ref())
        .collect::<Vec<_>>();
    Ok(concat(&arrays)?)
}

fn batches_size(batches: &Vec<Vec<ArrayRef>>) -> usize {
    batches.capacity() * size_of::<Vec<ArrayRef>>()
        + batches
            .iter()
            .map(|batch| {
                batch.capacity() * size_of::<ArrayRef>()
                    + batch
                        .iter()
                        .map(|array| array.get_array_memory_size())
                        .sum::<usize>()
            })
            .sum::<usize>()
}

#[cfg(test)]
mod tests {
    use super::*;

    use arrow::array::{
        Int32Array, LargeListViewArray, ListArray, ListViewArray, RecordBatch,
        StringArray,
    };
    use arrow::datatypes::Schema;

    fn map_agg_accumulator() -> Result<MapAggAccumulator> {
        MapAggAccumulator::try_new(DataType::Utf8, DataType::Int32)
    }

    #[test]
    fn map_agg_builds_map_from_batches() -> Result<()> {
        let mut acc = map_agg_accumulator()?;

        acc.update_batch(&[
            Arc::new(StringArray::from(vec!["a", "b"])),
            Arc::new(Int32Array::from(vec![Some(1), None])),
        ])?;
        acc.update_batch(&[
            Arc::new(StringArray::from(vec!["c"])),
            Arc::new(Int32Array::from(vec![Some(3)])),
        ])?;

        let ScalarValue::Map(map) = acc.evaluate()? else {
            panic!("expected map scalar");
        };
        assert_eq!(map.len(), 1);
        assert!(map.is_valid(0));
        assert_eq!(map.value_offsets(), &[0, 3]);

        let map_keys = map.keys().as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(map_keys, &StringArray::from(vec!["a", "b", "c"]));

        let map_values = map.values().as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(map_values, &Int32Array::from(vec![Some(1), None, Some(3)]));

        Ok(())
    }

    #[test]
    fn map_agg_output_and_state_match_declared_schema() -> Result<()> {
        let key_type = DataType::Utf8;
        let value_type =
            DataType::Struct(Fields::from(vec![Field::new("n", DataType::Int32, true)]));
        let agg = MapAgg::default();
        let return_field = Arc::new(Field::new(
            "map_agg",
            agg.return_type(&[key_type.clone(), value_type.clone()])?,
            true,
        ));
        let state_fields = agg.state_fields(StateFieldsArgs {
            name: agg.name(),
            input_fields: &[
                Arc::new(Field::new("key", key_type.clone(), false)),
                Arc::new(Field::new("value", value_type.clone(), true)),
            ],
            return_field: Arc::clone(&return_field),
            ordering_fields: &[],
            is_distinct: false,
        })?;
        let mut acc = MapAggAccumulator::try_new(key_type, value_type)?;
        let values = StructArray::from(vec![(
            Arc::new(Field::new("n", DataType::Int32, false)),
            Arc::new(Int32Array::from(vec![1])) as ArrayRef,
        )]);
        acc.update_batch(&[Arc::new(StringArray::from(vec!["a"])), Arc::new(values)])?;

        RecordBatch::try_new(
            Arc::new(Schema::new(vec![return_field])),
            vec![acc.evaluate()?.to_array()?],
        )?;
        let state = acc
            .state()?
            .iter()
            .map(ScalarValue::to_array)
            .collect::<Result<Vec<_>>>()?;
        RecordBatch::try_new(Arc::new(Schema::new(state_fields)), state)?;
        Ok(())
    }

    #[test]
    fn duplicate_key_handling() -> Result<()> {
        let mut acc = map_agg_accumulator()?;
        acc.update_batch(&[
            Arc::new(StringArray::from(vec!["a", "b"])),
            Arc::new(Int32Array::from(vec![Some(1), Some(23)])),
        ])?;
        acc.update_batch(&[
            Arc::new(StringArray::from(vec!["a"])),
            Arc::new(Int32Array::from(vec![Some(3)])),
        ])?;

        let ScalarValue::Map(map) = acc.evaluate()? else {
            panic!("expected map scalar");
        };
        // De-duplication is first-wins: the later `a` pair is dropped and the
        // surviving entries keep their input order.
        assert_eq!(map.len(), 1);
        assert!(map.is_valid(0));
        assert_eq!(map.value_offsets(), &[0, 2]);

        let map_keys = map.keys().as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(map_keys, &StringArray::from(vec!["a", "b"]));

        let map_values = map.values().as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(map_values, &Int32Array::from(vec![Some(1), Some(23)]));

        Ok(())
    }

    #[test]
    fn map_agg_empty_group_produces_null_map() -> Result<()> {
        let mut acc = map_agg_accumulator()?;
        let map_type =
            MapAgg::default().return_type(&[DataType::Utf8, DataType::Int32])?;

        acc.update_batch(&[
            Arc::new(StringArray::from(Vec::<&str>::new())),
            Arc::new(Int32Array::from(Vec::<i32>::new())),
        ])?;

        assert_eq!(acc.evaluate()?, ScalarValue::try_new_null(&map_type)?);
        Ok(())
    }

    #[test]
    fn map_agg_null_key_errors() -> Result<()> {
        let mut acc = map_agg_accumulator()?;
        let err = acc
            .update_batch(&[
                Arc::new(StringArray::from(vec![Some("a"), None])),
                Arc::new(Int32Array::from(vec![Some(1), Some(2)])),
            ])
            .unwrap_err();
        assert!(
            err.to_string().contains("map key cannot be null"),
            "unexpected error: {err}"
        );
        Ok(())
    }

    #[test]
    fn map_agg_state_merge_roundtrip() -> Result<()> {
        let mut acc = map_agg_accumulator()?;
        acc.update_batch(&[
            Arc::new(StringArray::from(vec!["a", "b"])),
            Arc::new(Int32Array::from(vec![1, 2])),
        ])?;
        acc.update_batch(&[
            Arc::new(StringArray::from(vec!["c"])),
            Arc::new(Int32Array::from(vec![3])),
        ])?;

        let expected = acc.evaluate()?;
        let state = acc.state()?;
        assert_eq!(state.len(), 1);
        assert_eq!(state[0], expected);

        let state_arrays: Vec<ArrayRef> =
            state.iter().map(|s| s.to_array()).collect::<Result<_>>()?;
        let mut merged = map_agg_accumulator()?;
        merged.merge_batch(&state_arrays)?;

        // Merging state back in must not change the accumulated map
        assert_eq!(merged.evaluate()?, expected);
        Ok(())
    }

    #[test]
    fn map_agg_update_batch_rejects_mismatched_lengths() {
        let mut acc = map_agg_accumulator().unwrap();
        let err = acc
            .update_batch(&[
                Arc::new(StringArray::from(vec!["a", "b"])),
                Arc::new(Int32Array::from(vec![1])),
            ])
            .unwrap_err();
        assert!(
            err.to_string().contains("key/value length mismatch"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn map_agg_name() {
        assert_eq!(MapAgg::default().name(), "map_agg");
    }

    #[test]
    fn map_agg_return_type_builds_map() {
        let map_type = MapAgg::default()
            .return_type(&[DataType::Utf8, DataType::Int32])
            .unwrap();

        let DataType::Map(entries, false) = map_type else {
            panic!("expected Map, got {map_type:?}");
        };
        let DataType::Struct(fields) = entries.data_type() else {
            panic!("expected entries Struct, got {:?}", entries.data_type());
        };
        assert_eq!(fields.len(), 2);
        assert_eq!(fields[0].name(), "key");
        assert_eq!(fields[0].data_type(), &DataType::Utf8);
        assert!(!fields[0].is_nullable());
        assert_eq!(fields[1].name(), "value");
        assert_eq!(fields[1].data_type(), &DataType::Int32);
        assert!(fields[1].is_nullable());
    }

    #[test]
    fn map_agg_udaf_is_registered_singleton() {
        let udaf = map_agg_udaf();
        assert_eq!(udaf.name(), "map_agg");
        assert!(Arc::ptr_eq(&udaf, &map_agg_udaf()));
    }

    /// Accumulator ordered by an `Int32` `ord` column (ascending, nulls last).
    fn ordered_accumulator(
        is_input_pre_ordered: bool,
    ) -> Result<OrderSensitiveMapAggAccumulator> {
        use datafusion_physical_expr::expressions::Column;
        use datafusion_physical_expr_common::physical_expr::PhysicalExpr;
        use datafusion_physical_expr_common::sort_expr::PhysicalSortExpr;

        let schema = Schema::new(vec![
            Field::new("key", DataType::Utf8, true),
            Field::new("value", DataType::Int32, true),
            Field::new("ord", DataType::Int32, true),
        ]);
        let ord_expr = Arc::new(
            Column::new_with_schema("ord", &schema).expect("column not in schema"),
        ) as Arc<dyn PhysicalExpr>;
        let ordering = LexOrdering::new(vec![PhysicalSortExpr::new(
            ord_expr,
            SortOptions::new(false, false),
        )])
        .unwrap();

        Ok(OrderSensitiveMapAggAccumulator::new(
            DataType::Utf8,
            DataType::Int32,
            vec![DataType::Int32],
            ordering,
            is_input_pre_ordered,
        ))
    }

    /// `(key, value, ord)` input batch for [`ordered_accumulator`].
    fn ordered_batch(keys: &[&str], values: &[i32], ord: &[i32]) -> Vec<ArrayRef> {
        vec![
            Arc::new(StringArray::from(keys.to_vec())),
            Arc::new(Int32Array::from(values.to_vec())),
            Arc::new(Int32Array::from(ord.to_vec())),
        ]
    }

    #[test]
    fn ordered_map_agg_sorts_and_keeps_first_pair_per_key() -> Result<()> {
        let mut acc = ordered_accumulator(false)?;
        acc.update_batch(&ordered_batch(&["a", "b", "a"], &[10, 20, 30], &[3, 1, 2]))?;

        // State carries the map plus the parallel ordering column.
        assert_eq!(acc.state()?.len(), 2);

        let ScalarValue::Map(map) = acc.evaluate()? else {
            panic!("expected map scalar");
        };
        // Ordered by `ord`, so `b` (ord 1) comes first; of the two `a` pairs the
        // one with the smaller `ord` wins the de-duplication.
        assert_eq!(map.value_offsets(), &[0, 2]);
        let map_keys = map.keys().as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(map_keys, &StringArray::from(vec!["b", "a"]));
        let map_values = map.values().as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(map_values, &Int32Array::from(vec![20, 30]));

        Ok(())
    }

    fn assert_ordered_map_agg_normalizes_ordering_type(
        is_input_pre_ordered: bool,
    ) -> Result<()> {
        let mut acc = ordered_accumulator(is_input_pre_ordered)?;
        let declared_field = Arc::new(Field::new("n", DataType::Int32, true));
        acc.ordering_dtypes[0] =
            DataType::Struct(Fields::from(vec![Arc::clone(&declared_field)]));
        let (keys, values, order) = if is_input_pre_ordered {
            (["a", "b"], [10, 20], [1, 2])
        } else {
            (["b", "a"], [20, 10], [2, 1])
        };
        let order = StructArray::from(vec![(
            Arc::new(Field::new("n", DataType::Int32, false)),
            Arc::new(Int32Array::from(order.to_vec())) as ArrayRef,
        )]);
        acc.update_batch(&[
            Arc::new(StringArray::from(keys.to_vec())),
            Arc::new(Int32Array::from(values.to_vec())),
            Arc::new(order),
        ])?;

        let result = acc.evaluate()?;
        let ScalarValue::Map(map) = &result else {
            panic!("expected map scalar");
        };
        assert_eq!(
            map.keys().as_string::<i32>(),
            &StringArray::from(vec!["a", "b"])
        );
        assert_eq!(map.values().as_primitive(), &Int32Array::from(vec![10, 20]));

        let state = acc.state()?;
        assert_eq!(state[0], result);
        let orderings = state[1].to_array()?;
        let entries = orderings.as_list::<i32>().value(0);
        let expected = StructArray::from(vec![(
            declared_field,
            Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef,
        )]);
        assert_eq!(entries.as_struct().column(0).as_struct(), &expected);
        Ok(())
    }

    #[test]
    fn ordered_map_agg_normalizes_presorted_ordering_type() -> Result<()> {
        assert_ordered_map_agg_normalizes_ordering_type(true)
    }

    #[test]
    fn ordered_map_agg_normalizes_unsorted_ordering_type() -> Result<()> {
        assert_ordered_map_agg_normalizes_ordering_type(false)
    }

    #[test]
    fn ordered_map_agg_detaches_input_slices() -> Result<()> {
        let keys = StringArray::from_iter_values((0..10_000).map(|i| format!("key-{i}")));
        let values = Int32Array::from_iter_values(0..10_000);
        let orderings = Int32Array::from_iter_values((0..10_000).rev());
        let mut acc = ordered_accumulator(false)?;
        acc.update_batch(&[
            Arc::new(keys.slice(3, 1)),
            Arc::new(values.slice(3, 1)),
            Arc::new(orderings.slice(3, 1)),
        ])?;
        let size = acc.size();
        assert!(size < 4_000, "one retained row uses {size} bytes");

        let result = acc.evaluate()?;
        let ScalarValue::Map(map) = &result else {
            panic!("expected map scalar");
        };
        assert_eq!(
            map.keys().as_string::<i32>(),
            &StringArray::from(vec!["key-3"])
        );
        assert_eq!(map.values().as_primitive(), &Int32Array::from(vec![3]));

        let state = acc.state()?;
        assert_eq!(state[0], result);
        let orderings = state[1].to_array()?;
        let entries = orderings.as_list::<i32>().value(0);
        assert_eq!(
            entries.as_struct().column(0).as_primitive(),
            &Int32Array::from(vec![9996])
        );
        Ok(())
    }

    #[test]
    fn ordered_map_agg_merges_partition_states_in_ordering() -> Result<()> {
        let mut lhs = ordered_accumulator(true)?;
        lhs.update_batch(&ordered_batch(&["a", "c"], &[1, 3], &[1, 3]))?;

        let mut rhs = ordered_accumulator(false)?;
        rhs.update_batch(&ordered_batch(&["b", "a"], &[2, 4], &[2, 4]))?;
        let state = rhs
            .state()?
            .iter()
            .map(ScalarValue::to_array)
            .collect::<Result<Vec<_>>>()?;
        lhs.merge_batch(&state)?;

        let ScalarValue::Map(map) = lhs.evaluate()? else {
            panic!("expected map scalar");
        };
        // Both partitions interleave on `ord`: a(1), b(2), c(3), a(4) -- and
        // the trailing `a` loses the de-duplication to the earlier one.
        assert_eq!(map.value_offsets(), &[0, 3]);
        let map_keys = map.keys().as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(map_keys, &StringArray::from(vec!["a", "b", "c"]));
        let map_values = map.values().as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(map_values, &Int32Array::from(vec![1, 2, 3]));

        Ok(())
    }

    #[test]
    fn ordered_map_agg_null_key_errors() -> Result<()> {
        let mut acc = ordered_accumulator(false)?;
        let err = acc
            .update_batch(&[
                Arc::new(StringArray::from(vec![Some("a"), None])),
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(Int32Array::from(vec![1, 2])),
            ])
            .unwrap_err();
        assert!(err.to_string().contains("map key cannot be null"));
        assert!(acc.evaluate()?.is_null());
        Ok(())
    }

    #[test]
    fn map_agg_dictionary_null_keys() -> Result<()> {
        use arrow::array::DictionaryArray;
        use arrow::datatypes::Int32Type;

        let keys: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![0, 1]),
            Arc::new(StringArray::from(vec![Some("a"), None])),
        )?);
        assert_eq!(keys.null_count(), 0);
        for ordered in [false, true] {
            let mut acc: Box<dyn Accumulator> = if ordered {
                let mut acc = ordered_accumulator(false)?;
                acc.key_field =
                    Arc::new(Field::new("key", keys.data_type().clone(), false));
                Box::new(acc)
            } else {
                Box::new(MapAggAccumulator::try_new(
                    keys.data_type().clone(),
                    DataType::Int32,
                )?)
            };
            let mut values = vec![
                Arc::clone(&keys),
                Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef,
            ];
            if ordered {
                values.push(Arc::clone(&values[1]));
            }
            let err = acc.update_batch(&values).unwrap_err();
            assert!(err.to_string().contains("map key cannot be null"));
            assert!(acc.evaluate()?.is_null());
        }
        Ok(())
    }

    #[test]
    fn map_agg_duplicate_payloads_are_not_retained() -> Result<()> {
        let mut acc = map_agg_accumulator()?;
        let batch = [
            Arc::new(StringArray::from(vec!["a"])) as ArrayRef,
            Arc::new(Int32Array::from(vec![1])) as ArrayRef,
        ];
        acc.update_batch(&batch)?;
        let size = acc.size();
        let expected = acc.evaluate()?;
        for _ in 0..10 {
            acc.update_batch(&batch)?;
            acc.merge_batch(&[expected.to_array()?])?;
            assert_eq!(acc.evaluate()?, expected);
            assert_eq!(acc.size(), size);
        }
        Ok(())
    }

    #[test]
    fn ordered_map_agg_empty_state_roundtrip() -> Result<()> {
        let mut acc = ordered_accumulator(false)?;
        let expected = acc.evaluate()?;
        assert_eq!(
            expected,
            ScalarValue::try_new_null(&MapAgg::map_data_type(
                &DataType::Utf8,
                &DataType::Int32,
            ))?
        );
        let state = acc
            .state()?
            .iter()
            .map(ScalarValue::to_array)
            .collect::<Result<Vec<_>>>()?;
        acc.merge_batch(&state)?;
        assert_eq!(acc.evaluate()?, expected);
        acc.update_batch(&ordered_batch(&["a"], &[1], &[1]))?;
        acc.merge_batch(&state)?;
        assert_eq!(acc.evaluate()?, acc.state()?[0]);
        Ok(())
    }

    #[test]
    fn map_agg_compacts_list_view_payloads() -> Result<()> {
        let values = ListViewArray::try_new(
            Arc::new(Field::new_list_field(DataType::Int32, true)),
            vec![0, 9_998].into(),
            vec![9_998, 2].into(),
            Arc::new(Int32Array::from_iter_values(0..10_000)),
            None,
        )?;
        let value: ArrayRef = Arc::new(values.slice(1, 1));
        let wrapped: ArrayRef = Arc::new(StructArray::try_new(
            Fields::from(vec![Field::new("items", value.data_type().clone(), true)]),
            vec![Arc::clone(&value)],
            None,
        )?);
        let fixed_size: ArrayRef = Arc::new(FixedSizeListArray::try_new(
            Arc::new(Field::new_list_field(value.data_type().clone(), true)),
            1,
            Arc::clone(&value),
            None,
        )?);
        for input in [value, wrapped, fixed_size] {
            let mut acc =
                MapAggAccumulator::try_new(DataType::Int32, input.data_type().clone())?;
            acc.update_batch(&[Arc::new(Int32Array::from(vec![42])), input])?;

            let size = acc.size();
            assert!(size < 4_000, "one retained row uses {size} bytes");
            let ScalarValue::Map(map) = acc.evaluate()? else {
                panic!("expected map scalar");
            };
            let output = match map.values().data_type() {
                DataType::Struct(_) => map.values().as_struct().column(0),
                DataType::FixedSizeList(_, _) => {
                    map.values().as_fixed_size_list().values()
                }
                _ => map.values(),
            };
            let lists = output.as_list_view::<i32>();
            assert_eq!(lists.len(), 1);
            assert_eq!(lists.values().len(), 2);
            assert_eq!(
                lists.value(0).as_primitive(),
                &Int32Array::from(vec![9_998, 9_999])
            );
        }
        Ok(())
    }

    #[test]
    fn map_agg_shares_overlapping_list_view_payloads() -> Result<()> {
        let child = Int32Array::from_iter_values(0..10_000);
        // Exercise both a sparse child and a fully referenced slice of that child.
        for (child, base) in [(child.clone(), 9_992), (child.slice(9_992, 6), 0)] {
            let values = LargeListViewArray::try_new(
                Arc::new(Field::new_list_field(DataType::Int32, true)),
                vec![base + 2, base + 2, base].into(),
                vec![4, 4, 4].into(),
                Arc::new(child),
                None,
            )?;
            let mut acc =
                MapAggAccumulator::try_new(DataType::Int32, values.data_type().clone())?;
            acc.update_batch(&[
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(values.clone()),
            ])?;

            let size = acc.size();
            assert!(size < 4_000, "three retained rows use {size} bytes");
            let ScalarValue::Map(map) = acc.evaluate()? else {
                panic!("expected map scalar");
            };
            let lists = map.values().as_list_view::<i64>();
            assert_eq!(lists.values().len(), 6);
            assert_eq!(lists, &values);

            let mut ordered = ordered_accumulator(false)?;
            ordered.value_field =
                Arc::new(Field::new("value", values.data_type().clone(), true));
            ordered.update_batch(&[
                Arc::new(StringArray::from(vec!["a", "b", "c"])),
                Arc::new(values.clone()),
                Arc::new(Int32Array::from(vec![1, 2, 3])),
            ])?;
            let size = ordered.size();
            assert!(size < 4_000, "three retained ordered rows use {size} bytes");
            assert_eq!(
                ordered.batches[0][1].as_list_view::<i64>().values().len(),
                6
            );
            let ScalarValue::Map(map) = ordered.evaluate()? else {
                panic!("expected map scalar");
            };
            assert_eq!(map.values().as_list_view::<i64>(), &values);
        }
        Ok(())
    }

    #[test]
    fn ordered_map_agg_compacts_deduplicated_list_view_payload() -> Result<()> {
        let values = ListViewArray::try_new(
            Arc::new(Field::new_list_field(DataType::Int32, true)),
            vec![0, 2].into(),
            vec![2, 9_998].into(),
            Arc::new(Int32Array::from_iter_values(0..10_000)),
            None,
        )?;
        let mut acc = ordered_accumulator(false)?;
        acc.value_field = Arc::new(Field::new("value", values.data_type().clone(), true));
        acc.update_batch(&[
            Arc::new(StringArray::from(vec!["a", "a"])),
            Arc::new(values),
            Arc::new(Int32Array::from(vec![1, 2])),
        ])?;

        for output in [acc.evaluate()?, acc.state()?.remove(0)] {
            let ScalarValue::Map(map) = output else {
                panic!("expected map scalar");
            };
            let lists = map.values().as_list_view::<i32>();
            assert_eq!(lists.len(), 1);
            assert!(lists.get_buffer_memory_size() < 4_000);
            assert_eq!(lists.values().as_primitive(), &Int32Array::from(vec![0, 1]));
            assert_eq!(lists.value(0).as_primitive(), &Int32Array::from(vec![0, 1]));
        }
        Ok(())
    }

    #[test]
    fn map_agg_shares_overlapping_list_views_inside_a_list() -> Result<()> {
        let views = ListViewArray::try_new(
            Arc::new(Field::new_list_field(DataType::Int32, true)),
            vec![9_994, 9_994, 9_992].into(),
            vec![4, 4, 4].into(),
            Arc::new(Int32Array::from_iter_values(0..10_000)),
            None,
        )?;
        let input: ArrayRef = Arc::new(ListArray::try_new(
            Arc::new(Field::new_list_field(views.data_type().clone(), true)),
            OffsetBuffer::from_lengths([views.len(), 0]),
            Arc::new(views.clone()),
            Some(NullBuffer::from(vec![true, false])),
        )?);
        let mut unordered =
            MapAggAccumulator::try_new(DataType::Utf8, input.data_type().clone())?;
        let mut ordered = ordered_accumulator(false)?;
        ordered.value_field =
            Arc::new(Field::new("value", input.data_type().clone(), true));
        let batch = [
            Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef,
            input,
            Arc::new(Int32Array::from(vec![2, 1])),
        ];
        unordered.update_batch(&batch[..2])?;
        ordered.update_batch(&batch)?;

        for (acc, row) in [
            (&mut unordered as &mut dyn Accumulator, 0),
            (&mut ordered, 1),
        ] {
            for output in [acc.evaluate()?, acc.state()?.remove(0)] {
                let ScalarValue::Map(map) = output else {
                    panic!("expected map scalar");
                };
                let lists = map.values().as_list::<i32>();
                assert_eq!(lists.len(), 2);
                assert!(lists.is_null(1 - row));
                assert!(lists.get_buffer_memory_size() < 4_000);
                let inner = lists.value(row);
                let inner = inner.as_list_view::<i32>();
                assert_eq!(inner, &views);
                assert_eq!(inner.values().len(), 6);
            }
        }
        Ok(())
    }

    #[test]
    fn map_agg_compacts_dictionaries_in_struct_keys() -> Result<()> {
        use arrow::array::DictionaryArray;
        use arrow::datatypes::Int32Type;

        let n = 100_000;
        let distinct = 100;
        let keys = StructArray::try_from(vec![(
            "dict",
            Arc::new(DictionaryArray::<Int32Type>::try_new(
                Int32Array::from_iter_values(n - distinct..n),
                Arc::new(Int32Array::from_iter_values(0..n)),
            )?) as ArrayRef,
        )])?;
        let mut acc =
            MapAggAccumulator::try_new(keys.data_type().clone(), DataType::Int32)?;
        let values = Arc::new(Int32Array::from_iter_values(0..distinct)) as ArrayRef;
        acc.update_batch(&[Arc::new(keys.clone()), Arc::clone(&values)])?;

        let size = acc.size();
        assert!(size < 2 * 1024 * 1024, "accumulator reports {size} bytes");

        // The same logical key with a different dictionary code is still a duplicate.
        let duplicate = StructArray::try_from(vec![(
            "dict",
            Arc::new(DictionaryArray::<Int32Type>::try_new(
                Int32Array::from(vec![0]),
                Arc::new(Int32Array::from(vec![n - 1])),
            )?) as ArrayRef,
        )])?;
        acc.update_batch(&[Arc::new(duplicate), Arc::new(Int32Array::from(vec![-1]))])?;

        let ScalarValue::Map(map) = acc.evaluate()? else {
            panic!("expected map scalar");
        };
        assert_eq!(map.keys().as_struct(), &keys);
        assert_eq!(map.values(), &values);
        Ok(())
    }

    #[test]
    fn map_agg_compacts_dictionary_payloads() -> Result<()> {
        use arrow::array::{DictionaryArray, StringArray};
        use arrow::datatypes::Int32Type;

        for n in [10, 10_000] {
            let values = StringArray::from_iter_values(
                (0..n).map(|i| format!("unused_value_{i:05}")),
            );
            let dictionary: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
                Int32Array::from_iter_values(0..n as i32),
                Arc::new(values),
            )?);
            // Retain only the last row so compaction must remap its key and
            // drop the rest of the dictionary.
            let value = dictionary.slice(n - 1, 1);
            let keys = Arc::new(Int32Array::from(vec![42])) as ArrayRef;

            let mut accumulator = MapAggAccumulator::try_new(
                DataType::Int32,
                dictionary.data_type().clone(),
            )?;
            accumulator.update_batch(&[keys, Arc::clone(&value)])?;

            let size = accumulator.size();
            assert!(
                size < 2_000,
                "dictionary compaction retained unused values: \
                 {size} bytes for {n} entries"
            );

            let ScalarValue::Map(map) = accumulator.evaluate()? else {
                panic!("expected map scalar");
            };
            assert_eq!(
                ScalarValue::try_from_array(map.values(), 0)?,
                ScalarValue::try_from_array(&value, 0)?
            );
        }

        Ok(())
    }

    fn assert_map_eq(
        result: ScalarValue,
        expected_keys: ArrayRef,
        expected_values: ArrayRef,
    ) {
        let ScalarValue::Map(map) = result else {
            panic!("expected map scalar");
        };
        assert_eq!(map.len(), 1);
        assert!(map.is_valid(0));
        let entries = map.value(0);
        assert_eq!(entries.column(0).as_ref(), expected_keys.as_ref());
        assert_eq!(entries.column(1).as_ref(), expected_values.as_ref());
    }

    fn metadata_field(name: &str, data_type: DataType, metadata: &str) -> FieldRef {
        Field::new(name, data_type, true)
            .with_metadata(std::collections::HashMap::from([(
                "ARROW:extension:name".to_string(),
                metadata.to_string(),
            )]))
            .into()
    }

    #[test]
    fn map_agg_preserves_key_and_value_field_metadata() -> Result<()> {
        use arrow::array::FixedSizeBinaryArray;

        let key_field = metadata_field("k", DataType::FixedSizeBinary(16), "arrow.uuid");
        let value_field = metadata_field("v", DataType::Utf8, "arrow.json");
        let agg = MapAgg::default();

        let return_field =
            agg.return_field(&[Arc::clone(&key_field), Arc::clone(&value_field)])?;
        let DataType::Map(entries_field, _) = return_field.data_type() else {
            panic!("expected Map return type");
        };
        let DataType::Struct(fields) = entries_field.data_type() else {
            panic!("expected entries struct");
        };
        assert_eq!(fields[0].metadata(), key_field.metadata());
        assert_eq!(fields[1].metadata(), value_field.metadata());
        assert!(!fields[0].is_nullable());
        assert!(fields[1].is_nullable());

        let return_field_ref =
            Arc::new(Field::new("m", return_field.data_type().clone(), true));
        let state_fields = agg.state_fields(StateFieldsArgs {
            name: agg.name(),
            input_fields: &[Arc::clone(&key_field), Arc::clone(&value_field)],
            return_field: Arc::clone(&return_field_ref),
            ordering_fields: &[],
            is_distinct: false,
        })?;
        let DataType::Map(state_entries, _) = state_fields[0].data_type() else {
            panic!("expected Map state type");
        };
        let DataType::Struct(state_entry_fields) = state_entries.data_type() else {
            panic!("expected entries struct");
        };
        assert_eq!(state_entry_fields[0].metadata(), key_field.metadata());
        assert_eq!(state_entry_fields[1].metadata(), value_field.metadata());

        let keys: ArrayRef = Arc::new(FixedSizeBinaryArray::try_from_iter(
            [b"00010203040506070809000102030506".as_slice()].into_iter(),
        )?);
        let vals: ArrayRef = Arc::new(StringArray::from(vec!["1"]));

        for ordered in [false, true] {
            let mut acc = if ordered {
                let mut acc = ordered_accumulator(false)?;
                acc.key_field = Arc::new(
                    Field::new("key", keys.data_type().clone(), false)
                        .with_metadata(key_field.metadata().clone()),
                );
                acc.value_field = Arc::new(
                    Field::new("value", vals.data_type().clone(), true)
                        .with_metadata(value_field.metadata().clone()),
                );
                Box::new(acc) as Box<dyn Accumulator>
            } else {
                Box::new(MapAggAccumulator::try_new_with_fields(
                    Arc::new(
                        Field::new("key", keys.data_type().clone(), false)
                            .with_metadata(key_field.metadata().clone()),
                    ),
                    Arc::new(
                        Field::new("value", vals.data_type().clone(), true)
                            .with_metadata(value_field.metadata().clone()),
                    ),
                )?)
            };
            if ordered {
                acc.update_batch(&[
                    Arc::clone(&keys),
                    Arc::clone(&vals),
                    Arc::new(Int32Array::from(vec![1])),
                ])?;
            } else {
                acc.update_batch(&[Arc::clone(&keys), Arc::clone(&vals)])?;
            }

            let mut state = acc.state()?;
            for value in std::iter::once(acc.evaluate()?).chain(state.drain(..1)) {
                let ScalarValue::Map(map) = value else {
                    panic!("expected map scalar");
                };
                let DataType::Map(entries, _) = map.data_type() else {
                    panic!("expected Map type");
                };
                let DataType::Struct(entry_fields) = entries.data_type() else {
                    panic!("expected entries struct");
                };
                assert_eq!(entry_fields[0].metadata(), key_field.metadata());
                assert_eq!(entry_fields[1].metadata(), value_field.metadata());
            }
        }
        Ok(())
    }

    #[test]
    fn map_agg_preserves_field_metadata_through_merge() -> Result<()> {
        use arrow::array::FixedSizeBinaryArray;

        let key_field = metadata_field("k", DataType::FixedSizeBinary(16), "arrow.uuid");
        let value_field = metadata_field("v", DataType::Utf8, "arrow.json");
        let keys: ArrayRef = Arc::new(FixedSizeBinaryArray::try_from_iter(
            [b"00010203040506070809000102030506".as_slice()].into_iter(),
        )?);
        let vals: ArrayRef = Arc::new(StringArray::from(vec!["1"]));

        let mut partial = MapAggAccumulator::try_new_with_fields(
            Arc::new(
                Field::new("key", keys.data_type().clone(), false)
                    .with_metadata(key_field.metadata().clone()),
            ),
            Arc::new(
                Field::new("value", vals.data_type().clone(), true)
                    .with_metadata(value_field.metadata().clone()),
            ),
        )?;
        partial.update_batch(&[Arc::clone(&keys), Arc::clone(&vals)])?;

        let state = partial
            .state()?
            .iter()
            .map(ScalarValue::to_array)
            .collect::<Result<Vec<_>>>()?;
        let mut final_acc = MapAggAccumulator::try_new_with_fields(
            Arc::new(
                Field::new("key", keys.data_type().clone(), false)
                    .with_metadata(key_field.metadata().clone()),
            ),
            Arc::new(
                Field::new("value", vals.data_type().clone(), true)
                    .with_metadata(value_field.metadata().clone()),
            ),
        )?;
        final_acc.merge_batch(&state)?;

        let ScalarValue::Map(map) = final_acc.evaluate()? else {
            panic!("expected map scalar");
        };
        let DataType::Map(entries, _) = map.data_type() else {
            panic!("expected Map type");
        };
        let DataType::Struct(entry_fields) = entries.data_type() else {
            panic!("expected entries struct");
        };
        assert_eq!(entry_fields[0].metadata(), key_field.metadata());
        assert_eq!(entry_fields[1].metadata(), value_field.metadata());
        Ok(())
    }

    #[test]
    fn map_agg_compacts_sliced_list_of_dictionary() -> Result<()> {
        use arrow::array::{DictionaryArray, Int64Array};
        use arrow::datatypes::Int32Type;

        let n = 10_000i64;
        let dict: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from_iter_values(0..n as i32),
            Arc::new(Int64Array::from_iter_values(0..n)),
        )?);
        let field = Arc::new(Field::new("item", dict.data_type().clone(), true));
        let offsets = OffsetBuffer::from_lengths(std::iter::repeat_n(1usize, n as usize));
        let list: ArrayRef = Arc::new(ListArray::try_new(
            Arc::clone(&field),
            offsets,
            Arc::clone(&dict),
            None,
        )?);
        let sliced = list.slice((n as usize) - 2, 2);

        let mut acc =
            MapAggAccumulator::try_new(DataType::Int32, sliced.data_type().clone())?;
        acc.update_batch(&[Arc::new(Int32Array::from(vec![1, 2])), Arc::clone(&sliced)])?;

        let expected_keys = Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef;
        let expected_values = sliced;
        let result = acc.evaluate()?;
        assert_map_eq(result, expected_keys, expected_values);

        assert!(
            acc.size() < 20_000,
            "accumulator retained sliced-off child: {}",
            acc.size()
        );
        Ok(())
    }

    #[test]
    fn map_agg_compacts_sliced_list_of_dictionary_with_nonzero_offsets() -> Result<()> {
        use arrow::array::{DictionaryArray, Int64Array};
        use arrow::datatypes::Int32Type;

        let n = 8_000i64;
        let dict: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from_iter_values(0..n as i32),
            Arc::new(Int64Array::from_iter_values(0..n)),
        )?);
        let field = Arc::new(Field::new("item", dict.data_type().clone(), true));
        let offsets =
            OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 2, 4, 6, 8, 10, 12]));
        let list: ArrayRef =
            Arc::new(ListArray::try_new(field, offsets, Arc::clone(&dict), None)?);
        // slice starting at index 2, len 2 => covers child offsets [4..8)
        let sliced = list.slice(2, 2);

        let mut acc =
            MapAggAccumulator::try_new(DataType::Int32, sliced.data_type().clone())?;
        acc.update_batch(&[
            Arc::new(Int32Array::from(vec![10, 11])),
            Arc::clone(&sliced),
        ])?;

        let ScalarValue::Map(map) = acc.evaluate()? else {
            panic!("expected map");
        };
        let values = map.values().as_list::<i32>();
        assert_eq!(values.len(), 2);
        assert_eq!(values.value(0).as_ref(), dict.slice(4, 2).as_ref());
        assert_eq!(values.value(1).as_ref(), dict.slice(6, 2).as_ref());
        assert!(
            acc.size() < 20_000,
            "accumulator retained sliced-off child: {}",
            acc.size()
        );
        Ok(())
    }

    #[test]
    fn map_agg_compacts_nested_list_of_dictionary() -> Result<()> {
        use arrow::array::{DictionaryArray, Int64Array};
        use arrow::datatypes::Int32Type;

        let n = 6_000i64;
        let dict: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from_iter_values(0..n as i32),
            Arc::new(Int64Array::from_iter_values(0..n)),
        )?);
        let inner_field = Arc::new(Field::new("item", dict.data_type().clone(), true));
        let inner_offsets =
            OffsetBuffer::from_lengths(std::iter::repeat_n(1usize, n as usize));
        let inner: ArrayRef = Arc::new(ListArray::try_new(
            Arc::clone(&inner_field),
            inner_offsets,
            dict,
            None,
        )?);
        let outer_field = Arc::new(Field::new("item", inner.data_type().clone(), true));
        let outer_offsets =
            OffsetBuffer::from_lengths(std::iter::repeat_n(1usize, n as usize));
        let outer: ArrayRef =
            Arc::new(ListArray::try_new(outer_field, outer_offsets, inner, None)?);
        let sliced = outer.slice((n as usize) - 1, 1);

        let mut acc =
            MapAggAccumulator::try_new(DataType::Int32, sliced.data_type().clone())?;
        acc.update_batch(&[Arc::new(Int32Array::from(vec![7])), Arc::clone(&sliced)])?;

        let ScalarValue::Map(map) = acc.evaluate()? else {
            panic!("expected map")
        };
        let outer_vals = map.values().as_list::<i32>();
        let inner_vals = outer_vals.value(0);
        let inner_vals = inner_vals.as_list::<i32>();
        let leaf = inner_vals.value(0);
        let leaf = leaf.as_dictionary::<Int32Type>();
        assert_eq!(leaf.keys().values(), &[0]);
        assert_eq!(
            leaf.values()
                .as_primitive::<arrow::datatypes::Int64Type>()
                .value(0),
            n - 1
        );
        assert!(
            acc.size() < 20_000,
            "accumulator retained sliced-off child: {}",
            acc.size()
        );
        Ok(())
    }

    #[test]
    fn map_agg_compacts_sliced_list_of_dictionary_with_nulls_and_empty() -> Result<()> {
        use arrow::array::{DictionaryArray, Int64Array};
        use arrow::datatypes::Int32Type;

        let dict: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![Some(0), None, Some(1), Some(2)]),
            Arc::new(Int64Array::from(vec![10, 20, 30])),
        )?);
        // lists: [10], null, [], [20,30]
        let field = Arc::new(Field::new("item", dict.data_type().clone(), true));
        let offsets = OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 1, 2, 2, 4]));
        let nulls = NullBuffer::from(vec![true, false, true, true]);
        let list: ArrayRef =
            Arc::new(ListArray::try_new(field, offsets, dict, Some(nulls))?);
        let sliced = list.slice(1, 3); // null, [], [20,30]

        let mut acc =
            MapAggAccumulator::try_new(DataType::Int32, sliced.data_type().clone())?;
        acc.update_batch(&[
            Arc::new(Int32Array::from(vec![1, 2, 3])),
            Arc::clone(&sliced),
        ])?;

        let ScalarValue::Map(map) = acc.evaluate()? else {
            panic!("expected map")
        };
        let values = map.values().as_list::<i32>();
        assert!(values.is_null(0));
        assert_eq!(values.value(1).len(), 0);
        let third = values.value(2);
        let third = third.as_dictionary::<Int32Type>();
        assert_eq!(third.len(), 2);
        assert_eq!(
            third
                .values()
                .as_primitive::<arrow::datatypes::Int64Type>()
                .value(0),
            20
        );
        assert_eq!(
            third
                .values()
                .as_primitive::<arrow::datatypes::Int64Type>()
                .value(1),
            30
        );
        Ok(())
    }
}
