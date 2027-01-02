// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::fmt::Debug;
use std::mem::size_of_val;
use std::sync::Arc;

use arrow::array::{Array, BooleanArray, Float16Array, ListArray, UInt64Array};
use arrow::buffer::OffsetBuffer;
use arrow::compute::{cast, filter, is_not_null};
use arrow::datatypes::FieldRef;
use arrow::{
    array::{ArrayRef, Float32Array, Float64Array, Float64Builder},
    datatypes::{DataType, Field},
};
use datafusion_common::cast::{as_float64_array, as_list_array};
use datafusion_common::types::{NativeType, logical_float64};
use datafusion_common::utils::get_row_at_idx;
use datafusion_common::{
    Result, ScalarValue, downcast_value, exec_datafusion_err, internal_err, not_impl_err,
    plan_datafusion_err, plan_err,
};
use datafusion_expr::expr::{AggregateFunction, Sort};
use datafusion_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion_expr::utils::format_state_name;
use datafusion_expr::{
    Accumulator, AggregateUDFImpl, Coercion, Documentation, Expr, Signature,
    TypeSignature, TypeSignatureClass, Volatility,
};
use datafusion_expr::{DistinctHandling, EmitTo, GroupsAccumulator};
use datafusion_functions_aggregate_common::aggregate::groups_accumulator::{
    VecAllocExt, accumulate::accumulate, nulls::filtered_null_mask,
};
use datafusion_functions_aggregate_common::tdigest::{
    Centroid, DEFAULT_MAX_SIZE, TDigest,
};
use datafusion_macros::user_doc;
use datafusion_physical_expr_common::physical_expr::PhysicalExpr;

use crate::utils::{PercentileParam, get_scalar_value};

create_func!(ApproxPercentileCont, approx_percentile_cont_udaf);

// state field index for the percentile argument
pub const STATE_PERCENTILE_IDX: usize = 6;

/// Values to buffer before merging them into the digest. Kept small because
/// every group can hold a buffer.
const BUFFER_SIZE: usize = 16;

/// Computes the approximate percentile continuous of a set of numbers
pub fn approx_percentile_cont(
    order_by: Sort,
    percentile: Expr,
    centroids: Option<Expr>,
) -> Expr {
    let expr = order_by.expr.clone();

    let args = if let Some(centroids) = centroids {
        vec![expr, percentile, centroids]
    } else {
        vec![expr, percentile]
    };

    Expr::AggregateFunction(AggregateFunction::new_udf(
        approx_percentile_cont_udaf(),
        args,
        false,
        None,
        vec![order_by],
        None,
    ))
}

#[user_doc(
    doc_section(label = "Approximate Functions"),
    description = "Returns the approximate percentile of input values using the t-digest algorithm.",
    syntax_example = "approx_percentile_cont(percentile [, centroids]) WITHIN GROUP (ORDER BY expression)",
    sql_example = r#"```sql
> SELECT approx_percentile_cont(0.75) WITHIN GROUP (ORDER BY column_name) FROM table_name;
+------------------------------------------------------------------+
| approx_percentile_cont(0.75) WITHIN GROUP (ORDER BY column_name) |
+------------------------------------------------------------------+
| 65.0                                                             |
+------------------------------------------------------------------+
> SELECT approx_percentile_cont(0.75, 100) WITHIN GROUP (ORDER BY column_name) FROM table_name;
+-----------------------------------------------------------------------+
| approx_percentile_cont(0.75, 100) WITHIN GROUP (ORDER BY column_name) |
+-----------------------------------------------------------------------+
| 65.0                                                                  |
+-----------------------------------------------------------------------+
```
An alternate syntax is also supported:
```sql
> SELECT approx_percentile_cont(column_name, 0.75) FROM table_name;
+-----------------------------------------------+
| approx_percentile_cont(column_name, 0.75)     |
+-----------------------------------------------+
| 65.0                                          |
+-----------------------------------------------+

> SELECT approx_percentile_cont(column_name, 0.75, 100) FROM table_name;
+----------------------------------------------------------+
| approx_percentile_cont(column_name, 0.75, 100)           |
+----------------------------------------------------------+
| 65.0                                                     |
+----------------------------------------------------------+
```
"#,
    standard_argument(name = "expression",),
    argument(
        name = "percentile",
        description = "Percentile to compute. Must be a float value between 0 and 1 (inclusive)."
    ),
    argument(
        name = "centroids",
        description = "Number of centroids to use in the t-digest algorithm. _Default is 100_. A higher number results in more accurate approximation but requires more memory."
    )
)]
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ApproxPercentileCont {
    signature: Signature,
}

impl Default for ApproxPercentileCont {
    fn default() -> Self {
        Self::new()
    }
}

impl ApproxPercentileCont {
    /// Create a new [`ApproxPercentileCont`] aggregate function.
    pub fn new() -> Self {
        // Accept any numeric value paired with a float64 percentile
        let signature = Signature::one_of(
            vec![
                // 2 args - numeric, percentile (float)
                TypeSignature::Coercible(vec![
                    Coercion::new_implicit(
                        TypeSignatureClass::Float,
                        vec![TypeSignatureClass::Numeric],
                        NativeType::Float64,
                    ),
                    Coercion::new_implicit_native(
                        logical_float64(),
                        vec![TypeSignatureClass::Numeric],
                    ),
                ]),
                // 3 args - numeric, percentile (float), number of centroid for T-Digest (integer)
                TypeSignature::Coercible(vec![
                    Coercion::new_implicit(
                        TypeSignatureClass::Float,
                        vec![TypeSignatureClass::Numeric],
                        NativeType::Float64,
                    ),
                    Coercion::new_implicit_native(
                        logical_float64(),
                        vec![TypeSignatureClass::Numeric],
                    ),
                    Coercion::new_implicit(
                        TypeSignatureClass::Integer,
                        vec![TypeSignatureClass::Numeric],
                        NativeType::Int64,
                    ),
                ]),
            ],
            Volatility::Immutable,
        );
        Self { signature }
    }

    pub(crate) fn create_accumulator(
        &self,
        args: &AccumulatorArgs,
    ) -> Result<ApproxPercentileAccumulator> {
        let is_descending = args
            .order_bys
            .first()
            .map(|sort_expr| sort_expr.options.descending)
            .unwrap_or(false);

        let percentile = PercentileParam::try_new(
            &args.exprs[1],
            "APPROX_PERCENTILE_CONT",
            is_descending,
        )?;

        let tdigest_max_size = if args.exprs.len() == 3 {
            Some(validate_input_max_size_expr(&args.exprs[2])?)
        } else {
            None
        };

        let data_type = args.expr_fields[0].data_type();
        let accumulator: ApproxPercentileAccumulator = match data_type {
            DataType::Float16 | DataType::Float32 | DataType::Float64 => {
                if let Some(max_size) = tdigest_max_size {
                    ApproxPercentileAccumulator::new_with_max_size(
                        percentile,
                        data_type.clone(),
                        max_size,
                    )
                } else {
                    ApproxPercentileAccumulator::new(percentile, data_type.clone())
                }
            }
            other => {
                return not_impl_err!(
                    "Support for 'APPROX_PERCENTILE_CONT' for data type {other} is not implemented"
                );
            }
        };

        Ok(accumulator)
    }
}

fn validate_input_max_size_expr(expr: &Arc<dyn PhysicalExpr>) -> Result<usize> {
    let scalar_value = get_scalar_value(expr).map_err(|_e| {
        plan_datafusion_err!(
            "Tdigest max_size value for 'APPROX_PERCENTILE_CONT' must be a literal"
        )
    })?;

    let max_size = match scalar_value {
        ScalarValue::UInt8(Some(q)) => q as usize,
        ScalarValue::UInt16(Some(q)) => q as usize,
        ScalarValue::UInt32(Some(q)) => q as usize,
        ScalarValue::UInt64(Some(q)) => q as usize,
        ScalarValue::Int32(Some(q)) if q > 0 => q as usize,
        ScalarValue::Int64(Some(q)) if q > 0 => q as usize,
        ScalarValue::Int16(Some(q)) if q > 0 => q as usize,
        ScalarValue::Int8(Some(q)) if q > 0 => q as usize,
        sv => {
            return plan_err!(
                "Tdigest max_size value for 'APPROX_PERCENTILE_CONT' must be UInt > 0 literal (got data type {}).",
                sv.data_type()
            );
        }
    };

    Ok(max_size)
}

impl AggregateUDFImpl for ApproxPercentileCont {
    /// See [`TDigest::to_scalar_state()`] for a description of the serialized
    /// state.
    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![
            Field::new(
                format_state_name(args.name, "max_size"),
                DataType::UInt64,
                false,
            ),
            Field::new(
                format_state_name(args.name, "sum"),
                DataType::Float64,
                false,
            ),
            Field::new(
                format_state_name(args.name, "count"),
                DataType::Float64,
                false,
            ),
            Field::new(
                format_state_name(args.name, "max"),
                DataType::Float64,
                false,
            ),
            Field::new(
                format_state_name(args.name, "min"),
                DataType::Float64,
                false,
            ),
            Field::new_list(
                format_state_name(args.name, "centroids"),
                Field::new_list_field(DataType::Float64, true),
                false,
            ),
            Field::new(
                format_state_name(args.name, "percentile"),
                DataType::Float64,
                true,
            ),
        ]
        .into_iter()
        .map(Arc::new)
        .collect())
    }

    fn name(&self) -> &str {
        "approx_percentile_cont"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    #[inline]
    fn accumulator(&self, acc_args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(self.create_accumulator(&acc_args)?))
    }

    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        // Column percentiles and invalid arguments stay on the adapter
        !args.is_distinct
            && self
                .create_accumulator(&args)
                .is_ok_and(|acc| !acc.percentile.is_col_ref())
    }

    fn create_groups_accumulator(
        &self,
        args: AccumulatorArgs,
    ) -> Result<Box<dyn GroupsAccumulator>> {
        let acc = self.create_accumulator(&args)?;
        Ok(Box::new(ApproxPercentileGroupsAccumulator::new(acc)))
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        // Defensive: the public signature already restricts callers to 2 or 3
        // arguments. This guards against aggregate planning accidentally
        // feeding state-field types (e.g. from `PartialReduce`) back into
        // `return_type`, which would otherwise silently choose the wrong type.
        if arg_types.len() > 3 {
            return plan_err!("approx_percentile_cont requires at most 3 arguments");
        }
        if !arg_types[0].is_numeric() {
            return plan_err!("approx_percentile_cont requires numeric input types");
        }
        if arg_types.len() == 3 && !arg_types[2].is_integer() {
            return plan_err!(
                "approx_percentile_cont requires integer centroids input types"
            );
        }
        Ok(arg_types[0].clone())
    }

    fn supports_within_group_clause(&self) -> bool {
        true
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.doc()
    }

    fn distinct_handling(&self) -> DistinctHandling {
        // Duplicate-sensitive, but the accumulator does not read
        // `is_distinct` and today silently returns the non-distinct answer.
        // The tag records the intent; enforcement is a follow-up change.
        DistinctHandling::Unsupported
    }
}

#[derive(Debug)]
pub struct ApproxPercentileAccumulator {
    digest: TDigest,
    buffer: Vec<f64>,
    percentile: PercentileParam,
    return_type: DataType,
}

impl ApproxPercentileAccumulator {
    pub fn new(percentile: PercentileParam, return_type: DataType) -> Self {
        Self {
            digest: TDigest::new(DEFAULT_MAX_SIZE),
            buffer: vec![],
            percentile,
            return_type,
        }
    }

    pub(crate) fn new_with_max_size(
        percentile: PercentileParam,
        return_type: DataType,
        max_size: usize,
    ) -> Self {
        Self {
            digest: TDigest::new(max_size),
            buffer: vec![],
            percentile,
            return_type,
        }
    }

    /// Callers must only invoke this when a percentile argument actually
    /// exists in the current batch.
    pub(crate) fn resolve_percentile(
        &mut self,
        percentile_array: &ArrayRef,
    ) -> Result<()> {
        self.percentile.resolve(percentile_array)
    }

    fn flush(&mut self) {
        flush_buffer(&mut self.digest, &mut self.buffer);
    }

    // pub(crate) for approx_percentile_cont_with_weight
    pub(crate) fn max_size(&self) -> usize {
        self.digest.max_size()
    }

    // pub(crate) for approx_percentile_cont_with_weight
    pub(crate) fn merge_digests(&mut self, digests: &[TDigest]) {
        let digests = digests.iter().chain(std::iter::once(&self.digest));
        self.digest = TDigest::merge_digests(digests)
    }

    // pub(crate) for approx_percentile_cont_with_weight
    pub(crate) fn convert_to_float(values: &ArrayRef) -> Result<Vec<f64>> {
        debug_assert!(
            values.null_count() == 0,
            "convert_to_float assumes nulls have already been filtered out"
        );
        match values.data_type() {
            DataType::Float64 => {
                let array = downcast_value!(values, Float64Array);
                Ok(array.values().iter().copied().collect::<Vec<_>>())
            }
            DataType::Float32 => {
                let array = downcast_value!(values, Float32Array);
                Ok(array.values().iter().map(|v| *v as f64).collect::<Vec<_>>())
            }
            DataType::Float16 => {
                let array = downcast_value!(values, Float16Array);
                Ok(array
                    .values()
                    .iter()
                    .map(|v| v.to_f64())
                    .collect::<Vec<_>>())
            }
            e => internal_err!(
                "APPROX_PERCENTILE_CONT is not expected to receive the type {e:?}"
            ),
        }
    }
}

impl Accumulator for ApproxPercentileAccumulator {
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        self.flush();
        let mut state: Vec<ScalarValue> =
            self.digest.to_scalar_state().into_iter().collect();
        state.push(ScalarValue::Float64(self.percentile.get().ok()));
        Ok(state)
    }

    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        if values.len() > 1 {
            self.resolve_percentile(&values[1])?;
        }

        // Remove any nulls before computing the percentile
        let mut values = Arc::clone(&values[0]);
        if values.null_count() > 0 {
            values = filter(&values, &is_not_null(&values)?)?;
        }
        self.buffer.extend(Self::convert_to_float(&values)?);
        if self.buffer.len() >= BUFFER_SIZE {
            self.flush();
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        self.flush();
        if self.digest.count() == 0.0 {
            return ScalarValue::try_from(self.return_type.clone());
        }
        let q = self
            .digest
            .estimate_quantile(self.percentile.effective_percentile()?);

        // These acceptable return types MUST match the validation in
        // ApproxPercentile::create_accumulator.
        Ok(match &self.return_type {
            DataType::Float16 => ScalarValue::Float16(Some(half::f16::from_f64(q))),
            DataType::Float32 => ScalarValue::Float32(Some(q as f32)),
            DataType::Float64 => ScalarValue::Float64(Some(q)),
            v => unreachable!("unexpected return type {}", v),
        })
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        if states.is_empty() {
            return Ok(());
        }

        if let Some(percentile_array) = states.get(STATE_PERCENTILE_IDX) {
            self.percentile.resolve(percentile_array)?;
        }

        let tdigest_states = &states[..STATE_PERCENTILE_IDX];
        let states = (0..tdigest_states[0].len())
            .map(|index| {
                tdigest_states
                    .iter()
                    .map(|array| ScalarValue::try_from_array(array, index))
                    .collect::<Result<Vec<_>>>()
                    .map(|state| TDigest::from_scalar_state(&state))
            })
            .collect::<Result<Vec<_>>>()?;

        self.flush();
        self.merge_digests(&states);

        Ok(())
    }

    fn size(&self) -> usize {
        size_of_val(self) + self.digest.size() - size_of_val(&self.digest)
            + self.buffer.capacity() * size_of::<f64>()
            + self.return_type.size()
            - size_of_val(&self.return_type)
    }
}

fn flush_buffer(digest: &mut TDigest, buffer: &mut Vec<f64>) {
    if !buffer.is_empty() {
        // Free the buffer so idle groups don't keep its capacity
        let mut values = std::mem::take(buffer);
        values.sort_unstable_by(f64::total_cmp);
        *digest = digest.merge_sorted_f64(&values);
    }
}

#[derive(Debug)]
struct GroupDigest {
    digest: TDigest,
    buffer: Vec<f64>,
}

impl GroupDigest {
    fn heap_size(&self) -> usize {
        self.digest.size() - size_of::<TDigest>() + self.buffer.allocated_size()
    }

    fn flush(&mut self) {
        flush_buffer(&mut self.digest, &mut self.buffer);
    }

    fn into_digest(mut self) -> TDigest {
        self.flush();
        self.digest
    }
}

#[derive(Debug)]
pub(crate) struct ApproxPercentileGroupsAccumulator {
    groups: Vec<GroupDigest>,
    heap_bytes: usize,
    percentile: PercentileParam,
    max_size: usize,
    return_type: DataType,
}

impl ApproxPercentileGroupsAccumulator {
    pub(crate) fn new(acc: ApproxPercentileAccumulator) -> Self {
        Self {
            groups: Vec::new(),
            heap_bytes: 0,
            max_size: acc.max_size(),
            percentile: acc.percentile,
            return_type: acc.return_type,
        }
    }

    fn ensure_groups(&mut self, total_num_groups: usize) {
        assert!(total_num_groups >= self.groups.len());
        self.groups.resize_with(total_num_groups, || GroupDigest {
            digest: TDigest::new(self.max_size),
            buffer: Vec::new(),
        });
    }

    /// Applies `f` to a group and tracks its heap size, so `size` stays O(1)
    fn update(&mut self, group_index: usize, f: impl FnOnce(&mut GroupDigest)) {
        let group = &mut self.groups[group_index];
        self.heap_bytes -= group.heap_size();
        f(group);
        self.heap_bytes += group.heap_size();
    }

    /// Called after a whole batch so that each group merges at most once
    fn flush_full(&mut self, group_indices: &[usize]) {
        for &i in group_indices {
            if self.groups[i].buffer.len() >= BUFFER_SIZE {
                self.update(i, GroupDigest::flush);
            }
        }
    }

    fn take_groups(&mut self, emit_to: EmitTo) -> Vec<GroupDigest> {
        let groups = emit_to.take_needed(&mut self.groups);
        self.heap_bytes -= groups.iter().map(GroupDigest::heap_size).sum::<usize>();
        groups
    }

    /// Same layout as [`TDigest::to_scalar_state`], without a `ScalarValue` per centroid
    fn build_state(&self, digests: &[TDigest]) -> Result<Vec<ArrayRef>> {
        let column = |f: fn(&TDigest) -> f64| -> ArrayRef {
            Arc::new(Float64Array::from_iter_values(digests.iter().map(f)))
        };
        let lengths = digests.iter().map(|d| 2 * d.centroids().len());
        let offsets = OffsetBuffer::<i32>::try_from_lengths(lengths)
            .map_err(|e| exec_datafusion_err!("TDigest state offsets: {e}"))?;
        let mut centroids = Vec::with_capacity(offsets.last() as usize);
        for c in digests.iter().flat_map(TDigest::centroids) {
            centroids.extend([c.mean(), c.weight()]);
        }
        let centroids = ListArray::new(
            Arc::new(Field::new_list_field(DataType::Float64, true)),
            offsets,
            Arc::new(Float64Array::from(centroids)),
            None,
        );
        Ok(vec![
            Arc::new(UInt64Array::from_iter_values(
                digests.iter().map(|d| d.max_size() as u64),
            )),
            column(TDigest::sum),
            column(TDigest::count),
            column(TDigest::max),
            column(TDigest::min),
            Arc::new(centroids),
            ScalarValue::Float64(Some(self.percentile.get()?))
                .to_array_of_size(digests.len())?,
        ])
    }
}

impl GroupsAccumulator for ApproxPercentileGroupsAccumulator {
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> Result<()> {
        self.ensure_groups(total_num_groups);
        let values = cast(&values[0], &DataType::Float64)?;
        accumulate(
            group_indices,
            as_float64_array(&values)?,
            opt_filter,
            |i, v| self.update(i, |group| group.buffer.push(v)),
        );
        self.flush_full(group_indices);
        Ok(())
    }

    fn merge_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        total_num_groups: usize,
    ) -> Result<()> {
        self.ensure_groups(total_num_groups);
        let lists = as_list_array(&values[STATE_PERCENTILE_IDX - 1])?;
        let centroids = as_float64_array(lists.values())?.values();
        let offsets = lists.value_offsets();
        let mut rows = Vec::new();
        for (row, &i) in group_indices.iter().enumerate() {
            // `convert_to_state` emits at most one value per row
            match &centroids[offsets[row] as usize..offsets[row + 1] as usize] {
                // Merging only empty digests would reset `max_size`
                [] => {}
                &[v, 1.0] => self.update(i, |group| group.buffer.push(v)),
                _ => rows.push(row),
            }
        }

        // Merging a group's digests one by one loses accuracy
        rows.sort_by_key(|&row| group_indices[row]);
        for rows in rows.chunk_by(|&a, &b| group_indices[a] == group_indices[b]) {
            let digests = rows
                .iter()
                .map(|&row| {
                    let state = get_row_at_idx(&values[..STATE_PERCENTILE_IDX], row)?;
                    Ok(TDigest::from_scalar_state(&state))
                })
                .collect::<Result<Vec<_>>>()?;
            self.update(group_indices[rows[0]], |group| {
                group.flush();
                group.digest =
                    TDigest::merge_digests(digests.iter().chain([&group.digest]));
            });
        }
        self.flush_full(group_indices);
        Ok(())
    }

    fn evaluate(&mut self, emit_to: EmitTo) -> Result<ArrayRef> {
        let percentile = self.percentile.effective_percentile()?;
        let groups = self.take_groups(emit_to);
        // Collecting from `into_iter` would reuse the larger `groups` allocation
        let mut values = Float64Builder::with_capacity(groups.len());
        for d in groups.into_iter().map(GroupDigest::into_digest) {
            values.append_option(
                (d.count() > 0.0).then(|| d.estimate_quantile(percentile)),
            );
        }
        Ok(cast(&values.finish(), &self.return_type)?)
    }

    fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        let groups = self.take_groups(emit_to).into_iter();
        let digests: Vec<_> = groups.map(GroupDigest::into_digest).collect();
        self.build_state(&digests)
    }

    fn convert_to_state(
        &self,
        values: &[ArrayRef],
        opt_filter: Option<&BooleanArray>,
    ) -> Result<Vec<ArrayRef>> {
        let values = cast(&values[0], &DataType::Float64)?;
        let values = as_float64_array(&values)?;
        let nulls = filtered_null_mask(opt_filter, values);
        let digests: Vec<_> = Float64Array::new(values.values().clone(), nulls)
            .iter()
            .map(|v| match v {
                Some(v) => {
                    TDigest::new_with_centroid(self.max_size, Centroid::new(v, 1.0))
                }
                None => TDigest::new(self.max_size),
            })
            .collect();
        self.build_state(&digests)
    }

    fn size(&self) -> usize {
        self.groups.allocated_size() + self.heap_bytes
    }
}

#[cfg(test)]
mod tests {
    use std::ops::RangeInclusive;
    use std::sync::Arc;

    use arrow::array::{ArrayRef, BooleanArray, Float64Array};
    use arrow::compute::concat;
    use arrow::datatypes::DataType;

    use datafusion_common::{Result, ScalarValue};
    use datafusion_expr::{Accumulator, EmitTo, GroupsAccumulator};
    use datafusion_functions_aggregate_common::aggregate::groups_accumulator::GroupsAccumulatorAdapter;
    use datafusion_functions_aggregate_common::tdigest::TDigest;

    use super::ApproxPercentileGroupsAccumulator;
    use crate::approx_percentile_cont::{ApproxPercentileAccumulator, BUFFER_SIZE};
    use crate::utils::{PercentileParam, PercentileParamState};

    fn make_accumulator(max_size: usize) -> ApproxPercentileAccumulator {
        ApproxPercentileAccumulator::new_with_max_size(
            PercentileParam {
                aggregate_fn_name: "APPROX_PERCENTILE_CONT".to_string(),
                state: PercentileParamState::Resolved(0.5),
                is_desc: false,
            },
            DataType::Float64,
            max_size,
        )
    }

    #[test]
    fn test_combine_approx_percentile_accumulator() {
        let mut digests: Vec<TDigest> = Vec::new();

        // one TDigest with 50_000 values from 1 to 1_000
        for _ in 1..=50 {
            let t = TDigest::new(100);
            let values: Vec<_> = (1..=1_000).map(f64::from).collect();
            let t = t.merge_unsorted_f64(values);
            digests.push(t)
        }

        let t1 = TDigest::merge_digests(&digests);
        let t2 = TDigest::merge_digests(&digests);

        let mut accumulator = make_accumulator(100);

        accumulator.merge_digests(&[t1]);
        assert_eq!(accumulator.digest.count(), 50_000.0);
        accumulator.merge_digests(&[t2]);
        assert_eq!(accumulator.digest.count(), 100_000.0);
    }

    fn update_one_by_one(
        acc: &mut ApproxPercentileAccumulator,
        values: RangeInclusive<usize>,
    ) -> Result<()> {
        for v in values.rev() {
            let batch = Float64Array::from(vec![Some(v as f64), None]);
            acc.update_batch(&[Arc::new(batch)])?;
        }
        Ok(())
    }

    fn assert_median(acc: &mut ApproxPercentileAccumulator, count: usize) -> Result<()> {
        let expected = (count + 1) as f64 / 2.0;
        // Twice, because `evaluate` changes the state
        for _ in 0..2 {
            let ScalarValue::Float64(Some(median)) = acc.evaluate()? else {
                panic!("expected a Float64 median");
            };
            assert!((median - expected).abs() <= 0.05 * expected, "{median}");
            assert_eq!(acc.digest.count(), count as f64);
            assert_eq!(acc.buffer.capacity(), 0);
        }
        Ok(())
    }

    #[test]
    fn test_flush_buffered_values() -> Result<()> {
        let n = BUFFER_SIZE;
        let mut acc = make_accumulator(100);
        update_one_by_one(&mut acc, 1..=n - 1)?;
        assert_eq!(acc.digest.count(), 0.0);
        assert!(acc.size() >= acc.digest.size() + (n - 1) * size_of::<f64>());
        assert_median(&mut acc, n - 1)?;

        update_one_by_one(&mut acc, n..=2 * n - 1)?;
        assert_eq!(acc.digest.count(), (2 * n - 1) as f64);

        update_one_by_one(&mut acc, 2 * n..=2 * n + 9)?;
        acc.state()?;
        assert_eq!(acc.digest.count(), (2 * n + 9) as f64);
        assert_median(&mut acc, 2 * n + 9)
    }

    #[test]
    fn test_merge_batch_with_buffered_values() -> Result<()> {
        let mut acc = make_accumulator(1000);
        update_one_by_one(&mut acc, 1..=10)?;

        // An empty state must not reset `max_size`
        let mut other = make_accumulator(1000);
        for count in [10, 21] {
            let state = other.state()?;
            let state = state.iter().map(ScalarValue::to_array);
            acc.merge_batch(&state.collect::<Result<Vec<_>>>()?)?;
            assert_eq!(acc.max_size(), 1000);
            assert_median(&mut acc, count)?;
            update_one_by_one(&mut other, 11..=21)?;
        }
        Ok(())
    }

    #[test]
    fn test_groups_accumulator() -> Result<()> {
        let make = || make_accumulator(1000);
        let mut adapter = GroupsAccumulatorAdapter::new(move || Ok(Box::new(make())));
        let mut acc = ApproxPercentileGroupsAccumulator::new(make());
        let values: [ArrayRef; 1] = [Arc::new(Float64Array::from_iter(
            (0..100).map(|i| (i != 0).then_some(f64::from(i))),
        ))];
        let filter = BooleanArray::from_iter((0..100).map(|i| Some(i != 1)));
        let groups: Vec<usize> = (0..100).map(|i| i % 4).collect();

        let converted = acc.convert_to_state(&values, Some(&filter))?;
        assert_eq!(converted, adapter.convert_to_state(&values, Some(&filter))?);
        // Empty states must not reset `max_size`
        let empty: Vec<_> = converted.iter().map(|a| a.slice(0, 2)).collect();
        acc.merge_batch(&empty, &[0, 1], 2)?;
        assert_eq!(acc.groups[0].digest.max_size(), 1000);

        acc.update_batch(&values, &groups, Some(&filter), 4)?;
        adapter.update_batch(&values, &groups, Some(&filter), 4)?;
        let state = acc.state(EmitTo::All)?;
        assert_eq!(state, adapter.state(EmitTo::All)?);

        // Mix multi-value and single-value digests in one batch
        let mixed = (0..state.len())
            .map(|c| Ok(concat(&[state[c].as_ref(), converted[c].as_ref()])?))
            .collect::<Result<Vec<_>>>()?;
        let merged: Vec<usize> = (0..104).map(|i| i % 2).collect();
        acc.merge_batch(&mixed, &merged, 2)?;
        adapter.merge_batch(&mixed, &merged, 2)?;
        assert_eq!(acc.groups[0].digest.count(), 98.0);

        let expected = adapter.evaluate(EmitTo::All)?;
        assert_eq!(&acc.evaluate(EmitTo::First(1))?, &expected.slice(0, 1));
        assert_eq!(acc.heap_bytes, acc.groups[0].heap_size());
        assert_eq!(&acc.evaluate(EmitTo::All)?, &expected.slice(1, 1));
        assert_eq!(acc.size(), 0);
        Ok(())
    }
}
