// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Defines `Avg` & `Mean` aggregate & accumulators

use arrow::array::{
    Array, ArrayRef, ArrowNativeTypeOp, ArrowNumericType, ArrowPrimitiveType, AsArray,
    BooleanArray, PrimitiveArray, PrimitiveBuilder, UInt64Array,
};

use arrow::buffer::NullBuffer;
use arrow::compute::{DecimalCast, sum};
use arrow::datatypes::{
    ArrowNativeType, DECIMAL32_MAX_PRECISION, DECIMAL64_MAX_PRECISION,
    DECIMAL128_MAX_PRECISION, DECIMAL256_MAX_PRECISION, DECIMAL256_MAX_SCALE, DataType,
    Decimal32Type, Decimal64Type, Decimal128Type, Decimal256Type, DecimalType,
    DurationMicrosecondType, DurationMillisecondType, DurationNanosecondType,
    DurationSecondType, Field, FieldRef, Float64Type, TimeUnit, UInt64Type,
};
use datafusion_common::types::{NativeType, logical_float64};
use datafusion_common::{
    Result, ScalarValue, exec_datafusion_err, exec_err, internal_err, not_impl_err,
};
use datafusion_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion_expr::utils::{AggregateOrderSensitivity, format_state_name};
use datafusion_expr::{
    Accumulator, AggregateUDFImpl, Coercion, Documentation, EmitTo, Expr, GroupSelection,
    GroupsAccumulator, ReversedUDAF, Signature, TypeSignature, TypeSignatureClass,
    Volatility,
};
use datafusion_functions_aggregate_common::aggregate::avg_distinct::{
    DecimalDistinctAvgAccumulator, Float64DistinctAvgAccumulator,
};
use datafusion_functions_aggregate_common::aggregate::groups_accumulator::accumulate::NullState;
use datafusion_functions_aggregate_common::aggregate::groups_accumulator::nulls::{
    filtered_null_mask, set_nulls,
};
use datafusion_functions_aggregate_common::utils::DecimalAverager;
use datafusion_macros::user_doc;
use log::debug;
use std::fmt::Debug;
use std::marker::PhantomData;
use std::mem::{size_of, size_of_val};
use std::sync::Arc;

make_udaf_expr_and_func!(
    Avg,
    avg,
    expression,
    "Returns the avg of a group of values.",
    avg_udaf
);

pub fn avg_distinct(expr: Expr) -> Expr {
    Expr::AggregateFunction(datafusion_expr::expr::AggregateFunction::new_udf(
        avg_udaf(),
        vec![expr],
        true,
        None,
        vec![],
        None,
    ))
}

#[user_doc(
    doc_section(label = "General Functions"),
    description = "Returns the average of numeric values in the specified column.",
    syntax_example = "avg(expression)",
    sql_example = r#"```sql
> SELECT avg(column_name) FROM table_name;
+---------------------------+
| avg(column_name)          |
+---------------------------+
| 42.75                     |
+---------------------------+
```"#,
    standard_argument(name = "expression",)
)]
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Avg {
    signature: Signature,
    aliases: Vec<String>,
}

impl Avg {
    pub fn new() -> Self {
        Self {
            // Supported types smallint, int, bigint, real, double precision, decimal, or interval
            // Refer to https://www.postgresql.org/docs/8.2/functions-aggregate.html doc
            signature: Signature::one_of(
                vec![
                    TypeSignature::Coercible(vec![Coercion::new_exact(
                        TypeSignatureClass::Decimal,
                    )]),
                    TypeSignature::Coercible(vec![Coercion::new_exact(
                        TypeSignatureClass::Duration,
                    )]),
                    TypeSignature::Coercible(vec![Coercion::new_implicit(
                        TypeSignatureClass::Native(logical_float64()),
                        vec![TypeSignatureClass::Integer, TypeSignatureClass::Float],
                        NativeType::Float64,
                    )]),
                ],
                Volatility::Immutable,
            ),
            aliases: vec![String::from("mean")],
        }
    }
}

impl Default for Avg {
    fn default() -> Self {
        Self::new()
    }
}

/// Digits reserved above the input precision for `avg`'s intermediate sum: 4 for
/// the scale-up [`DecimalAverager`] applies before dividing (`Avg::return_type`
/// adds 4 to the scale), 9 for the row count.
///
/// The 9 is a row budget. A sum of `n` rows of `Decimal(p, _)` is bounded by
/// `n * 10^p`, so a sum type with `p + 4 + 9` digits holds `10^9` rows. The sum
/// wraps on overflow, like the `sum` aggregate; the budget is what puts that out
/// of reach. `Decimal256` input near max precision is the exception: no wider
/// type exists, so its sum keeps only whatever headroom `Decimal256(76, _)` has
/// left, as before this budget was introduced.
const AVG_SUM_HEADROOM_DIGITS: u8 = 13;

/// The narrowest type that can accumulate `avg`'s sum over `data_type`.
///
/// Decimals widen to the narrowest decimal with [`AVG_SUM_HEADROOM_DIGITS`]
/// digits of headroom. `Duration` accumulates in `Decimal128(38, 0)`: it stores
/// `i64` ticks and has no wider native type, and 38 digits hold ~10^19 values
/// of `i64::MAX` magnitude. `Decimal256(76, 0)` would only add the unreachable
/// window between `10^38` and `i128::MAX`, at double the state width. Other
/// types accumulate as themselves.
fn avg_sum_data_type(data_type: &DataType) -> DataType {
    let (precision, scale, input_max_precision) = match data_type {
        DataType::Duration(_) => {
            return DataType::Decimal128(DECIMAL128_MAX_PRECISION, 0);
        }
        DataType::Decimal32(precision, scale) => {
            (*precision, *scale, DECIMAL32_MAX_PRECISION)
        }
        DataType::Decimal64(precision, scale) => {
            (*precision, *scale, DECIMAL64_MAX_PRECISION)
        }
        DataType::Decimal128(precision, scale) => {
            (*precision, *scale, DECIMAL128_MAX_PRECISION)
        }
        DataType::Decimal256(precision, scale) => {
            (*precision, *scale, DECIMAL256_MAX_PRECISION)
        }
        data_type => return data_type.clone(),
    };

    let required = precision
        .saturating_add(AVG_SUM_HEADROOM_DIGITS)
        .max(input_max_precision);

    // `required` always exceeds `DECIMAL32_MAX_PRECISION`, so a `Decimal32` sum is
    // never wide enough, not even for `Decimal32` input
    if required <= DECIMAL64_MAX_PRECISION {
        DataType::Decimal64(DECIMAL64_MAX_PRECISION, scale)
    } else if required <= DECIMAL128_MAX_PRECISION {
        DataType::Decimal128(DECIMAL128_MAX_PRECISION, scale)
    } else {
        DataType::Decimal256(DECIMAL256_MAX_PRECISION, scale)
    }
}

/// Instantiates `$builder::<Input, Sum, Output>` for every combination
/// [`avg_sum_data_type`] and [`avg_decimal_return_type`] can produce.
macro_rules! decimal_avg_dispatch {
    ($input:expr, $sum:expr, $output:expr, $builder:ident) => {{
        let input = $input;
        let sum = $sum;
        let output = $output;
        match (input, sum, output) {
            (
                DataType::Decimal32(..),
                DataType::Decimal64(..),
                DataType::Decimal32(..),
            ) => $builder::<Decimal32Type, Decimal64Type, Decimal32Type>(sum, output),
            (
                DataType::Decimal32(..),
                DataType::Decimal128(..),
                DataType::Decimal64(..),
            ) => $builder::<Decimal32Type, Decimal128Type, Decimal64Type>(sum, output),
            (
                DataType::Decimal64(..),
                DataType::Decimal64(..),
                DataType::Decimal64(..),
            ) => $builder::<Decimal64Type, Decimal64Type, Decimal64Type>(sum, output),
            (
                DataType::Decimal64(..),
                DataType::Decimal128(..),
                DataType::Decimal64(..),
            ) => $builder::<Decimal64Type, Decimal128Type, Decimal64Type>(sum, output),
            (
                DataType::Decimal64(..),
                DataType::Decimal128(..),
                DataType::Decimal128(..),
            ) => $builder::<Decimal64Type, Decimal128Type, Decimal128Type>(sum, output),
            (
                DataType::Decimal128(..),
                DataType::Decimal128(..),
                DataType::Decimal128(..),
            ) => $builder::<Decimal128Type, Decimal128Type, Decimal128Type>(sum, output),
            (
                DataType::Decimal128(..),
                DataType::Decimal256(..),
                DataType::Decimal128(..),
            ) => $builder::<Decimal128Type, Decimal256Type, Decimal128Type>(sum, output),
            (
                DataType::Decimal128(..),
                DataType::Decimal256(..),
                DataType::Decimal256(..),
            ) => $builder::<Decimal128Type, Decimal256Type, Decimal256Type>(sum, output),
            (
                DataType::Decimal256(..),
                DataType::Decimal256(..),
                DataType::Decimal256(..),
            ) => $builder::<Decimal256Type, Decimal256Type, Decimal256Type>(sum, output),
            (input, sum, output) => {
                internal_err!(
                    "avg cannot accumulate {input} as {sum} and return {output}"
                )
            }
        }
    }};
}

/// Returns `Decimal(precision + 4, scale + 4)`, widening the Arrow decimal type
/// when necessary and never narrowing it. Precision and scale are capped at the
/// `Decimal256` limits. This follows [Spark's average type derivation] while
/// accounting for Arrow's physical decimal types.
///
/// [Spark's average type derivation]: https://github.com/apache/spark/blob/fcf636d9eb8d645c24be3db2d599aba2d7e2955a/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/aggregate/Average.scala#L66
fn avg_decimal_return_type(data_type: &DataType) -> Result<DataType> {
    let (precision, scale) = decimal_parts(data_type)?;
    let precision = DECIMAL256_MAX_PRECISION.min(precision.saturating_add(4));
    let scale = DECIMAL256_MAX_SCALE.min(scale.saturating_add(4));

    Ok(match data_type {
        DataType::Decimal32(..) if precision <= DECIMAL32_MAX_PRECISION => {
            DataType::Decimal32(precision, scale)
        }
        DataType::Decimal32(..) | DataType::Decimal64(..)
            if precision <= DECIMAL64_MAX_PRECISION =>
        {
            DataType::Decimal64(precision, scale)
        }
        DataType::Decimal32(..) | DataType::Decimal64(..) | DataType::Decimal128(..)
            if precision <= DECIMAL128_MAX_PRECISION =>
        {
            DataType::Decimal128(precision, scale)
        }
        DataType::Decimal32(..)
        | DataType::Decimal64(..)
        | DataType::Decimal128(..)
        | DataType::Decimal256(..) => DataType::Decimal256(precision, scale),
        _ => unreachable!("decimal_parts accepted a non-decimal type"),
    })
}

impl AggregateUDFImpl for Avg {
    fn name(&self) -> &str {
        "avg"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        match &arg_types[0] {
            data_type @ (DataType::Decimal32(..)
            | DataType::Decimal64(..)
            | DataType::Decimal128(..)
            | DataType::Decimal256(..)) => avg_decimal_return_type(data_type),
            DataType::Duration(time_unit) => Ok(DataType::Duration(*time_unit)),
            _ => Ok(DataType::Float64),
        }
    }

    fn accumulator(&self, acc_args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let data_type = acc_args.expr_fields[0].data_type();
        use DataType::*;

        // instantiate specialized accumulator based for the type
        if acc_args.is_distinct {
            match (data_type, acc_args.return_type()) {
                // Numeric types are converted to Float64 via `coerce_avg_type` during logical plan creation
                (Float64, _) => Ok(Box::new(Float64DistinctAvgAccumulator::default())),

                (
                    Decimal32(..) | Decimal64(..) | Decimal128(..) | Decimal256(..),
                    Decimal32(..) | Decimal64(..) | Decimal128(..) | Decimal256(..),
                ) => {
                    let sum_data_type = avg_sum_data_type(data_type);
                    decimal_avg_dispatch!(
                        data_type,
                        &sum_data_type,
                        acc_args.return_type(),
                        decimal_distinct_avg_accumulator
                    )
                }

                (dt, return_type) => exec_err!(
                    "AVG(DISTINCT) for ({} --> {}) not supported",
                    dt,
                    return_type
                ),
            }
        } else {
            match (&data_type, acc_args.return_type()) {
                (Float64, Float64) => Ok(Box::<AvgAccumulator>::default()),
                (
                    Decimal32(..) | Decimal64(..) | Decimal128(..) | Decimal256(..),
                    Decimal32(..) | Decimal64(..) | Decimal128(..) | Decimal256(..),
                ) => {
                    let sum_data_type = avg_sum_data_type(data_type);
                    decimal_avg_dispatch!(
                        data_type,
                        &sum_data_type,
                        acc_args.return_type(),
                        decimal_avg_accumulator
                    )
                }

                (Duration(time_unit), Duration(result_unit)) => {
                    Ok(Box::new(DurationAvgAccumulator {
                        sum: None,
                        count: 0,
                        time_unit: *time_unit,
                        result_unit: *result_unit,
                    }))
                }

                (dt, return_type) => {
                    exec_err!("AvgAccumulator for ({} --> {})", dt, return_type)
                }
            }
        }
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        if args.is_distinct {
            // Decimal accumulator actually uses a different precision during accumulation,
            // see DecimalDistinctAvgAccumulator::with_decimal_params
            let dt = match args.input_fields[0].data_type() {
                DataType::Decimal32(_, scale) => {
                    DataType::Decimal32(DECIMAL32_MAX_PRECISION, *scale)
                }
                DataType::Decimal64(_, scale) => {
                    DataType::Decimal64(DECIMAL64_MAX_PRECISION, *scale)
                }
                DataType::Decimal128(_, scale) => {
                    DataType::Decimal128(DECIMAL128_MAX_PRECISION, *scale)
                }
                DataType::Decimal256(_, scale) => {
                    DataType::Decimal256(DECIMAL256_MAX_PRECISION, *scale)
                }
                _ => args.return_type().clone(),
            };
            // Similar to datafusion_functions_aggregate::sum::Sum::state_fields
            // since the accumulator uses DistinctSumAccumulator internally.
            Ok(vec![
                Field::new_list(
                    format_state_name(args.name, "avg distinct"),
                    Field::new_list_field(dt, true),
                    false,
                )
                .into(),
            ])
        } else {
            let sum_data_type = avg_sum_data_type(args.input_fields[0].data_type());
            Ok(vec![
                Field::new(
                    format_state_name(args.name, "count"),
                    DataType::UInt64,
                    true,
                ),
                Field::new(format_state_name(args.name, "sum"), sum_data_type, true),
            ]
            .into_iter()
            .map(Arc::new)
            .collect())
        }
    }

    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        matches!(
            args.return_field.data_type(),
            DataType::Float64
                | DataType::Decimal32(_, _)
                | DataType::Decimal64(_, _)
                | DataType::Decimal128(_, _)
                | DataType::Decimal256(_, _)
                | DataType::Duration(_)
        ) && !args.is_distinct
    }

    fn create_groups_accumulator(
        &self,
        args: AccumulatorArgs,
    ) -> Result<Box<dyn GroupsAccumulator>> {
        use DataType::*;

        let data_type = args.expr_fields[0].data_type();

        // instantiate specialized accumulator based for the type
        match (data_type, args.return_field.data_type()) {
            (Float64, Float64) => {
                Ok(Box::new(AvgGroupsAccumulator::<Float64Type, _>::new(
                    data_type,
                    args.return_field.data_type(),
                    |sum: f64, count: u64| Ok(sum / count as f64),
                )))
            }
            (
                Decimal32(..) | Decimal64(..) | Decimal128(..) | Decimal256(..),
                Decimal32(..) | Decimal64(..) | Decimal128(..) | Decimal256(..),
            ) => {
                let sum_data_type = avg_sum_data_type(data_type);
                decimal_avg_dispatch!(
                    data_type,
                    &sum_data_type,
                    args.return_field.data_type(),
                    decimal_avg_groups_accumulator
                )
            }

            (Duration(time_unit), Duration(_result_unit)) => {
                let sum_data_type = avg_sum_data_type(data_type);

                // Every group sums in the widened state. A narrow `i64` fast
                // path that promotes to `i128` on overflow would not engage
                // once a group's total exceeds `i64` range, which nanosecond
                // durations reach after a few thousand rows.
                match time_unit {
                    TimeUnit::Second => {
                        Ok(Box::new(AvgGroupsAccumulator::<
                            DurationSecondType,
                            _,
                            Decimal128Type,
                        >::new(
                            &sum_data_type, args.return_type(), duration_avg
                        )))
                    }
                    TimeUnit::Millisecond => {
                        Ok(Box::new(AvgGroupsAccumulator::<
                            DurationMillisecondType,
                            _,
                            Decimal128Type,
                        >::new(
                            &sum_data_type, args.return_type(), duration_avg
                        )))
                    }
                    TimeUnit::Microsecond => {
                        Ok(Box::new(AvgGroupsAccumulator::<
                            DurationMicrosecondType,
                            _,
                            Decimal128Type,
                        >::new(
                            &sum_data_type, args.return_type(), duration_avg
                        )))
                    }
                    TimeUnit::Nanosecond => {
                        Ok(Box::new(AvgGroupsAccumulator::<
                            DurationNanosecondType,
                            _,
                            Decimal128Type,
                        >::new(
                            &sum_data_type, args.return_type(), duration_avg
                        )))
                    }
                }
            }

            _ => not_impl_err!(
                "AvgGroupsAccumulator for ({} --> {})",
                &data_type,
                args.return_field.data_type()
            ),
        }
    }

    fn aliases(&self) -> &[String] {
        &self.aliases
    }

    fn reverse_expr(&self) -> ReversedUDAF {
        ReversedUDAF::Identical
    }

    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        AggregateOrderSensitivity::Insensitive
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.doc()
    }
}

/// The precision and scale of a decimal `DataType`
fn decimal_parts(data_type: &DataType) -> Result<(u8, i8)> {
    match data_type {
        DataType::Decimal32(precision, scale)
        | DataType::Decimal64(precision, scale)
        | DataType::Decimal128(precision, scale)
        | DataType::Decimal256(precision, scale) => Ok((*precision, *scale)),
        data_type => internal_err!("expected a decimal type, got {data_type}"),
    }
}

fn decimal_avg_fn<O, S>(
    sum_scale: i8,
    target_precision: u8,
    target_scale: i8,
) -> Result<impl Fn(S::Native, u64) -> Result<O::Native> + Send + Sync + 'static>
where
    O: DecimalType,
    S: DecimalType,
    O::Native: DecimalCast,
    S::Native: DecimalCast,
{
    let decimal_averager =
        DecimalAverager::<S>::try_new(sum_scale, target_precision, target_scale)?;

    Ok(move |sum, count: u64| {
        let Some(count) = usize::try_from(count).ok().and_then(S::Native::from_usize)
        else {
            return exec_err!(
                "Arithmetic overflow in avg: the row count {count} cannot be \
                 represented in the sum type"
            );
        };

        // Converting the average to the output type cannot fail in practice:
        // `DecimalAverager::avg` validates it against the output precision,
        // whose bound fits the output's native type by construction.
        O::Native::from_decimal(decimal_averager.avg(sum, count)?).ok_or_else(|| {
            exec_datafusion_err!(
                "Arithmetic overflow in avg: the computed average does not fit \
                 the output type"
            )
        })
    })
}

fn decimal_avg_accumulator<I, S, O>(
    sum_data_type: &DataType,
    return_data_type: &DataType,
) -> Result<Box<dyn Accumulator>>
where
    I: DecimalType + ArrowNumericType + Debug + Send + Sync,
    O: DecimalType + ArrowNumericType + Debug + Send + Sync,
    S: DecimalType + ArrowNumericType + Debug + Send + Sync,
    I::Native: Into<S::Native> + DecimalCast,
    O::Native: DecimalCast,
    S::Native: DecimalCast,
{
    let (_, sum_scale) = decimal_parts(sum_data_type)?;
    let (target_precision, target_scale) = decimal_parts(return_data_type)?;
    let avg_fn = decimal_avg_fn::<O, S>(sum_scale, target_precision, target_scale)?;

    Ok(Box::new(DecimalAvgAccumulator::<I, S, _, O>::new(
        sum_data_type.clone(),
        return_data_type.clone(),
        avg_fn,
    )))
}

fn decimal_distinct_avg_accumulator<I, S, O>(
    sum_data_type: &DataType,
    return_data_type: &DataType,
) -> Result<Box<dyn Accumulator>>
where
    I: DecimalType + ArrowNumericType + Debug + Send + Sync,
    O: DecimalType + ArrowNumericType + Debug + Send + Sync,
    S: DecimalType + ArrowNumericType + Debug + Send + Sync,
    I::Native: Into<S::Native> + DecimalCast,
    O::Native: DecimalCast,
    S::Native: DecimalCast,
{
    let (_, sum_scale) = decimal_parts(sum_data_type)?;
    let (target_precision, target_scale) = decimal_parts(return_data_type)?;

    Ok(Box::new(
        DecimalDistinctAvgAccumulator::<I, S, O>::with_decimal_params(
            sum_scale,
            target_precision,
            target_scale,
        ),
    ))
}

fn decimal_avg_groups_accumulator<I, S, O>(
    sum_data_type: &DataType,
    return_data_type: &DataType,
) -> Result<Box<dyn GroupsAccumulator>>
where
    I: DecimalType + ArrowNumericType + Debug + Send + Sync,
    O: DecimalType + ArrowNumericType + Debug + Send + Sync,
    S: DecimalType + ArrowNumericType + Debug + Send + Sync,
    I::Native: Into<S::Native> + DecimalCast,
    O::Native: DecimalCast,
    S::Native: DecimalCast,
{
    let (_, sum_scale) = decimal_parts(sum_data_type)?;
    let (target_precision, target_scale) = decimal_parts(return_data_type)?;
    let avg_fn = decimal_avg_fn::<O, S>(sum_scale, target_precision, target_scale)?;

    Ok(Box::new(AvgGroupsAccumulator::<I, _, S, O>::new(
        sum_data_type,
        return_data_type,
        avg_fn,
    )))
}

/// An accumulator to compute the average
#[derive(Debug, Default)]
pub struct AvgAccumulator {
    sum: Option<f64>,
    count: u64,
}

impl Accumulator for AvgAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let values = values[0].as_primitive::<Float64Type>();
        self.count += (values.len() - values.null_count()) as u64;
        if let Some(x) = sum(values) {
            let v = self.sum.get_or_insert(0.);
            *v += x;
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        // In sliding-window mode `retract_batch` can bring `count` back to 0
        // while `sum` remains `Some(..)` (possibly zero or a floating-point
        // residual). Guard against that so the frame with no non-NULL values
        // yields NULL rather than NaN / ±Inf.
        let avg = if self.count == 0 {
            None
        } else {
            self.sum.map(|f| f / self.count as f64)
        };
        Ok(ScalarValue::Float64(avg))
    }

    fn size(&self) -> usize {
        size_of_val(self)
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        // With no non-NULL values both fields are NULL, matching
        // `AvgGroupsAccumulator::state`
        let (count, sum) = if self.count == 0 {
            (None, None)
        } else {
            (Some(self.count), self.sum)
        };
        Ok(vec![ScalarValue::UInt64(count), ScalarValue::Float64(sum)])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        // counts are summed
        self.count += sum(states[0].as_primitive::<UInt64Type>()).unwrap_or_default();

        // sums are summed
        if let Some(x) = sum(states[1].as_primitive::<Float64Type>()) {
            let v = self.sum.get_or_insert(0.);
            *v += x;
        }
        Ok(())
    }
    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let values = values[0].as_primitive::<Float64Type>();
        self.count -= (values.len() - values.null_count()) as u64;
        if let Some(x) = sum(values) {
            self.sum = Some(self.sum.unwrap() - x);
        }
        Ok(())
    }

    fn supports_retract_batch(&self) -> bool {
        true
    }
}

/// An accumulator to compute the average for decimals.
///
/// `I` is the input decimal type, `O` is the output decimal type, and `S` is the
/// type used to accumulate the sum, chosen by [`avg_sum_data_type`] so the
/// running total does not overflow.
struct DecimalAvgAccumulator<I, S, F, O = I>
where
    I: DecimalType + ArrowNumericType + Debug,
    O: DecimalType + ArrowNumericType + Debug,
    S: DecimalType + ArrowNumericType + Debug,
    I::Native: Into<S::Native>,
    F: Fn(S::Native, u64) -> Result<O::Native>,
{
    sum: Option<S::Native>,
    count: u64,
    sum_data_type: DataType,
    return_data_type: DataType,
    avg_fn: F,
    _phantom: PhantomData<(I, O)>,
}

impl<I, S, F, O> Debug for DecimalAvgAccumulator<I, S, F, O>
where
    I: DecimalType + ArrowNumericType + Debug,
    O: DecimalType + ArrowNumericType + Debug,
    S: DecimalType + ArrowNumericType + Debug,
    I::Native: Into<S::Native>,
    F: Fn(S::Native, u64) -> Result<O::Native>,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DecimalAvgAccumulator")
            .field("sum", &self.sum)
            .field("count", &self.count)
            .field("sum_data_type", &self.sum_data_type)
            .field("return_data_type", &self.return_data_type)
            .finish_non_exhaustive()
    }
}

impl<I, S, F, O> DecimalAvgAccumulator<I, S, F, O>
where
    I: DecimalType + ArrowNumericType + Debug,
    O: DecimalType + ArrowNumericType + Debug,
    S: DecimalType + ArrowNumericType + Debug,
    I::Native: Into<S::Native>,
    F: Fn(S::Native, u64) -> Result<O::Native>,
{
    fn new(sum_data_type: DataType, return_data_type: DataType, avg_fn: F) -> Self {
        Self {
            sum: None,
            count: 0,
            sum_data_type,
            return_data_type,
            avg_fn,
            _phantom: PhantomData,
        }
    }
}

/// Sums `values` into the wider `S`.
///
/// Wraps on overflow, matching the `sum` aggregate and [`arrow::compute::sum`].
/// [`avg_sum_data_type`] gives `S` enough headroom that this is unreachable for
/// any realistic row count.
#[inline]
fn add_avg_sum<I, S>(sum: S::Native, value: I::Native) -> S::Native
where
    I: ArrowNumericType,
    S: ArrowNumericType,
    I::Native: Into<S::Native>,
{
    sum.add_wrapping(value.into())
}

/// Subtracts a value already represented by AVG's widened state. The wrapping
/// operation is intentional because `avg_sum_data_type` reserves the
/// documented headroom for the intermediate sum.
#[inline]
fn sub_avg_sum<I, S>(sum: S::Native, value: I::Native) -> S::Native
where
    I: ArrowNumericType,
    S: ArrowNumericType,
    I::Native: Into<S::Native>,
{
    sum.sub_wrapping(value.into())
}

fn decimal_sum_as<I, S>(values: &PrimitiveArray<I>) -> Option<S::Native>
where
    I: DecimalType + ArrowNumericType,
    S: DecimalType + ArrowNumericType,
    I::Native: Into<S::Native>,
{
    // Matches `arrow::compute::sum`: an empty or all-null input has no sum
    if values.null_count() == values.len() {
        return None;
    }

    let mut sum = S::Native::default();
    if values.null_count() == 0 {
        for value in values.values() {
            sum = add_avg_sum::<I, S>(sum, *value);
        }
    } else {
        for value in values.iter().flatten() {
            sum = add_avg_sum::<I, S>(sum, value);
        }
    }

    Some(sum)
}

impl<I, S, F, O> Accumulator for DecimalAvgAccumulator<I, S, F, O>
where
    I: DecimalType + ArrowNumericType + Debug,
    O: DecimalType + ArrowNumericType + Debug,
    S: DecimalType + ArrowNumericType + Debug,
    I::Native: Into<S::Native>,
    F: Fn(S::Native, u64) -> Result<O::Native> + Send + Sync + 'static,
{
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let values = values[0].as_primitive::<I>();
        self.count += (values.len() - values.null_count()) as u64;

        if let Some(x) = decimal_sum_as::<I, S>(values) {
            let v = self.sum.unwrap_or_default();
            self.sum = Some(add_avg_sum::<S, S>(v, x));
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        // `count == 0` can occur in sliding-window mode after `retract_batch`
        // removes every contributing value. Return NULL rather than dividing
        // by zero (which would panic for integer decimal types).
        let v = if self.count == 0 {
            None
        } else {
            self.sum.map(|v| (self.avg_fn)(v, self.count)).transpose()?
        };

        ScalarValue::new_primitive::<O>(v, &self.return_data_type)
    }

    fn size(&self) -> usize {
        size_of_val(self)
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        // With no non-NULL values both fields are NULL, matching
        // `AvgGroupsAccumulator::state`
        let (count, sum) = if self.count == 0 {
            (None, None)
        } else {
            (Some(self.count), self.sum)
        };
        Ok(vec![
            ScalarValue::UInt64(count),
            ScalarValue::new_primitive::<S>(sum, &self.sum_data_type)?,
        ])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        // counts are summed
        self.count += sum(states[0].as_primitive::<UInt64Type>()).unwrap_or_default();

        // sums are summed
        if let Some(x) = sum(states[1].as_primitive::<S>()) {
            let v = self.sum.unwrap_or_default();
            self.sum = Some(add_avg_sum::<S, S>(v, x));
        }
        Ok(())
    }
    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let values = values[0].as_primitive::<I>();
        self.count -= (values.len() - values.null_count()) as u64;
        if let Some(x) = decimal_sum_as::<I, S>(values) {
            let v = self.sum.unwrap_or_default();
            self.sum = Some(sub_avg_sum::<S, S>(v, x));
        }
        Ok(())
    }

    fn supports_retract_batch(&self) -> bool {
        true
    }
}

/// An accumulator to compute the average for duration values
#[derive(Debug)]
struct DurationAvgAccumulator {
    /// Sums in `i128` so that the total of `i64` ticks can exceed `i64` range;
    /// see [`avg_sum_data_type`].
    sum: Option<i128>,
    count: u64,
    time_unit: TimeUnit,
    result_unit: TimeUnit,
}

/// Sums a batch of durations, widening to `i128`.
///
/// No per-element overflow check is needed: a single Arrow batch cannot
/// overflow `i128` (max batch size × `i64::MAX` < `i128::MAX`). The running
/// total in the accumulator is checked across batches instead.
fn duration_sum<T>(values: &PrimitiveArray<T>) -> Option<i128>
where
    T: ArrowPrimitiveType<Native = i64>,
{
    if values.null_count() == values.len() {
        return None;
    }
    if values.null_count() == 0 {
        return Some(sum_i64_to_i128_no_nulls(values.values()));
    }
    // `null_count() > 0` guarantees `values.nulls()` is `Some`.
    Some(sum_i64_to_i128_nulls(
        values.values(),
        values.nulls().unwrap(),
    ))
}

/// Exact split-limb summation of `i64` values into `i128`.
///
/// Splitting each `v` into `lo = v as u32 as u64` (`[0, 2^32 - 1]`) and
/// `hi = v >> 32` (`[-2^31, 2^31 - 1]`) satisfies `lo + (hi << 32) == v` for
/// all `i64` values, and keeps the accumulation in 64-bit registers.
///
/// Two scalar accumulators are enough here: without a validity bitmap in the
/// loop the compiler vectorizes this form, and spreading the values over
/// [`LANES`] instead measured ~20% slower (see the nullable path, which needs
/// the lanes to stay vectorized through the per-value masks).
fn sum_i64_to_i128_no_nulls(values: &[i64]) -> i128 {
    let mut total = 0i128;
    for chunk in values.chunks(u32::MAX as usize) {
        let mut lo: u64 = 0;
        let mut hi: i64 = 0;
        for &v in chunk {
            lo += v as u32 as u64;
            hi += v >> 32;
        }
        total += (lo as i128) + ((hi as i128) << 32);
    }
    total
}

/// Independent accumulators used by [`sum_i64_to_i128_nulls`], so the masked
/// adds stay vectorized instead of forming one serial dependency chain.
const LANES: usize = 8;

/// Rows accumulated between folds of the nullable path's lane accumulators. Each lane sees
/// `FLUSH_ROWS / LANES` values contributing at most `2^32 - 1` to the low limb
/// and `2^31 - 1` to the high limb, so both limbs stay below `2^48` and no
/// per-element overflow check is needed.
const FLUSH_ROWS: usize = 1 << 19;

#[inline]
fn accumulate(lo: &mut [u64; LANES], hi: &mut [i64; LANES], group: &[i64; LANES]) {
    for lane in 0..LANES {
        let v = group[lane];
        lo[lane] += v as u32 as u64;
        hi[lane] += v >> 32;
    }
}

#[inline]
fn accumulate_masked(
    lo: &mut [u64; LANES],
    hi: &mut [i64; LANES],
    group: &[i64; LANES],
    validity: u8,
) {
    for lane in 0..LANES {
        let v = group[lane] & (((validity >> lane) & 1) as i64).wrapping_neg();
        lo[lane] += v as u32 as u64;
        hi[lane] += v >> 32;
    }
}

/// Folds the lane accumulators, each inside `2^48`, into one `i128`.
#[inline]
fn fold_lanes(lo: &[u64; LANES], hi: &[i64; LANES]) -> i128 {
    let lo_sum: u64 = lo.iter().sum();
    let hi_sum: i64 = hi.iter().sum();
    (lo_sum as i128) + ((hi_sum as i128) << 32)
}

/// Split-limb summation of nullable `i64` values using 64-bit null chunks and
/// branchless bitmasking.
fn sum_i64_to_i128_nulls(values: &[i64], nulls: &NullBuffer) -> i128 {
    let mut total = 0i128;
    let mut lo = [0u64; LANES];
    let mut hi = [0i64; LANES];
    let bit_chunks = nulls.inner().bit_chunks();
    let (val_chunks, remainder) = values.as_chunks::<64>();

    for (index, (word, chunk)) in bit_chunks.iter().zip(val_chunks).enumerate() {
        let groups = chunk.as_chunks::<LANES>().0;
        if word == u64::MAX {
            for group in groups {
                accumulate(&mut lo, &mut hi, group);
            }
        } else if word != 0 {
            // One validity byte per lane group, so every `accumulate_masked`
            // call uses constant shifts and the adds stay vectorized.
            for (group_index, group) in groups.iter().enumerate() {
                accumulate_masked(
                    &mut lo,
                    &mut hi,
                    group,
                    (word >> (group_index * LANES)) as u8,
                );
            }
        }
        if (index + 1).is_multiple_of(FLUSH_ROWS / 64) {
            total += fold_lanes(&lo, &hi);
            lo = [0u64; LANES];
            hi = [0i64; LANES];
        }
    }

    let rem = bit_chunks.remainder_bits();
    for (i, &v) in remainder.iter().enumerate() {
        let v = v & (((rem >> i) & 1) as i64).wrapping_neg();
        lo[i % LANES] += v as u32 as u64;
        hi[i % LANES] += v >> 32;
    }

    total + fold_lanes(&lo, &hi)
}

#[inline]
fn duration_avg(sum: i128, count: u64) -> Result<i64> {
    if let (Ok(s), Ok(c)) = (i64::try_from(sum), i64::try_from(count)) {
        // `count > 0` for non-null groups, so `i64::MIN / -1` is unreachable
        return Ok(s / c);
    }
    i64::try_from(sum / count as i128).map_err(|_| {
        exec_datafusion_err!("avg(Duration) result is not representable as a duration")
    })
}

/// Sums the partial `Decimal128(38, 0)` sums of an `avg(Duration)` state array.
fn duration_state_sum(values: &PrimitiveArray<Decimal128Type>) -> Result<Option<i128>> {
    if values.null_count() == values.len() {
        return Ok(None);
    }

    let mut sum = 0i128;
    for value in values.iter().flatten() {
        sum = sum.checked_add(value).ok_or_else(duration_sum_overflow)?;
    }

    Ok(Some(sum))
}

fn duration_sum_overflow() -> datafusion_common::DataFusionError {
    exec_datafusion_err!(
        "avg(Duration) sum exceeds the Decimal128(38, 0) accumulator range"
    )
}

impl Accumulator for DurationAvgAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let array = &values[0];
        self.count += (array.len() - array.null_count()) as u64;

        let sum_value = match self.time_unit {
            TimeUnit::Second => duration_sum(array.as_primitive::<DurationSecondType>()),
            TimeUnit::Millisecond => {
                duration_sum(array.as_primitive::<DurationMillisecondType>())
            }
            TimeUnit::Microsecond => {
                duration_sum(array.as_primitive::<DurationMicrosecondType>())
            }
            TimeUnit::Nanosecond => {
                duration_sum(array.as_primitive::<DurationNanosecondType>())
            }
        };

        if let Some(x) = sum_value {
            self.sum = Some(
                self.sum
                    .unwrap_or(0)
                    .checked_add(x)
                    .ok_or_else(duration_sum_overflow)?,
            );
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        // Guard against `count == 0` which can happen in sliding-window mode
        // after every contributing value has been retracted. Without this
        // check we would integer-divide by zero.
        let avg = if self.count == 0 {
            None
        } else {
            self.sum
                .map(|sum| duration_avg(sum, self.count))
                .transpose()?
        };

        match self.result_unit {
            TimeUnit::Second => Ok(ScalarValue::DurationSecond(avg)),
            TimeUnit::Millisecond => Ok(ScalarValue::DurationMillisecond(avg)),
            TimeUnit::Microsecond => Ok(ScalarValue::DurationMicrosecond(avg)),
            TimeUnit::Nanosecond => Ok(ScalarValue::DurationNanosecond(avg)),
        }
    }

    fn size(&self) -> usize {
        size_of_val(self)
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        // With no non-NULL values both fields are NULL, matching
        // `AvgGroupsAccumulator::state`
        let (count, sum) = if self.count == 0 {
            (None, None)
        } else {
            (Some(self.count), self.sum)
        };
        if let Some(sum) = sum {
            Decimal128Type::validate_decimal_precision(sum, DECIMAL128_MAX_PRECISION, 0)
                .map_err(|_| duration_sum_overflow())?;
        }

        Ok(vec![
            ScalarValue::UInt64(count),
            ScalarValue::Decimal128(sum, DECIMAL128_MAX_PRECISION, 0),
        ])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.count += sum(states[0].as_primitive::<UInt64Type>()).unwrap_or_default();

        let sum_value = duration_state_sum(states[1].as_primitive::<Decimal128Type>())?;

        if let Some(x) = sum_value {
            self.sum = Some(
                self.sum
                    .unwrap_or(0)
                    .checked_add(x)
                    .ok_or_else(duration_sum_overflow)?,
            );
        }
        Ok(())
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let array = &values[0];
        self.count -= (array.len() - array.null_count()) as u64;

        let sum_value = match self.time_unit {
            TimeUnit::Second => duration_sum(array.as_primitive::<DurationSecondType>()),
            TimeUnit::Millisecond => {
                duration_sum(array.as_primitive::<DurationMillisecondType>())
            }
            TimeUnit::Microsecond => {
                duration_sum(array.as_primitive::<DurationMicrosecondType>())
            }
            TimeUnit::Nanosecond => {
                duration_sum(array.as_primitive::<DurationNanosecondType>())
            }
        };

        if let Some(x) = sum_value {
            self.sum = Some(
                self.sum
                    .unwrap_or(0)
                    .checked_sub(x)
                    .ok_or_else(duration_sum_overflow)?,
            );
        }
        Ok(())
    }

    fn supports_retract_batch(&self) -> bool {
        true
    }
}

/// An accumulator to compute the average of `[PrimitiveArray<I>]`.
/// Stores values as native types, and does overflow checking
///
/// F: Function that calculates the average value from a sum of
/// S::Native and a total count
///
/// `I` is the input type, `O` is the output type, and `S` is a possibly wider
/// type used to accumulate the sum so it does not overflow.
#[derive(Debug)]
struct AvgGroupsAccumulator<I, F, S = I, O = I>
where
    I: ArrowNumericType + Send,
    O: ArrowNumericType + Send,
    S: ArrowNumericType + Send,
    I::Native: Into<S::Native>,
    F: Fn(S::Native, u64) -> Result<O::Native> + Send + 'static,
{
    /// The type of the internal sum
    sum_data_type: DataType,

    /// The type of the returned average
    return_data_type: DataType,

    /// Count per group (use u64 to make UInt64Array)
    counts: Vec<u64>,

    /// Sums per group, stored as the native type
    sums: Vec<S::Native>,

    /// Track nulls in the input / filters
    null_state: NullState,

    /// Function that computes the final average (value / count)
    avg_fn: F,

    _phantom: PhantomData<(I, O)>,
}

impl<I, F, S, O> AvgGroupsAccumulator<I, F, S, O>
where
    I: ArrowNumericType + Send,
    O: ArrowNumericType + Send,
    S: ArrowNumericType + Send,
    I::Native: Into<S::Native>,
    F: Fn(S::Native, u64) -> Result<O::Native> + Send + 'static,
{
    pub fn new(sum_data_type: &DataType, return_data_type: &DataType, avg_fn: F) -> Self {
        debug!(
            "AvgGroupsAccumulator ({}, sum type: {sum_data_type}) --> {return_data_type}",
            std::any::type_name::<I>()
        );

        Self {
            return_data_type: return_data_type.clone(),
            sum_data_type: sum_data_type.clone(),
            counts: vec![],
            sums: vec![],
            null_state: NullState::new(),
            avg_fn,
            _phantom: PhantomData,
        }
    }

    fn evaluate_values(
        &self,
        counts: Vec<u64>,
        sums: Vec<S::Native>,
        nulls: Option<NullBuffer>,
    ) -> Result<ArrayRef> {
        if let Some(nulls) = &nulls {
            assert_eq!(nulls.len(), sums.len());
        }
        assert_eq!(counts.len(), sums.len());

        // Don't evaluate averages with null inputs to avoid errors on null values.
        let array: PrimitiveArray<O> = if let Some(nulls) = &nulls
            && nulls.null_count() > 0
        {
            let mut builder = PrimitiveBuilder::<O>::with_capacity(nulls.len())
                .with_data_type(self.return_data_type.clone());
            let iter = sums.into_iter().zip(counts).zip(nulls.iter());

            for ((sum, count), is_valid) in iter {
                if is_valid {
                    builder.append_value((self.avg_fn)(sum, count)?)
                } else {
                    builder.append_null();
                }
            }
            builder.finish()
        } else {
            let averages: Vec<O::Native> = sums
                .into_iter()
                .zip(counts)
                .map(|(sum, count)| (self.avg_fn)(sum, count))
                .collect::<Result<Vec<_>>>()?;
            PrimitiveArray::new(averages.into(), nulls)
                .with_data_type(self.return_data_type.clone())
        };

        Ok(Arc::new(array))
    }

    fn state_values(
        &self,
        counts: Vec<u64>,
        sums: Vec<S::Native>,
        nulls: Option<NullBuffer>,
    ) -> Vec<ArrayRef> {
        let counts = UInt64Array::new(counts.into(), nulls.clone());
        let sums = PrimitiveArray::<S>::new(sums.into(), nulls)
            .with_data_type(self.sum_data_type.clone());
        vec![Arc::new(counts), Arc::new(sums)]
    }
}

impl<I, F, S, O> GroupsAccumulator for AvgGroupsAccumulator<I, F, S, O>
where
    I: ArrowNumericType + Send,
    O: ArrowNumericType + Send,
    S: ArrowNumericType + Send,
    I::Native: Into<S::Native>,
    F: Fn(S::Native, u64) -> Result<O::Native> + Send + 'static,
{
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> Result<()> {
        assert_eq!(values.len(), 1, "single argument to update_batch");
        let values = values[0].as_primitive::<I>();

        // increment counts, update sums
        self.counts.resize(total_num_groups, 0);
        self.sums.resize(total_num_groups, S::default_value());

        self.null_state.accumulate(
            group_indices,
            values,
            opt_filter,
            total_num_groups,
            |group_index, new_value| {
                // SAFETY: `NullState::accumulate` yields indices below the
                // `total_num_groups` both vectors were resized to
                let sum = unsafe { self.sums.get_unchecked_mut(group_index) };
                *sum = add_avg_sum::<I, S>(*sum, new_value);

                let count = unsafe { self.counts.get_unchecked_mut(group_index) };
                *count += 1;
            },
        );

        Ok(())
    }

    fn evaluate(&mut self, emit_to: EmitTo) -> Result<ArrayRef> {
        let counts = emit_to.take_needed(&mut self.counts);
        let sums = emit_to.take_needed(&mut self.sums);
        let nulls = self.null_state.build(emit_to);
        self.evaluate_values(counts, sums, nulls)
    }

    fn evaluate_preserving(&mut self, selection: GroupSelection<'_>) -> Result<ArrayRef> {
        debug_assert_eq!(self.counts.len(), self.sums.len());
        selection.validate_num_groups(self.counts.len())?;
        let counts = selection.iter().map(|index| self.counts[index]).collect();
        let sums = selection.iter().map(|index| self.sums[index]).collect();
        let nulls = self.null_state.build_preserving(selection)?;
        self.evaluate_values(counts, sums, nulls)
    }

    fn supports_evaluate_preserving(&self) -> bool {
        true
    }

    // return arrays for sums and counts
    fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        let nulls = self.null_state.build(emit_to);
        let counts = emit_to.take_needed(&mut self.counts);
        let sums = emit_to.take_needed(&mut self.sums);
        Ok(self.state_values(counts, sums, nulls))
    }

    fn state_preserving(
        &mut self,
        selection: GroupSelection<'_>,
    ) -> Result<Vec<ArrayRef>> {
        debug_assert_eq!(self.counts.len(), self.sums.len());
        selection.validate_num_groups(self.counts.len())?;
        let counts = selection.iter().map(|index| self.counts[index]).collect();
        let sums = selection.iter().map(|index| self.sums[index]).collect();
        let nulls = self.null_state.build_preserving(selection)?;
        Ok(self.state_values(counts, sums, nulls))
    }

    fn supports_state_preserving(&self) -> bool {
        true
    }

    fn merge_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        total_num_groups: usize,
    ) -> Result<()> {
        assert_eq!(values.len(), 2, "two arguments to merge_batch");
        // first batch is counts, second is partial sums
        let partial_counts = values[0].as_primitive::<UInt64Type>();
        let partial_sums = values[1].as_primitive::<S>();
        // update counts with partial counts
        self.counts.resize(total_num_groups, 0);
        self.null_state.accumulate(
            group_indices,
            partial_counts,
            None,
            total_num_groups,
            |group_index, partial_count| {
                // SAFETY: group_index is guaranteed to be in bounds
                let count = unsafe { self.counts.get_unchecked_mut(group_index) };
                *count += partial_count;
            },
        );

        // update sums
        self.sums.resize(total_num_groups, S::default_value());
        self.null_state.accumulate(
            group_indices,
            partial_sums,
            None,
            total_num_groups,
            |group_index, new_value: <S as ArrowPrimitiveType>::Native| {
                // SAFETY: group_index is guaranteed to be in bounds
                let sum = unsafe { self.sums.get_unchecked_mut(group_index) };
                *sum = add_avg_sum::<S, S>(*sum, new_value);
            },
        );

        Ok(())
    }

    fn convert_to_state(
        &self,
        values: &[ArrayRef],
        opt_filter: Option<&BooleanArray>,
    ) -> Result<Vec<ArrayRef>> {
        // When the sum type equals the input type (`I == S`: `Float64`,
        // `Duration`, `Decimal256`, and any decimal whose precision already
        // leaves [`avg_sum_data_type`] enough headroom) the input is already a
        // valid sum array and is reused as is; the downcast is by Rust type, so
        // it succeeds even when precision differs. Otherwise every value is
        // widened.
        let sums = match values[0].as_any().downcast_ref::<PrimitiveArray<S>>() {
            Some(sums) => sums.clone().with_data_type(self.sum_data_type.clone()),
            None => {
                let values = values[0].as_primitive::<I>();
                // Values under null slots are widened too rather than branching per
                // element; `set_nulls` below masks them out again.
                let sums: Vec<S::Native> = values
                    .values()
                    .iter()
                    .map(|value| (*value).into())
                    .collect();
                PrimitiveArray::<S>::new(sums.into(), values.nulls().cloned())
                    .with_data_type(self.sum_data_type.clone())
            }
        };
        let counts = UInt64Array::from_value(1, sums.len());

        let nulls = filtered_null_mask(opt_filter, &sums);

        // set nulls on the arrays
        let counts = set_nulls(counts, nulls.clone());
        let sums = set_nulls(sums, nulls);

        Ok(vec![Arc::new(counts) as ArrayRef, Arc::new(sums)])
    }
    fn size(&self) -> usize {
        // Heap buffers
        self.counts.capacity() * size_of::<u64>()
            + self.sums.capacity() * size_of::<S::Native>()
            // Null tracking buffers
            + self.null_state.size()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{
        Decimal32Array, Decimal64Array, Decimal128Array, Decimal256Array,
        DurationNanosecondArray, DurationSecondArray, Float64Array,
    };
    use arrow::datatypes::{Schema, i256};

    struct AvgCase {
        name: &'static str,
        values: ArrayRef,
        return_type: DataType,
        sum_type: DataType,
        expected: ScalarValue,
    }

    fn with_avg_args<R>(
        input_type: &DataType,
        return_type: &DataType,
        f: impl FnOnce(AccumulatorArgs) -> R,
    ) -> R {
        with_avg_args_distinct(input_type, return_type, false, f)
    }

    fn with_avg_args_distinct<R>(
        input_type: &DataType,
        return_type: &DataType,
        is_distinct: bool,
        f: impl FnOnce(AccumulatorArgs) -> R,
    ) -> R {
        let schema = Schema::empty();
        let expr_field = Arc::new(Field::new("a", input_type.clone(), true));
        let return_field = Arc::new(Field::new("avg", return_type.clone(), true));

        f(AccumulatorArgs {
            return_field,
            schema: &schema,
            expr_fields: &[expr_field],
            ignore_nulls: false,
            order_bys: &[],
            is_distinct,
            name: "avg",
            is_reversed: false,
            exprs: &[],
        })
    }

    fn avg_groups_accumulator(
        input_type: &DataType,
        return_type: &DataType,
    ) -> Result<Box<dyn GroupsAccumulator>> {
        with_avg_args(input_type, return_type, |args| {
            Avg::new().create_groups_accumulator(args)
        })
    }

    fn avg_accumulator(
        input_type: &DataType,
        return_type: &DataType,
    ) -> Result<Box<dyn Accumulator>> {
        with_avg_args(input_type, return_type, |args| Avg::new().accumulator(args))
    }

    fn avg_distinct_accumulator(
        input_type: &DataType,
        return_type: &DataType,
    ) -> Result<Box<dyn Accumulator>> {
        with_avg_args_distinct(input_type, return_type, true, |args| {
            Avg::new().accumulator(args)
        })
    }

    fn avg_state_fields(
        input_type: &DataType,
        return_type: &DataType,
    ) -> Result<Vec<FieldRef>> {
        let input_field = Arc::new(Field::new("a", input_type.clone(), true));
        let return_field = Arc::new(Field::new("avg", return_type.clone(), true));

        Avg::new().state_fields(StateFieldsArgs {
            name: "avg",
            input_fields: &[input_field],
            return_field,
            ordering_fields: &[],
            is_distinct: false,
        })
    }

    fn avg_cases() -> Result<Vec<AvgCase>> {
        const ROWS: usize = 21_476;
        const DECIMAL32_VALUE: i32 = 99_999;
        const DECIMAL64_ROWS: usize = 92_235;
        const DECIMAL64_VALUE: i64 = 99_999_999_999_999;
        const DECIMAL128_ROWS: usize = 21_476;
        const DECIMAL128_VALUE: i128 = 9_999_999_999_999_999_999_999_999_999_999_999;

        Ok(vec![
            AvgCase {
                name: "float64",
                values: Arc::new(Float64Array::from(vec![10.0, 20.0])),
                return_type: DataType::Float64,
                sum_type: DataType::Float64,
                expected: ScalarValue::Float64(Some(15.0)),
            },
            AvgCase {
                name: "decimal32",
                values: Arc::new(
                    Decimal32Array::from(vec![Some(DECIMAL32_VALUE); ROWS])
                        .with_precision_and_scale(5, 0)?,
                ),
                return_type: DataType::Decimal32(9, 4),
                sum_type: DataType::Decimal64(18, 0),
                expected: ScalarValue::Decimal32(Some(DECIMAL32_VALUE * 10_000), 9, 4),
            },
            AvgCase {
                name: "decimal32_tpcds_return_amt",
                values: Arc::new(
                    Decimal32Array::from(vec![100, 200])
                        .with_precision_and_scale(7, 2)?,
                ),
                return_type: DataType::Decimal64(11, 6),
                sum_type: DataType::Decimal128(38, 2),
                expected: ScalarValue::Decimal64(Some(1_500_000), 11, 6),
            },
            AvgCase {
                name: "decimal64_preserves_output_width",
                values: Arc::new(
                    Decimal64Array::from(vec![100, 200])
                        .with_precision_and_scale(5, 2)?,
                ),
                return_type: DataType::Decimal64(9, 6),
                sum_type: DataType::Decimal64(18, 2),
                expected: ScalarValue::Decimal64(Some(1_500_000), 9, 6),
            },
            AvgCase {
                name: "decimal64",
                values: Arc::new(
                    Decimal64Array::from(vec![Some(DECIMAL64_VALUE); DECIMAL64_ROWS])
                        .with_precision_and_scale(14, 0)?,
                ),
                return_type: DataType::Decimal64(18, 4),
                sum_type: DataType::Decimal128(38, 0),
                expected: ScalarValue::Decimal64(Some(DECIMAL64_VALUE * 10_000), 18, 4),
            },
            AvgCase {
                name: "decimal64_widened_output",
                values: Arc::new(
                    Decimal64Array::from(vec![100, 200])
                        .with_precision_and_scale(15, 2)?,
                ),
                return_type: DataType::Decimal128(19, 6),
                sum_type: DataType::Decimal128(38, 2),
                expected: ScalarValue::Decimal128(Some(1_500_000), 19, 6),
            },
            AvgCase {
                name: "decimal128",
                values: Arc::new(
                    Decimal128Array::from(vec![Some(DECIMAL128_VALUE); DECIMAL128_ROWS])
                        .with_precision_and_scale(34, 0)?,
                ),
                return_type: DataType::Decimal128(38, 4),
                sum_type: DataType::Decimal256(76, 0),
                expected: ScalarValue::Decimal128(Some(DECIMAL128_VALUE * 10_000), 38, 4),
            },
            AvgCase {
                name: "decimal128_widened_output",
                values: Arc::new(
                    Decimal128Array::from(vec![100, 200])
                        .with_precision_and_scale(35, 2)?,
                ),
                return_type: DataType::Decimal256(39, 6),
                sum_type: DataType::Decimal256(76, 2),
                expected: ScalarValue::Decimal256(
                    Some(i256::from_i128(1_500_000)),
                    39,
                    6,
                ),
            },
            AvgCase {
                name: "decimal256",
                values: Arc::new(
                    Decimal256Array::from(vec![i256::from_i128(10), i256::from_i128(20)])
                        .with_precision_and_scale(50, 0)?,
                ),
                return_type: DataType::Decimal256(54, 4),
                sum_type: DataType::Decimal256(76, 0),
                expected: ScalarValue::Decimal256(Some(i256::from_i128(150_000)), 54, 4),
            },
            // A `Decimal128` whose precision leaves room for the sum stays on
            // `i128` rather than widening to the emulated `i256` arithmetic
            AvgCase {
                name: "decimal128_with_headroom",
                values: Arc::new(
                    Decimal128Array::from(vec![100_000, 200_000])
                        .with_precision_and_scale(20, 4)?,
                ),
                return_type: DataType::Decimal128(24, 8),
                sum_type: DataType::Decimal128(38, 4),
                expected: ScalarValue::Decimal128(Some(1_500_000_000), 24, 8),
            },
            // A `Decimal32` at max precision needs more than `Decimal64` can hold
            // once `DecimalAverager` scales the sum up, so it accumulates as `i128`
            AvgCase {
                name: "decimal32_max_precision",
                values: Arc::new(
                    Decimal32Array::from(vec![10, 20]).with_precision_and_scale(9, 0)?,
                ),
                return_type: DataType::Decimal64(13, 4),
                sum_type: DataType::Decimal128(38, 0),
                expected: ScalarValue::Decimal64(Some(150_000), 13, 4),
            },
            // Duration has no wider native type, so the sum accumulates in
            // `Decimal128(38, 0)`; all four units instantiate the same code
            AvgCase {
                name: "duration_second",
                values: Arc::new(DurationSecondArray::from(vec![10, 20])),
                return_type: DataType::Duration(TimeUnit::Second),
                sum_type: DataType::Decimal128(DECIMAL128_MAX_PRECISION, 0),
                expected: ScalarValue::DurationSecond(Some(15)),
            },
        ])
    }

    #[test]
    fn avg_decimal_return_type_and_dispatch() -> Result<()> {
        // One case for every input/sum/output combination supported by
        // `decimal_avg_dispatch`, plus the Decimal256 limit.
        let cases = [
            (DataType::Decimal32(5, 2), DataType::Decimal32(9, 6)),
            (DataType::Decimal32(6, 2), DataType::Decimal64(10, 6)),
            (DataType::Decimal64(5, 2), DataType::Decimal64(9, 6)),
            (DataType::Decimal64(6, 2), DataType::Decimal64(10, 6)),
            (DataType::Decimal64(15, 2), DataType::Decimal128(19, 6)),
            (DataType::Decimal128(25, 2), DataType::Decimal128(29, 6)),
            (DataType::Decimal128(26, 2), DataType::Decimal128(30, 6)),
            (DataType::Decimal128(35, 2), DataType::Decimal256(39, 6)),
            (DataType::Decimal256(5, 2), DataType::Decimal256(9, 6)),
            // Precision and scale remain capped at the Decimal256 limits.
            (DataType::Decimal256(76, 72), DataType::Decimal256(76, 76)),
        ];
        let avg = Avg::new();

        for (input, expected) in cases {
            assert_eq!(avg.return_type(std::slice::from_ref(&input))?, expected);

            let mut acc = avg_accumulator(&input, &expected)?;
            assert_eq!(acc.evaluate()?.data_type(), expected);

            let mut distinct_acc = avg_distinct_accumulator(&input, &expected)?;
            assert_eq!(distinct_acc.evaluate()?.data_type(), expected);

            let mut groups_acc = avg_groups_accumulator(&input, &expected)?;
            assert_eq!(groups_acc.evaluate(EmitTo::All)?.data_type(), &expected);
        }

        Ok(())
    }

    #[test]
    fn avg_distinct_supports_wider_return_width() -> Result<()> {
        let cases: [(ArrayRef, DataType, ScalarValue); 3] = [
            (
                Arc::new(
                    Decimal32Array::from(vec![100, 200, 200])
                        .with_precision_and_scale(7, 2)?,
                ),
                DataType::Decimal64(11, 6),
                ScalarValue::Decimal64(Some(1_500_000), 11, 6),
            ),
            (
                Arc::new(
                    Decimal64Array::from(vec![100, 200, 200])
                        .with_precision_and_scale(15, 2)?,
                ),
                DataType::Decimal128(19, 6),
                ScalarValue::Decimal128(Some(1_500_000), 19, 6),
            ),
            (
                Arc::new(
                    Decimal128Array::from(vec![100, 200, 200])
                        .with_precision_and_scale(35, 2)?,
                ),
                DataType::Decimal256(39, 6),
                ScalarValue::Decimal256(Some(i256::from_i128(1_500_000)), 39, 6),
            ),
        ];

        for (values, return_type, expected) in cases {
            let mut acc = avg_distinct_accumulator(values.data_type(), &return_type)?;
            acc.update_batch(&[values])?;
            assert_eq!(acc.evaluate()?, expected);
        }

        Ok(())
    }

    #[test]
    fn avg_accumulator_evaluate_and_state_types() -> Result<()> {
        for case in avg_cases()? {
            let input_type = case.values.data_type();
            let state_fields = avg_state_fields(input_type, &case.return_type)?;
            let mut acc = avg_accumulator(input_type, &case.return_type)?;
            acc.update_batch(std::slice::from_ref(&case.values))?;

            let state = acc.state()?;
            assert_eq!(
                &state[0].data_type(),
                state_fields[0].data_type(),
                "{}",
                case.name
            );
            assert_eq!(
                &state[1].data_type(),
                state_fields[1].data_type(),
                "{}",
                case.name
            );
            assert_eq!(acc.evaluate()?, case.expected, "{}", case.name);
        }

        Ok(())
    }

    #[test]
    fn avg_groups_state_types_match_state_fields() -> Result<()> {
        for case in avg_cases()? {
            let input_type = case.values.data_type();
            let state_fields = avg_state_fields(input_type, &case.return_type)?;
            let acc = avg_groups_accumulator(input_type, &case.return_type)?;
            let state = acc.convert_to_state(std::slice::from_ref(&case.values), None)?;

            assert_eq!(
                state_fields[0].data_type(),
                &DataType::UInt64,
                "{}",
                case.name
            );
            assert_eq!(state_fields[1].data_type(), &case.sum_type, "{}", case.name);
            assert_eq!(state[0].data_type(), &DataType::UInt64, "{}", case.name);
            assert_eq!(state[1].data_type(), &case.sum_type, "{}", case.name);
        }

        Ok(())
    }

    #[test]
    fn avg_groups_convert_to_state_roundtrip() -> Result<()> {
        for case in avg_cases()? {
            let input_type = case.values.data_type();
            let partial = avg_groups_accumulator(input_type, &case.return_type)?;
            let mut final_acc = avg_groups_accumulator(input_type, &case.return_type)?;
            let state =
                partial.convert_to_state(std::slice::from_ref(&case.values), None)?;
            final_acc.merge_batch(&state, &vec![0; case.values.len()], 1)?;

            let result = final_acc.evaluate(EmitTo::All)?;
            assert_eq!(result.data_type(), &case.return_type, "{}", case.name);
            assert_eq!(
                ScalarValue::try_from_array(result.as_ref(), 0)?,
                case.expected,
                "{}",
                case.name
            );
        }

        Ok(())
    }

    #[test]
    fn avg_duration_accumulator_sums_beyond_i64() -> Result<()> {
        let input_type = DataType::Duration(TimeUnit::Second);
        let return_type = DataType::Duration(TimeUnit::Second);
        let mut acc = avg_accumulator(&input_type, &return_type)?;

        // Two separate batches: the running sum is 2 * i64::MAX, which does not
        // fit in i64 but does fit in the i128 accumulator.
        let values: ArrayRef = Arc::new(DurationSecondArray::from(vec![Some(i64::MAX)]));
        acc.update_batch(std::slice::from_ref(&values))?;
        acc.update_batch(std::slice::from_ref(&values))?;

        assert_eq!(acc.evaluate()?, ScalarValue::DurationSecond(Some(i64::MAX)));

        Ok(())
    }

    #[test]
    fn avg_duration_accumulator_merge_sums_beyond_i64() -> Result<()> {
        let input_type = DataType::Duration(TimeUnit::Second);
        let return_type = DataType::Duration(TimeUnit::Second);
        let mut acc = avg_accumulator(&input_type, &return_type)?;

        // Each partial state holds a sum of i64::MAX; merging them exceeds i64.
        let partial_counts: ArrayRef = Arc::new(UInt64Array::from(vec![1]));
        let partial_sums: ArrayRef = Arc::new(
            Decimal128Array::from(vec![Some(i64::MAX as i128)])
                .with_precision_and_scale(DECIMAL128_MAX_PRECISION, 0)?,
        );
        acc.merge_batch(&[Arc::clone(&partial_counts), Arc::clone(&partial_sums)])?;
        acc.merge_batch(&[Arc::clone(&partial_counts), Arc::clone(&partial_sums)])?;

        assert_eq!(acc.evaluate()?, ScalarValue::DurationSecond(Some(i64::MAX)));

        Ok(())
    }

    #[test]
    fn avg_duration_accumulator_retract_sums_beyond_i64() -> Result<()> {
        let input_type = DataType::Duration(TimeUnit::Second);
        let return_type = DataType::Duration(TimeUnit::Second);
        let mut acc = avg_accumulator(&input_type, &return_type)?;

        // The intermediate sum -2 * 2^63 only fits in the i128 accumulator.
        let seed: ArrayRef = Arc::new(DurationSecondArray::from(vec![
            Some(i64::MIN),
            Some(i64::MIN),
        ]));
        acc.update_batch(std::slice::from_ref(&seed))?;
        let leaving: ArrayRef = Arc::new(DurationSecondArray::from(vec![Some(i64::MIN)]));
        acc.retract_batch(std::slice::from_ref(&leaving))?;

        assert_eq!(acc.evaluate()?, ScalarValue::DurationSecond(Some(i64::MIN)));

        Ok(())
    }

    #[test]
    fn avg_duration_groups_accumulator_sums_beyond_i64() -> Result<()> {
        let input_type = DataType::Duration(TimeUnit::Second);
        let return_type = DataType::Duration(TimeUnit::Second);
        let mut acc = avg_groups_accumulator(&input_type, &return_type)?;

        let values: ArrayRef = Arc::new(DurationSecondArray::from(vec![
            Some(i64::MAX),
            Some(i64::MAX),
        ]));
        acc.update_batch(std::slice::from_ref(&values), &[0, 0], None, 1)?;

        let result = acc.evaluate(EmitTo::All)?;
        assert_eq!(
            ScalarValue::try_from_array(result.as_ref(), 0)?,
            ScalarValue::DurationSecond(Some(i64::MAX))
        );

        Ok(())
    }

    /// 106_752 one-day durations overflow an `i64` tick sum, but their average
    /// (one day) is representable.
    #[test]
    fn avg_duration_sums_one_day_over_i64_boundary() -> Result<()> {
        const ONE_DAY_NS: i64 = 86_400_000_000_000;
        const ROWS: usize = 106_752;

        let input_type = DataType::Duration(TimeUnit::Nanosecond);
        let return_type = DataType::Duration(TimeUnit::Nanosecond);
        let mut acc = avg_accumulator(&input_type, &return_type)?;

        let values: ArrayRef =
            Arc::new(DurationNanosecondArray::from(vec![Some(ONE_DAY_NS); ROWS]));
        acc.update_batch(std::slice::from_ref(&values))?;

        assert_eq!(
            acc.evaluate()?,
            ScalarValue::DurationNanosecond(Some(ONE_DAY_NS))
        );

        Ok(())
    }

    #[test]
    fn avg_duration_accumulator_retract_updates_average() -> Result<()> {
        let input_type = DataType::Duration(TimeUnit::Second);
        let return_type = DataType::Duration(TimeUnit::Second);
        let mut acc = avg_accumulator(&input_type, &return_type)?;

        let window: ArrayRef = Arc::new(DurationSecondArray::from(vec![
            Some(10),
            Some(20),
            Some(30),
        ]));
        acc.update_batch(std::slice::from_ref(&window))?;
        let leaving: ArrayRef = Arc::new(DurationSecondArray::from(vec![Some(10)]));
        acc.retract_batch(std::slice::from_ref(&leaving))?;

        // (10 + 20 + 30 - 10) / 2 = 25
        assert_eq!(acc.evaluate()?, ScalarValue::DurationSecond(Some(25)));

        Ok(())
    }

    #[test]
    fn avg_duration_all_null_returns_null() -> Result<()> {
        let input_type = DataType::Duration(TimeUnit::Second);
        let return_type = DataType::Duration(TimeUnit::Second);
        let mut acc = avg_accumulator(&input_type, &return_type)?;

        let values: ArrayRef =
            Arc::new(DurationSecondArray::from(vec![None::<i64>, None, None]));
        acc.update_batch(std::slice::from_ref(&values))?;

        assert_eq!(acc.evaluate()?, ScalarValue::DurationSecond(None));
        Ok(())
    }

    #[test]
    fn avg_duration_ignores_nulls() -> Result<()> {
        let input_type = DataType::Duration(TimeUnit::Second);
        let return_type = DataType::Duration(TimeUnit::Second);
        let mut acc = avg_accumulator(&input_type, &return_type)?;

        // Null slots hold unspecified bits that must not reach the sum.
        let values: ArrayRef = Arc::new(DurationSecondArray::from(vec![
            Some(i64::MAX),
            None,
            Some(i64::MAX),
            None,
        ]));
        acc.update_batch(std::slice::from_ref(&values))?;

        assert_eq!(acc.evaluate()?, ScalarValue::DurationSecond(Some(i64::MAX)));
        Ok(())
    }

    #[test]
    fn avg_duration_matches_naive_sum_with_nulls() -> Result<()> {
        // Values spanning the whole `i64` range with nulls interleaved, so the
        // carry/negative bookkeeping in `duration_sum` sees real inputs.
        let mut state: u64 = 0x1234_5678_9ABC_DEF0;
        let mut next = || {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            state as i64
        };
        // 1024 is a multiple of the 64-value null word, so add an odd tail to
        // also exercise the bitmap remainder.
        let values: Vec<Option<i64>> = (0..1024 + 37)
            .map(|i| if i % 7 == 3 { None } else { Some(next()) })
            .collect();

        let expected_sum: i128 = values.iter().flatten().map(|v| *v as i128).sum();
        let expected_count = values.iter().flatten().count() as i128;
        let expected = (expected_sum / expected_count) as i64;

        let input_type = DataType::Duration(TimeUnit::Nanosecond);
        let return_type = DataType::Duration(TimeUnit::Nanosecond);
        let mut acc = avg_accumulator(&input_type, &return_type)?;
        let array: ArrayRef = Arc::new(DurationNanosecondArray::from(values));
        acc.update_batch(std::slice::from_ref(&array))?;

        assert_eq!(
            acc.evaluate()?,
            ScalarValue::DurationNanosecond(Some(expected))
        );
        Ok(())
    }

    #[test]
    fn avg_duration_sums_across_lane_flushes() -> Result<()> {
        // More values than one flush window (`FLUSH_ROWS`), with nulls, so the
        // lane accumulators are folded mid-batch and the total exceeds `i64`.
        const VALUE: i64 = 86_400_000_000_000;
        let rows = FLUSH_ROWS + 1_237;
        let values: Vec<Option<i64>> = (0..rows)
            .map(|i| if i % 3 == 0 { None } else { Some(VALUE) })
            .collect();

        let expected_sum: i128 = values.iter().flatten().map(|v| *v as i128).sum();
        let expected_count = values.iter().flatten().count() as i128;
        assert!(expected_sum > i64::MAX as i128);
        let expected = (expected_sum / expected_count) as i64;

        let input_type = DataType::Duration(TimeUnit::Nanosecond);
        let return_type = DataType::Duration(TimeUnit::Nanosecond);
        let mut acc = avg_accumulator(&input_type, &return_type)?;
        let array: ArrayRef = Arc::new(DurationNanosecondArray::from(values));
        acc.update_batch(std::slice::from_ref(&array))?;

        assert_eq!(
            acc.evaluate()?,
            ScalarValue::DurationNanosecond(Some(expected))
        );
        Ok(())
    }

    #[test]
    fn avg_duration_state_roundtrip() -> Result<()> {
        let input_type = DataType::Duration(TimeUnit::Second);
        let return_type = DataType::Duration(TimeUnit::Second);
        let mut acc = avg_accumulator(&input_type, &return_type)?;

        let values: ArrayRef =
            Arc::new(DurationSecondArray::from(vec![Some(100), Some(200)]));
        acc.update_batch(std::slice::from_ref(&values))?;

        // state() must emit [UInt64(count), Decimal128(38,0)(sum)]
        let state = acc.state()?;
        assert_eq!(state.len(), 2);
        assert_eq!(state[0], ScalarValue::UInt64(Some(2)));
        assert_eq!(state[1], ScalarValue::Decimal128(Some(300), 38, 0));

        // Deserialize into a fresh accumulator
        let mut acc2 = avg_accumulator(&input_type, &return_type)?;
        let state_arrays: Vec<ArrayRef> = state
            .iter()
            .map(|s| s.to_array())
            .collect::<Result<Vec<_>>>()?;
        acc2.merge_batch(&state_arrays)?;

        assert_eq!(acc2.evaluate()?, ScalarValue::DurationSecond(Some(150)));
        Ok(())
    }

    /// The widened return type must hold the rescaled average at the input's
    /// maximum precision.
    #[test]
    fn avg_widens_output_to_fit_rescaled_average() -> Result<()> {
        let values: ArrayRef = Arc::new(
            Decimal32Array::from(vec![999_999_999]).with_precision_and_scale(9, 0)?,
        );
        let return_type = Avg::new().return_type(&[values.data_type().clone()])?;
        let mut acc = avg_accumulator(values.data_type(), &return_type)?;

        acc.update_batch(&[values])?;
        assert_eq!(
            acc.evaluate()?,
            ScalarValue::Decimal64(Some(9_999_999_990_000), 13, 4)
        );

        Ok(())
    }

    #[test]
    fn avg_groups_size_excludes_accumulator_storage() -> Result<()> {
        let mut accumulator = AvgGroupsAccumulator::<Float64Type, _>::new(
            &DataType::Float64,
            &DataType::Float64,
            |sum, count| Ok(sum / count as f64),
        );

        assert_eq!(accumulator.size(), 0);

        let values = Arc::new(Float64Array::from(vec![Some(2.0), None, Some(4.0)]));
        accumulator.update_batch(&[values], &[0, 1, 2], None, 3)?;

        let expected_size = accumulator.counts.capacity() * size_of::<u64>()
            + accumulator.sums.capacity() * size_of::<f64>()
            + accumulator.null_state.size();
        assert_eq!(accumulator.size(), expected_size);
        assert!(accumulator.size() > 0);

        Ok(())
    }

    #[test]
    fn avg_groups_size_uses_sum_native_type() -> Result<()> {
        let input_type = DataType::Decimal128(26, 0);
        let sum_type = avg_sum_data_type(&input_type);
        let return_type = Avg::new().return_type(std::slice::from_ref(&input_type))?;
        assert_eq!(sum_type, DataType::Decimal256(76, 0));
        assert_eq!(return_type, DataType::Decimal128(30, 4));
        let mut accumulator = AvgGroupsAccumulator::<
            Decimal128Type,
            _,
            Decimal256Type,
            Decimal128Type,
        >::new(&sum_type, &return_type, |_, _| Ok(0_i128));

        let values = Arc::new(
            Decimal128Array::from(vec![Some(2), None, Some(4)])
                .with_precision_and_scale(26, 0)?,
        );
        accumulator.update_batch(&[values], &[0, 1, 2], None, 3)?;

        let expected_size = accumulator.counts.capacity() * size_of::<u64>()
            + accumulator.sums.capacity() * size_of::<i256>()
            + accumulator.null_state.size();
        assert_eq!(accumulator.size(), expected_size);

        Ok(())
    }

    #[test]
    fn average_groups_preserving_reads() -> Result<()> {
        let mut accumulator = AvgGroupsAccumulator::<Float64Type, _>::new(
            &DataType::Float64,
            &DataType::Float64,
            |sum, count| Ok(sum / count as f64),
        );
        let values = Arc::new(Float64Array::from(vec![
            Some(2.0),
            Some(4.0),
            None,
            Some(8.0),
        ]));
        accumulator.update_batch(&[values], &[0, 0, 1, 2], None, 4)?;

        let selection = GroupSelection::try_from_indices(&[2, 0, 3, 2], 4)?;
        let expected = Float64Array::from(vec![Some(8.0), Some(3.0), None, Some(8.0)]);
        for _ in 0..2 {
            assert_eq!(
                accumulator
                    .evaluate_preserving(selection)?
                    .as_primitive::<Float64Type>(),
                &expected
            );
        }

        let state = accumulator.state_preserving(selection)?;
        assert_eq!(
            state[0].as_primitive::<UInt64Type>(),
            &UInt64Array::from(vec![Some(1), Some(2), None, Some(1)])
        );
        assert_eq!(
            state[1].as_primitive::<Float64Type>(),
            &Float64Array::from(vec![Some(8.0), Some(6.0), None, Some(8.0)])
        );

        let values = Arc::new(Float64Array::from(vec![10.0, 6.0]));
        accumulator.update_batch(&[values], &[1, 3], None, 4)?;
        let expected =
            Float64Array::from(vec![Some(3.0), Some(10.0), Some(8.0), Some(6.0)]);
        assert_eq!(
            accumulator
                .evaluate_preserving(GroupSelection::all(4))?
                .as_primitive::<Float64Type>(),
            &expected
        );
        Ok(())
    }
}
