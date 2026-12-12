// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray, PrimitiveArray};
use arrow::compute::{DecimalCast, rescale_decimal};
use arrow::datatypes::{
    ArrowNativeTypeOp, DECIMAL32_MAX_PRECISION, DECIMAL64_MAX_PRECISION,
    DECIMAL128_MAX_PRECISION, DECIMAL256_MAX_PRECISION, DataType, DecimalType,
};
use arrow::error::ArrowError;
use arrow_buffer::ArrowNativeType;
use datafusion_common::{DataFusionError, Result};

pub(super) fn apply_decimal_op<T, F>(
    array: &ArrayRef,
    precision: u8,
    scale: i8,
    output_scale: i8,
    fn_name: &str,
    op: F,
) -> Result<ArrayRef>
where
    T: DecimalType,
    T::Native: ArrowNativeType + ArrowNativeTypeOp,
    F: Fn(T::Native, T::Native) -> T::Native,
{
    if scale <= 0 {
        return Ok(Arc::clone(array));
    }

    let factor = decimal_scale_factor::<T>(scale, fn_name)?;
    let decimal = array.as_primitive::<T>();
    let data_type = T::TYPE_CONSTRUCTOR(precision, output_scale);

    let result: PrimitiveArray<T> = decimal.try_unary(|value| {
        let new_value = op(value, factor);
        T::validate_decimal_precision(new_value, precision, output_scale).map_err(
            |_| {
                ArrowError::ComputeError(format!(
                    "Decimal overflow while applying {fn_name}"
                ))
            },
        )?;
        Ok::<_, ArrowError>(new_value)
    })?;

    let result = result.with_data_type(data_type);

    Ok(Arc::new(result))
}

fn decimal_scale_factor<T>(scale: i8, fn_name: &str) -> Result<T::Native>
where
    T: DecimalType,
    T::Native: ArrowNativeType + ArrowNativeTypeOp,
{
    let base = <T::Native as ArrowNativeType>::from_usize(10).ok_or_else(|| {
        DataFusionError::Execution(format!(
            "Cannot get 10_{} from usize: {:?}",
            std::any::type_name::<T::Native>(),
            10_usize
        ))
    })?;

    base.pow_checked(scale as u32).map_err(|_| {
        DataFusionError::Execution(format!("Decimal overflow while applying {fn_name}"))
    })
}

/// Compute the return precision for floor/ceil result to accommodate the result
pub(super) fn decimal_floor_ceil_precision(
    precision: u8,
    scale: i8,
    max_precision: u8,
) -> u8 {
    ((precision as i64) - (scale as i64) + 1).clamp(1, max_precision as i64) as u8
}

pub(super) fn decimal_floor_ceil_return_type(arg_type: &DataType) -> DataType {
    match arg_type {
        DataType::Null => DataType::Float64,
        DataType::Decimal32(precision, scale) if *scale > 0 => DataType::Decimal32(
            decimal_floor_ceil_precision(*precision, *scale, DECIMAL32_MAX_PRECISION),
            0,
        ),
        DataType::Decimal64(precision, scale) if *scale > 0 => DataType::Decimal64(
            decimal_floor_ceil_precision(*precision, *scale, DECIMAL64_MAX_PRECISION),
            0,
        ),
        DataType::Decimal128(precision, scale) if *scale > 0 => DataType::Decimal128(
            decimal_floor_ceil_precision(*precision, *scale, DECIMAL128_MAX_PRECISION),
            0,
        ),
        DataType::Decimal256(precision, scale) if *scale > 0 => DataType::Decimal256(
            decimal_floor_ceil_precision(*precision, *scale, DECIMAL256_MAX_PRECISION),
            0,
        ),
        other => other.clone(),
    }
}

/// Computes `ceil(value / factor)` as an integer at scale 0,
/// avoiding overflow with carrying to next decimal points (999 -> 1000)
pub(super) fn ceil_decimal_value<T>(value: T, factor: T) -> T
where
    T: ArrowNativeTypeOp + std::ops::Rem<Output = T>,
{
    let quotient = value.div_wrapping(factor);
    let remainder = value % factor;

    if remainder != T::ZERO && value > T::ZERO {
        quotient.add_wrapping(T::ONE)
    } else {
        quotient
    }
}

/// Computes `floor(value / factor)` as an integer at scale 0,
/// avoiding overflow with carrying to next decimal points (-999 -> -1000)
pub(super) fn floor_decimal_value<T>(value: T, factor: T) -> T
where
    T: ArrowNativeTypeOp + std::ops::Rem<Output = T>,
{
    let quotient = value.div_wrapping(factor);
    let remainder = value % factor;

    if remainder != T::ZERO && value < T::ZERO {
        quotient.sub_wrapping(T::ONE)
    } else {
        quotient
    }
}

/// Shared first step of the floor/ceil preimage on decimal types, whose
/// argument and literal may have different precision and scale.
///
/// Returns `(base, one)`: the literal and the value `1`, both as raw values at
/// the argument's own scale. Callers build their bounds from these.
///
/// Returns None if:
/// - The literal has a fractional part at its own scale
/// - Rescaling the literal or `1` to the argument's scale would overflow
/// - `1` is not representable at the argument's scale
pub(super) fn decimal_preimage_base<D: DecimalType>(
    lit_value: D::Native,
    lit_precision: u8,
    lit_scale: i8,
    arg_precision: u8,
    arg_scale: i8,
) -> Option<(D::Native, D::Native)>
where
    D::Native: DecimalCast + ArrowNativeTypeOp + std::ops::Rem<Output = D::Native>,
{
    if lit_scale > 0 {
        let lit_factor: D::Native =
            rescale_decimal::<D, D>(D::Native::ONE, 1, 0, lit_precision, lit_scale)?;
        if lit_value % lit_factor != D::Native::ZERO {
            // The literal has a fractional part at its own scale
            return None;
        }
    }

    // Rescale the literal's (integer) value into the argument's own scale.
    let base: D::Native = rescale_decimal::<D, D>(
        lit_value,
        lit_precision,
        lit_scale,
        arg_precision,
        arg_scale,
    )?;

    // Use rescale_decimal to compute "1" at the argument's scale (avoids manual pow)
    let one_scaled: D::Native = rescale_decimal::<D, D>(
        D::Native::ONE, // value = 1
        1,              // input_precision = 1
        0,              // input_scale = 0 (integer)
        arg_precision,  // output_precision
        arg_scale,      // output_scale
    )?;

    if one_scaled.is_zero() {
        // Avoid building zero-scale empty interval
        return None;
    }
    Some((base, one_scaled))
}
