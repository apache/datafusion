// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use arrow::array::ArrowNativeTypeOp;
use arrow::compute::{DecimalCast, rescale_decimal};
use arrow::datatypes::{
    DataType, Decimal32Type, Decimal64Type, Decimal128Type, Decimal256Type, DecimalType,
};
use arrow_buffer::ArrowNativeType;
use datafusion_common::ScalarValue;
use datafusion_expr::Expr;
use datafusion_expr::preimage::PreimageResult;
use datafusion_expr::simplify::SimplifyContext;
use datafusion_expr_common::interval_arithmetic::Interval;
use num_traits::{CheckedAdd, Float, One};

/// Which function the preimage is computed for.
#[derive(Clone, Copy)]
pub(super) enum Rounding {
    Floor,
    Ceil,
    Round,
}

/// [`Float`] with the IEEE 754 `next_up`, which `num_traits` does not provide.
///
/// `datafusion_common::rounding::next_up` is not a substitute: it maps `-0.0` to
/// `+0.0`, so the range for `ceil(x) = -0.0` would exclude both zeros.
trait FloatNextUp: Float {
    fn next_up(self) -> Self;
}

impl FloatNextUp for f64 {
    fn next_up(self) -> Self {
        f64::next_up(self)
    }
}

impl FloatNextUp for f32 {
    fn next_up(self) -> Self {
        f32::next_up(self)
    }
}

// ============ Macro for preimage bounds ============
/// Generates the code to call the appropriate bounds function and wrap results.
macro_rules! preimage_bounds {
    // Float types: call float_preimage_bounds and wrap in ScalarValue
    (float: $rounding:expr, $variant:ident, $value:expr) => {
        float_preimage_bounds($rounding, $value).map(|(lo, hi)| {
            (
                ScalarValue::$variant(Some(lo)),
                ScalarValue::$variant(Some(hi)),
            )
        })
    };

    // Integer types: call int_preimage_bounds and wrap in ScalarValue
    (int: $variant:ident, $value:expr) => {
        int_preimage_bounds($value).map(|(lo, hi)| {
            (
                ScalarValue::$variant(Some(lo)),
                ScalarValue::$variant(Some(hi)),
            )
        })
    };

    // Decimal types: call decimal_preimage_bounds with literal's precision/scale and
    // wrap in ScalarValue in the argument's precision and scale
    (decimal: $rounding:expr, $variant:ident, $decimal_type:ty, $value:expr, $lit_precision:expr, $lit_scale:expr, $arg_precision:expr, $arg_scale:expr) => {
        decimal_preimage_bounds::<$decimal_type>(
            $rounding,
            $value,
            $lit_precision,
            $lit_scale,
            $arg_precision,
            $arg_scale,
        )
        .map(|(lo, hi)| {
            (
                ScalarValue::$variant(Some(lo), $arg_precision, $arg_scale),
                ScalarValue::$variant(Some(hi), $arg_precision, $arg_scale),
            )
        })
    };
}

/// Compute the preimage for floor, ceil and round functions.
///
/// For `floor(x) = N`, the preimage is `x >= N AND x < N + 1`
/// because floor(x) = N for all x in [N, N+1).
///
/// For `ceil(x) = N`, the preimage is (N - 1, N], expressed as the half-open
/// interval [next_up(N - 1), next_up(N)) required by the preimage API, where
/// `next_up` is the next value representable in the argument's type.
///
/// For `round(x) = N`, the bounds are the ties `N - 0.5` and `N + 0.5`, and ties
/// round away from zero. A positive tie rounds up, so it belongs to the range
/// above it, as in any half-open interval. A negative tie rounds down, so it
/// belongs to the range below it, and the bound becomes `next_up` of the tie.
///
/// This enables predicate pushdown optimizations, transforming:
/// `floor(col) = 100` into `col >= 100 AND col < 101`, and on `DECIMAL(10,2)`
/// `ceil(col) = 100` into `col >= 99.01 AND col < 100.01` and
/// `round(col) = -5` into `col >= -5.49 AND col < -4.49`
pub(super) fn preimage(
    rounding: Rounding,
    args: &[Expr],
    lit_expr: &Expr,
    info: &SimplifyContext,
) -> datafusion_common::Result<PreimageResult> {
    // floor/ceil take exactly one argument, and round does not call this with `decimal_places`.
    debug_assert!(args.len() == 1, "expected exactly one argument");

    let arg = args[0].clone();

    // Extract the literal value being compared to
    let Expr::Literal(lit_value, _) = lit_expr else {
        return Ok(PreimageResult::None);
    };

    // Compute lower and upper bounds using helper functions
    let Some((lower, upper)) = (match lit_value {
        // The bounds are computed in the literal's type, so the argument must have
        // the same type, which is not guaranteed before type coercion.
        ScalarValue::Float64(_) | ScalarValue::Float32(_)
            if info.get_data_type(&arg).ok() != Some(lit_value.data_type()) =>
        {
            None
        }

        // Floating-point types
        ScalarValue::Float64(Some(n)) => preimage_bounds!(float: rounding, Float64, *n),
        ScalarValue::Float32(Some(n)) => preimage_bounds!(float: rounding, Float32, *n),

        // `[n, n + 1)` is only the ceil or round preimage if the argument is an integer too,
        // which an integer literal does not guarantee before type coercion.
        ScalarValue::Int8(_)
        | ScalarValue::Int16(_)
        | ScalarValue::Int32(_)
        | ScalarValue::Int64(_)
            if matches!(rounding, Rounding::Ceil | Rounding::Round) =>
        {
            None
        }

        // Integer types (not reachable from SQL/SLT: floor()/ceil() only accept Float64/Float32/Decimal,
        // so the RHS literal is always coerced to one of those before preimage runs; kept for
        // programmatic use and unit tests)
        ScalarValue::Int8(Some(n)) => preimage_bounds!(int: Int8, *n),
        ScalarValue::Int16(Some(n)) => preimage_bounds!(int: Int16, *n),
        ScalarValue::Int32(Some(n)) => preimage_bounds!(int: Int32, *n),
        ScalarValue::Int64(Some(n)) => preimage_bounds!(int: Int64, *n),

        // Decimal types
        // DECIMAL(precision, scale) where precision ≤ 38 -> Decimal128(precision, scale)
        // DECIMAL(precision, scale) where precision > 38 -> Decimal256(precision, scale)
        // Decimal32 and Decimal64 are unreachable from SQL/SLT.
        //
        // Since floor()/ceil()/round() do not preserve argument's scale, the preimage bounds
        // must be expressed in `arg`'s own (precision, scale), not the literal's
        // Arg type resolution failure won't fail the query
        ScalarValue::Decimal32(Some(n), lit_precision, lit_scale) => {
            let Ok(DataType::Decimal32(arg_precision, arg_scale)) =
                info.get_data_type(&arg)
            else {
                return Ok(PreimageResult::None);
            };
            preimage_bounds!(decimal: rounding, Decimal32, Decimal32Type, *n, *lit_precision, *lit_scale, arg_precision, arg_scale)
        }
        ScalarValue::Decimal64(Some(n), lit_precision, lit_scale) => {
            let Ok(DataType::Decimal64(arg_precision, arg_scale)) =
                info.get_data_type(&arg)
            else {
                return Ok(PreimageResult::None);
            };
            preimage_bounds!(decimal: rounding, Decimal64, Decimal64Type, *n, *lit_precision, *lit_scale, arg_precision, arg_scale)
        }
        ScalarValue::Decimal128(Some(n), lit_precision, lit_scale) => {
            let Ok(DataType::Decimal128(arg_precision, arg_scale)) =
                info.get_data_type(&arg)
            else {
                return Ok(PreimageResult::None);
            };
            preimage_bounds!(decimal: rounding, Decimal128, Decimal128Type, *n, *lit_precision, *lit_scale, arg_precision, arg_scale)
        }
        ScalarValue::Decimal256(Some(n), lit_precision, lit_scale) => {
            let Ok(DataType::Decimal256(arg_precision, arg_scale)) =
                info.get_data_type(&arg)
            else {
                return Ok(PreimageResult::None);
            };
            preimage_bounds!(decimal: rounding, Decimal256, Decimal256Type, *n, *lit_precision, *lit_scale, arg_precision, arg_scale)
        }

        // Unsupported types
        _ => None,
    }) else {
        return Ok(PreimageResult::None);
    };

    Ok(PreimageResult::Range {
        expr: arg,
        interval: Box::new(Interval::try_new(lower, upper)?),
    })
}

// ============ Helper functions for preimage bounds ============

/// Compute preimage bounds for floor, ceil and round functions on floating-point types.
/// For floor(x) = n, the preimage is [n, n+1).
/// For ceil(x) = n, the preimage is (n - 1, n], expressed as the half-open
/// interval [next_up(n - 1), next_up(n)) required by the preimage API.
/// For round(x) = n, the preimage is [n - 0.5, n + 0.5) with `next_up` applied to
/// each negative bound, see [`preimage`].
/// Returns None if:
/// - The value is non-finite (infinity, NaN)
/// - The value is not an integer (all three functions return integers, so floor(x) = 1.3 has no solution)
/// - Adding 1 (floor) or subtracting 1 (ceil) would lose precision at extreme values
/// - n - 0.5 or n + 0.5 (round) is not exactly representable
fn float_preimage_bounds<F: FloatNextUp>(rounding: Rounding, n: F) -> Option<(F, F)> {
    let one = F::one();
    // Check for non-finite values (infinity, NaN)
    if !n.is_finite() {
        return None;
    }
    // All three functions return an integer, so if n has a fractional part, there's no solution
    if n.fract() != F::zero() {
        return None;
    }
    // Check for precision loss at extreme values
    match rounding {
        Rounding::Floor => {
            if n + one <= n {
                return None;
            }
            Some((n, n + one))
        }
        Rounding::Ceil => {
            if n - one >= n {
                return None;
            }
            Some(((n - one).next_up(), n.next_up()))
        }
        Rounding::Round => {
            let half = F::from(0.5)?;
            let lower = n - half;
            let upper = n + half;
            // Comparing against n is not enough: for n = 2^52 + 1, n + 0.5 rounds to n + 1
            if upper - n != half || n - lower != half {
                return None;
            }
            let lower = if lower < F::zero() {
                lower.next_up()
            } else {
                lower
            };
            let upper = if upper < F::zero() {
                upper.next_up()
            } else {
                upper
            };
            Some((lower, upper))
        }
    }
}

/// Compute preimage bounds for floor function on integer types.
/// For floor(x) = n, the preimage is [n, n+1).
/// Returns None if adding 1 would overflow.
fn int_preimage_bounds<I: CheckedAdd + One + Copy>(n: I) -> Option<(I, I)> {
    let upper = n.checked_add(&I::one())?;
    Some((n, upper))
}

/// Compute preimage bounds for floor, ceil and round functions on decimal types.
/// Argument and literal have different precision and scales.
///
/// For floor(x) = n, the preimage is [n, n+1) in the argument's own scale.
/// For ceil(x) = n, the preimage is (n - 1, n] in the argument's own scale,
/// expressed as the half-open interval [n - 1 + ε, n + ε) where ε is the
/// smallest step at that scale (a raw value of 1).
/// For round(x) = n, the preimage is [n - 0.5, n + 0.5) in the argument's own
/// scale, with ε added to each negative bound, see [`preimage`].
/// Returns None if:
/// - The literal has a fractional part at its own scale
/// - Rescaling to the argument's scale, or computing either bound, would overflow
fn decimal_preimage_bounds<D: DecimalType>(
    rounding: Rounding,
    lit_value: D::Native,
    lit_precision: u8,
    lit_scale: i8,
    arg_precision: u8,
    arg_scale: i8,
) -> Option<(D::Native, D::Native)>
where
    D::Native: DecimalCast + ArrowNativeTypeOp + std::ops::Rem<Output = D::Native>,
{
    let (base, one_scaled) = decimal_preimage_base::<D>(
        lit_value,
        lit_precision,
        lit_scale,
        arg_precision,
        arg_scale,
    )?;

    // Before preimage stage, the internal i128/i256(value) is validated based on the precision and scale.
    // MAX_DECIMAL128_FOR_EACH_PRECISION and MAX_DECIMAL256_FOR_EACH_PRECISION are used to validate the internal i128/i256.
    // Any invalid i128/i256 will not reach here.
    // Therefore, these checked operations will always succeed if tested via SQL/SLT path.
    match rounding {
        Rounding::Floor => {
            // Compute upper bound using checked addition
            let upper = base.add_checked(one_scaled).ok()?;
            Some((base, upper))
        }
        Rounding::Ceil => {
            let lower = base
                .sub_checked(one_scaled)
                .ok()?
                .add_checked(D::Native::ONE)
                .ok()?;
            let upper = base.add_checked(D::Native::ONE).ok()?;

            Some((lower, upper))
        }
        Rounding::Round => {
            let half = one_scaled.div_wrapping(D::Native::from_usize(2)?);
            if half.is_zero() {
                // At scale 0 every value is an integer, so round(x) = x
                return Some((base, base.add_checked(D::Native::ONE).ok()?));
            }
            let lower = base.sub_checked(half).ok()?;
            let upper = base.add_checked(half).ok()?;
            let lower = if lower < D::Native::ZERO {
                lower.add_checked(D::Native::ONE).ok()?
            } else {
                lower
            };
            let upper = if upper < D::Native::ZERO {
                upper.add_checked(D::Native::ONE).ok()?
            } else {
                upper
            };
            Some((lower, upper))
        }
    }
}

/// Shared first step of the floor/ceil/round preimage on decimal types, whose
/// argument and literal may have different precision and scale.
///
/// Returns `(base, one)`: the literal and the value `1`, both as raw values at
/// the argument's own scale. Callers build their bounds from these.
///
/// Returns None if:
/// - The literal has a fractional part at its own scale
/// - Rescaling the literal or `1` to the argument's scale would overflow
/// - `1` is not representable at the argument's scale
fn decimal_preimage_base<D: DecimalType>(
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

#[cfg(test)]
pub(super) mod test_utils {
    use std::sync::Arc;

    use super::*;
    use arrow::datatypes::{Field, Schema};
    use datafusion_common::DFSchema;
    use datafusion_expr::{ScalarUDFImpl, col};

    /// Build a `SimplifyContext` with real schema
    pub(in crate::math) fn simplify_context_for(arg_type: DataType) -> SimplifyContext {
        let schema =
            DFSchema::try_from(Schema::new(vec![Field::new("x", arg_type, true)]))
                .expect("valid single-column schema");
        SimplifyContext::builder()
            .with_schema(Arc::new(schema))
            .build()
    }

    /// Helper to test valid preimage cases that should return a Range, where the
    /// argument's own type is `arg_type` (which may differ from the literal's).
    pub(in crate::math) fn assert_preimage_range_with_arg_type(
        udf: &impl ScalarUDFImpl,
        input: ScalarValue,
        arg_type: DataType,
        expected_lower: ScalarValue,
        expected_upper: ScalarValue,
    ) {
        let args = vec![col("x")];
        let lit_expr = Expr::Literal(input.clone(), None);
        let info = simplify_context_for(arg_type);

        let result = udf.preimage(&args, &lit_expr, &info).unwrap();

        match result {
            PreimageResult::Range { expr, interval } => {
                assert_eq!(expr, col("x"));
                assert_eq!(interval.lower().clone(), expected_lower);
                assert_eq!(interval.upper().clone(), expected_upper);
            }
            PreimageResult::None => {
                panic!("Expected Range, got None for input {input:?}")
            }
        }
    }

    /// Helper to test valid preimage cases that should return a Range
    pub(in crate::math) fn assert_preimage_range(
        udf: &impl ScalarUDFImpl,
        input: ScalarValue,
        expected_lower: ScalarValue,
        expected_upper: ScalarValue,
    ) {
        assert_preimage_range_with_arg_type(
            udf,
            input.clone(),
            input.data_type(),
            expected_lower,
            expected_upper,
        );
    }

    /// Helper to test cases that should return None, where the argument's own
    /// type is `arg_type`.
    pub(in crate::math) fn assert_preimage_none_with_arg_type(
        udf: &impl ScalarUDFImpl,
        input: ScalarValue,
        arg_type: DataType,
    ) {
        let args = vec![col("x")];
        let lit_expr = Expr::Literal(input.clone(), None);
        let info = simplify_context_for(arg_type);

        let result = udf.preimage(&args, &lit_expr, &info).unwrap();
        assert!(
            matches!(result, PreimageResult::None),
            "Expected None for input {input:?}"
        );
    }

    /// Helper to test cases that should return None
    pub(in crate::math) fn assert_preimage_none(
        udf: &impl ScalarUDFImpl,
        input: ScalarValue,
    ) {
        assert_preimage_none_with_arg_type(udf, input.clone(), input.data_type());
    }
}
