// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::sync::Arc;

use arrow::array::{ArrayRef, ArrowNativeTypeOp, AsArray};
use arrow::compute::DecimalCast;
use arrow::datatypes::{
    DECIMAL32_MAX_PRECISION, DECIMAL64_MAX_PRECISION, DECIMAL128_MAX_PRECISION,
    DECIMAL256_MAX_PRECISION, DataType, Decimal32Type, Decimal64Type, Decimal128Type,
    Decimal256Type, DecimalType, Float32Type, Float64Type,
};
use datafusion_common::rounding::{FloatBits, next_up};
use datafusion_common::{Result, ScalarValue, exec_err};
use datafusion_expr::interval_arithmetic::Interval;
use datafusion_expr::preimage::PreimageResult;
use datafusion_expr::simplify::SimplifyContext;
use datafusion_expr::sort_properties::{ExprProperties, SortProperties};
use datafusion_expr::{
    Coercion, ColumnarValue, Documentation, Expr, ScalarFunctionArgs, ScalarUDFImpl,
    Signature, TypeSignature, TypeSignatureClass, Volatility,
};
use datafusion_macros::user_doc;
use num_traits::Float;

use super::decimal::{
    apply_decimal_op, ceil_decimal_value, decimal_floor_ceil_precision,
    decimal_floor_ceil_return_type, decimal_preimage_base,
};

#[user_doc(
    doc_section(label = "Math Functions"),
    description = "Returns the nearest integer greater than or equal to a number.",
    syntax_example = "ceil(numeric_expression)",
    standard_argument(name = "numeric_expression", prefix = "Numeric"),
    sql_example = r#"```sql
> SELECT ceil(3.14);
+------------+
| ceil(3.14) |
+------------+
| 4.0        |
+------------+
```"#
)]
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct CeilFunc {
    signature: Signature,
}

impl Default for CeilFunc {
    fn default() -> Self {
        Self::new()
    }
}

impl CeilFunc {
    pub fn new() -> Self {
        let decimal_sig = Coercion::new_exact(TypeSignatureClass::Decimal);
        Self {
            signature: Signature::one_of(
                vec![
                    TypeSignature::Coercible(vec![decimal_sig]),
                    TypeSignature::Uniform(1, vec![DataType::Float64, DataType::Float32]),
                ],
                Volatility::Immutable,
            ),
        }
    }
}

/// Generates the code to call the appropriate bounds function and wrap results.
macro_rules! preimage_bounds {
    (float: $variant:ident, $value:expr) => {
        float_preimage_bounds($value).map(|(lo, hi)| {
            (
                ScalarValue::$variant(Some(lo)),
                ScalarValue::$variant(Some(hi)),
            )
        })
    };

    (decimal: $variant:ident, $decimal_type:ty, $value:expr, $lit_precision:expr, $lit_scale:expr, $arg_precision:expr, $arg_scale:expr) => {
        decimal_preimage_bounds::<$decimal_type>(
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

impl ScalarUDFImpl for CeilFunc {
    fn name(&self) -> &str {
        "ceil"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        Ok(decimal_floor_ceil_return_type(&arg_types[0]))
    }

    fn is_strict(&self) -> bool {
        true
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arg = &args.args[0];

        // Scalar fast path for float types - avoid array conversion overhead entirely
        if let ColumnarValue::Scalar(scalar) = arg {
            match scalar {
                ScalarValue::Float64(v) => {
                    return Ok(ColumnarValue::Scalar(ScalarValue::Float64(
                        v.map(f64::ceil),
                    )));
                }
                ScalarValue::Float32(v) => {
                    return Ok(ColumnarValue::Scalar(ScalarValue::Float32(
                        v.map(f32::ceil),
                    )));
                }
                ScalarValue::Null => {
                    return Ok(ColumnarValue::Scalar(ScalarValue::Float64(None)));
                }
                // For decimals: convert to array of size 1, process, then extract scalar
                // This ensures we don't expand the array while reusing overflow validation
                _ => {}
            }
        }

        // Track if input was a scalar to convert back at the end
        let is_scalar = matches!(arg, ColumnarValue::Scalar(_));

        // Array path (also handles decimal scalars converted to size-1 arrays)
        let value = if is_scalar {
            arg.to_array(1)?
        } else {
            arg.to_array(args.number_rows)?
        };

        let result: ArrayRef = match value.data_type() {
            DataType::Float64 => Arc::new(
                value
                    .as_primitive::<Float64Type>()
                    .unary::<_, Float64Type>(f64::ceil),
            ),
            DataType::Float32 => Arc::new(
                value
                    .as_primitive::<Float32Type>()
                    .unary::<_, Float32Type>(f32::ceil),
            ),
            DataType::Null => {
                return Ok(ColumnarValue::Scalar(ScalarValue::Float64(None)));
            }
            DataType::Decimal32(precision, scale) => {
                apply_decimal_op::<Decimal32Type, _>(
                    &value,
                    decimal_floor_ceil_precision(
                        *precision,
                        *scale,
                        DECIMAL32_MAX_PRECISION,
                    ),
                    *scale,
                    0,
                    self.name(),
                    ceil_decimal_value,
                )?
            }
            DataType::Decimal64(precision, scale) => {
                apply_decimal_op::<Decimal64Type, _>(
                    &value,
                    decimal_floor_ceil_precision(
                        *precision,
                        *scale,
                        DECIMAL64_MAX_PRECISION,
                    ),
                    *scale,
                    0,
                    self.name(),
                    ceil_decimal_value,
                )?
            }
            DataType::Decimal128(precision, scale) => {
                apply_decimal_op::<Decimal128Type, _>(
                    &value,
                    decimal_floor_ceil_precision(
                        *precision,
                        *scale,
                        DECIMAL128_MAX_PRECISION,
                    ),
                    *scale,
                    0,
                    self.name(),
                    ceil_decimal_value,
                )?
            }
            DataType::Decimal256(precision, scale) => {
                apply_decimal_op::<Decimal256Type, _>(
                    &value,
                    decimal_floor_ceil_precision(
                        *precision,
                        *scale,
                        DECIMAL256_MAX_PRECISION,
                    ),
                    *scale,
                    0,
                    self.name(),
                    ceil_decimal_value,
                )?
            }
            other => {
                return exec_err!(
                    "Unsupported data type {other:?} for function {}",
                    self.name()
                );
            }
        };

        // If input was a scalar, convert result back to scalar
        if is_scalar {
            ScalarValue::try_from_array(&result, 0).map(ColumnarValue::Scalar)
        } else {
            Ok(ColumnarValue::Array(result))
        }
    }

    fn output_ordering(&self, input: &[ExprProperties]) -> Result<SortProperties> {
        Ok(input[0].sort_properties)
    }

    fn evaluate_bounds(&self, inputs: &[&Interval]) -> Result<Interval> {
        let data_type = decimal_floor_ceil_return_type(&inputs[0].data_type());
        Interval::make_unbounded(&data_type)
    }

    fn preimage(
        &self,
        args: &[Expr],
        lit_expr: &Expr,
        info: &SimplifyContext,
    ) -> Result<PreimageResult> {
        debug_assert!(args.len() == 1, "ceil() takes exactly one argument");

        let arg = args[0].clone();

        let Expr::Literal(lit_value, _) = lit_expr else {
            return Ok(PreimageResult::None);
        };

        let Some((lower, upper)) = (match lit_value {
            ScalarValue::Float64(Some(n)) => preimage_bounds!(float: Float64, *n),
            ScalarValue::Float32(Some(n)) => preimage_bounds!(float: Float32, *n),
            // Decimal32 and Decimal64 are unreachable from SQL/SLT.
            //
            // Since ceil() does not preserve argument's scale, the preimage bounds
            // must be expressed in `arg`'s own (precision, scale), not the literal's
            // Arg type resolution failure won't fail the query
            ScalarValue::Decimal32(Some(n), lit_precision, lit_scale) => {
                let Ok(DataType::Decimal32(arg_precision, arg_scale)) =
                    info.get_data_type(&arg)
                else {
                    return Ok(PreimageResult::None);
                };
                preimage_bounds!(decimal: Decimal32, Decimal32Type, *n, *lit_precision, *lit_scale, arg_precision, arg_scale)
            }
            ScalarValue::Decimal64(Some(n), lit_precision, lit_scale) => {
                let Ok(DataType::Decimal64(arg_precision, arg_scale)) =
                    info.get_data_type(&arg)
                else {
                    return Ok(PreimageResult::None);
                };
                preimage_bounds!(decimal: Decimal64, Decimal64Type, *n, *lit_precision, *lit_scale, arg_precision, arg_scale)
            }
            ScalarValue::Decimal128(Some(n), lit_precision, lit_scale) => {
                let Ok(DataType::Decimal128(arg_precision, arg_scale)) =
                    info.get_data_type(&arg)
                else {
                    return Ok(PreimageResult::None);
                };
                preimage_bounds!(decimal: Decimal128, Decimal128Type, *n, *lit_precision, *lit_scale, arg_precision, arg_scale)
            }
            ScalarValue::Decimal256(Some(n), lit_precision, lit_scale) => {
                let Ok(DataType::Decimal256(arg_precision, arg_scale)) =
                    info.get_data_type(&arg)
                else {
                    return Ok(PreimageResult::None);
                };
                preimage_bounds!(decimal: Decimal256, Decimal256Type, *n, *lit_precision, *lit_scale, arg_precision, arg_scale)
            }
            _ => None,
        }) else {
            return Ok(PreimageResult::None);
        };

        Ok(PreimageResult::Range {
            expr: arg,
            interval: Box::new(Interval::try_new(lower, upper)?),
        })
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.doc()
    }
}

/// Compute preimage bounds for ceil function on floating-point types.
/// For ceil(x) = n, the preimage is (n - 1, n], expressed as the half-open
/// interval [next_up(n - 1), next_up(n)) required by the preimage API.
/// Returns None if:
/// - The value is non-finite (infinity, NaN)
/// - The value is not an integer (ceil always returns integers, so ceil(x) = 1.3 has no solution)
/// - Subtracting 1 would lose precision at extreme values
fn float_preimage_bounds<F: Float + FloatBits>(n: F) -> Option<(F, F)> {
    let one = F::one();
    if !n.is_finite() {
        return None;
    }
    if n.fract() != F::zero() {
        return None;
    }
    // -0.0 == 0.0 under SQL comparison, but next_up(-0.0) is +0.0, which
    // would make the upper bound exclude both zeros.
    let n = if n == F::zero() { F::zero() } else { n };
    if n - one >= n {
        return None;
    }
    Some((next_up(n - one), next_up(n)))
}

/// Compute preimage bounds for ceil function on decimal types.
/// Argument and literal have different precision and scales.
///
/// For ceil(x) = n, the preimage is (n - 1, n] in the argument's own scale,
/// expressed as the half-open interval [n - 1 + ε, n + ε) where ε is the
/// smallest step at that scale (a raw value of 1).
/// Returns None if:
/// - The literal has a fractional part at its own scale
/// - Rescaling to the argument's scale, or computing either bound, would overflow
fn decimal_preimage_bounds<D: DecimalType>(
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
    let lower = base
        .sub_checked(one_scaled)
        .ok()?
        .add_checked(D::Native::ONE)
        .ok()?;
    let upper = base.add_checked(D::Native::ONE).ok()?;

    Some((lower, upper))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use crate::math::ceil::CeilFunc;
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow_buffer::i256;
    use datafusion_common::config::ConfigOptions;
    use datafusion_common::{DFSchema, ScalarValue};
    use datafusion_expr::preimage::PreimageResult;
    use datafusion_expr::simplify::SimplifyContext;
    use datafusion_expr::{
        ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, col,
    };

    /// Build a `SimplifyContext` with real schema
    fn simplify_context_for(arg_type: DataType) -> SimplifyContext {
        let schema =
            DFSchema::try_from(Schema::new(vec![Field::new("x", arg_type, true)]))
                .expect("valid single-column schema");
        SimplifyContext::builder()
            .with_schema(Arc::new(schema))
            .build()
    }

    /// Helper to test valid preimage cases that should return a Range, where the
    /// argument's own type is `arg_type` (which may differ from the literal's).
    fn assert_preimage_range_with_arg_type(
        input: ScalarValue,
        arg_type: DataType,
        expected_lower: ScalarValue,
        expected_upper: ScalarValue,
    ) {
        let ceil_func = CeilFunc::new();
        let args = vec![col("x")];
        let lit_expr = Expr::Literal(input.clone(), None);
        let info = simplify_context_for(arg_type);

        let result = ceil_func.preimage(&args, &lit_expr, &info).unwrap();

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
    fn assert_preimage_range(
        input: ScalarValue,
        expected_lower: ScalarValue,
        expected_upper: ScalarValue,
    ) {
        assert_preimage_range_with_arg_type(
            input.clone(),
            input.data_type(),
            expected_lower,
            expected_upper,
        );
    }

    /// Helper to test cases that should return None, where the argument's own
    /// type is `arg_type`.
    fn assert_preimage_none_with_arg_type(input: ScalarValue, arg_type: DataType) {
        let ceil_func = CeilFunc::new();
        let args = vec![col("x")];
        let lit_expr = Expr::Literal(input.clone(), None);
        let info = simplify_context_for(arg_type);

        let result = ceil_func.preimage(&args, &lit_expr, &info).unwrap();
        assert!(
            matches!(result, PreimageResult::None),
            "Expected None for input {input:?}"
        );
    }

    /// Helper to test cases that should return None
    fn assert_preimage_none(input: ScalarValue) {
        assert_preimage_none_with_arg_type(input.clone(), input.data_type());
    }

    #[test]
    fn test_ceil_decimal_scalar_zero_rows() {
        let udf = CeilFunc::new();
        let arg = ScalarValue::Decimal32(Some(150), 9, 2);
        let arg_fields = vec![Arc::new(Field::new("a", arg.data_type(), true))];
        let return_field = udf
            .return_field_from_args(ReturnFieldArgs {
                arg_fields: &arg_fields,
                scalar_arguments: &[Some(&arg)],
            })
            .unwrap();
        let result = udf
            .invoke_with_args(ScalarFunctionArgs {
                args: vec![ColumnarValue::Scalar(arg)],
                arg_fields,
                number_rows: 0,
                return_field,
                config_options: Arc::new(ConfigOptions::default()),
            })
            .unwrap();
        let ColumnarValue::Scalar(result) = result else {
            panic!("expected a scalar result, got {result:?}");
        };
        assert_eq!(result, ScalarValue::Decimal32(Some(2), 8, 0));
    }

    fn assert_f64_preimage_range(n: f64) {
        assert_preimage_range(
            ScalarValue::Float64(Some(n)),
            ScalarValue::Float64(Some((n - 1.0).next_up())),
            ScalarValue::Float64(Some(n.next_up())),
        );
    }

    #[test]
    fn test_ceil_preimage_valid_cases() {
        assert_f64_preimage_range(100.0);
        assert_f64_preimage_range(-5.0);
        assert_f64_preimage_range(0.0);

        let n = 50.0_f32;
        assert_preimage_range(
            ScalarValue::Float32(Some(n)),
            ScalarValue::Float32(Some((n - 1.0).next_up())),
            ScalarValue::Float32(Some(n.next_up())),
        );
    }

    #[test]
    fn test_ceil_preimage_negative_zero() {
        // ceil(x) = -0.0 must match the same rows as ceil(x) = 0.0,
        // including x = -0.0 and x = 0.0, so the upper bound must be above 0.0.
        assert_preimage_range(
            ScalarValue::Float64(Some(-0.0)),
            ScalarValue::Float64(Some((-1.0_f64).next_up())),
            ScalarValue::Float64(Some(0.0_f64.next_up())),
        );
        assert_preimage_range(
            ScalarValue::Float32(Some(-0.0)),
            ScalarValue::Float32(Some((-1.0_f32).next_up())),
            ScalarValue::Float32(Some(0.0_f32.next_up())),
        );
    }

    #[test]
    fn test_ceil_preimage_large_float() {
        // Spacing between f64 values is 2 here, so n - 1 rounds down to n - 2
        // and the lower bound lands exactly on n.
        let n = 2.0_f64.powi(53) + 2.0;
        assert_preimage_range(
            ScalarValue::Float64(Some(n)),
            ScalarValue::Float64(Some(n)),
            ScalarValue::Float64(Some(n.next_up())),
        );

        // Here n - 1 rounds back up to n; without the precision guard the
        // bounds would form an empty interval that excludes n itself.
        assert_preimage_none(ScalarValue::Float64(Some(2.0_f64.powi(53) + 4.0)));
        assert_preimage_none(ScalarValue::Float32(Some(f32::MAX)));
    }

    #[test]
    fn test_ceil_preimage_non_integer_float() {
        assert_preimage_none(ScalarValue::Float64(Some(1.3)));
        assert_preimage_none(ScalarValue::Float64(Some(-2.5)));
        assert_preimage_none(ScalarValue::Float32(Some(3.7)));
    }

    #[test]
    fn test_ceil_preimage_float_edge_cases() {
        assert_preimage_none(ScalarValue::Float64(Some(f64::INFINITY)));
        assert_preimage_none(ScalarValue::Float64(Some(f64::NEG_INFINITY)));
        assert_preimage_none(ScalarValue::Float64(Some(f64::NAN)));

        assert_preimage_none(ScalarValue::Float32(Some(f32::INFINITY)));
        assert_preimage_none(ScalarValue::Float32(Some(f32::NEG_INFINITY)));
        assert_preimage_none(ScalarValue::Float32(Some(f32::NAN)));
    }

    #[test]
    fn test_ceil_preimage_null_values() {
        assert_preimage_none(ScalarValue::Float64(None));
        assert_preimage_none(ScalarValue::Float32(None));
        assert_preimage_none(ScalarValue::Decimal128(None, 38, 2));
    }

    #[test]
    fn test_ceil_preimage_decimal_valid_cases() {
        // ceil(x) = 5.00 -> (4.00, 5.00] -> [4.01, 5.01)
        assert_preimage_range(
            ScalarValue::Decimal128(Some(500), 10, 2),
            ScalarValue::Decimal128(Some(401), 10, 2),
            ScalarValue::Decimal128(Some(501), 10, 2),
        );

        // Scale 0: the smallest step is a whole unit, so ceil(x) = 42 -> [42, 43)
        assert_preimage_range(
            ScalarValue::Decimal128(Some(42), 10, 0),
            ScalarValue::Decimal128(Some(42), 10, 0),
            ScalarValue::Decimal128(Some(43), 10, 0),
        );

        // Each decimal width goes through its own match arm
        assert_preimage_range(
            ScalarValue::Decimal32(Some(500), 9, 2),
            ScalarValue::Decimal32(Some(401), 9, 2),
            ScalarValue::Decimal32(Some(501), 9, 2),
        );
        assert_preimage_range(
            ScalarValue::Decimal64(Some(500), 18, 2),
            ScalarValue::Decimal64(Some(401), 18, 2),
            ScalarValue::Decimal64(Some(501), 18, 2),
        );
        assert_preimage_range(
            ScalarValue::Decimal256(Some(i256::from(500)), 76, 2),
            ScalarValue::Decimal256(Some(i256::from(401)), 76, 2),
            ScalarValue::Decimal256(Some(i256::from(501)), 76, 2),
        );
    }

    #[test]
    fn test_ceil_preimage_decimal_non_integer() {
        assert_preimage_none(ScalarValue::Decimal128(Some(130), 38, 2));
    }

    #[test]
    fn test_ceil_preimage_decimal_argument_type_mismatch_returns_none() {
        assert_preimage_none_with_arg_type(
            ScalarValue::Decimal128(Some(100), 9, 0),
            DataType::Decimal256(10, 2),
        );
    }

    #[test]
    fn test_ceil_preimage_decimal_rescales_to_argument_scale() {
        // `ceil(x) = arrow_cast(100, 'Decimal128(9,0)')` with x: Decimal128(10, 2)
        // must produce bounds in `x`'s own (10, 2), not the literal's (9, 0)
        assert_preimage_range_with_arg_type(
            ScalarValue::Decimal128(Some(100), 9, 0),
            DataType::Decimal128(10, 2),
            ScalarValue::Decimal128(Some(9901), 10, 2), // 99.01
            ScalarValue::Decimal128(Some(10001), 10, 2), // 100.01
        );

        // Same, but the argument's scale is wide enough that the rescale needs
        // more than one extra digit of headroom.
        assert_preimage_range_with_arg_type(
            ScalarValue::Decimal128(Some(-5), 9, 0),
            DataType::Decimal128(12, 4),
            ScalarValue::Decimal128(Some(-59999), 12, 4), // -5.9999
            ScalarValue::Decimal128(Some(-49999), 12, 4), // -4.9999
        );
    }
}
