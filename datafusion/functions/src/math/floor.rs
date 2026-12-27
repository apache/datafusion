// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray};
use arrow::datatypes::{
    DECIMAL32_MAX_PRECISION, DECIMAL64_MAX_PRECISION, DECIMAL128_MAX_PRECISION,
    DECIMAL256_MAX_PRECISION, DataType, Decimal32Type, Decimal64Type, Decimal128Type,
    Decimal256Type, Float32Type, Float64Type,
};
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

use super::decimal::{
    apply_decimal_op, decimal_floor_ceil_precision, decimal_floor_ceil_return_type,
    floor_decimal_value,
};

#[user_doc(
    doc_section(label = "Math Functions"),
    description = "Returns the nearest integer less than or equal to a number.",
    syntax_example = "floor(numeric_expression)",
    standard_argument(name = "numeric_expression", prefix = "Numeric"),
    sql_example = r#"```sql
> SELECT floor(3.14);
+-------------+
| floor(3.14) |
+-------------+
| 3.0         |
+-------------+
```"#
)]
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct FloorFunc {
    signature: Signature,
}

impl Default for FloorFunc {
    fn default() -> Self {
        Self::new()
    }
}

impl FloorFunc {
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

impl ScalarUDFImpl for FloorFunc {
    fn name(&self) -> &str {
        "floor"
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
                        v.map(f64::floor),
                    )));
                }
                ScalarValue::Float32(v) => {
                    return Ok(ColumnarValue::Scalar(ScalarValue::Float32(
                        v.map(f32::floor),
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
                    .unary::<_, Float64Type>(f64::floor),
            ),
            DataType::Float32 => Arc::new(
                value
                    .as_primitive::<Float32Type>()
                    .unary::<_, Float32Type>(f32::floor),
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
                    floor_decimal_value,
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
                    floor_decimal_value,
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
                    floor_decimal_value,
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
                    floor_decimal_value,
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

    fn strictly_order_preserving(&self, _inputs: &[ExprProperties]) -> Result<bool> {
        // floor allows distinct inputs to collapse into equal outputs
        Ok(false)
    }

    fn evaluate_bounds(&self, inputs: &[&Interval]) -> Result<Interval> {
        let data_type = decimal_floor_ceil_return_type(&inputs[0].data_type());
        Interval::make_unbounded(&data_type)
    }

    /// Compute the preimage for floor function.
    ///
    /// For `floor(x) = N`, the preimage is `x >= N AND x < N + 1`
    /// because floor(x) = N for all x in [N, N+1).
    ///
    /// This enables predicate pushdown optimizations, transforming:
    /// `floor(col) = 100` into `col >= 100 AND col < 101`
    fn preimage(
        &self,
        args: &[Expr],
        lit_expr: &Expr,
        info: &SimplifyContext,
    ) -> Result<PreimageResult> {
        super::preimage::preimage(super::preimage::Rounding::Floor, args, lit_expr, info)
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.doc()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::math::preimage::test_utils::{
        assert_preimage_none, assert_preimage_none_with_arg_type, assert_preimage_range,
        assert_preimage_range_with_arg_type, simplify_context_for,
    };
    use arrow::datatypes::Field;
    use arrow_buffer::i256;
    use datafusion_expr::col;

    #[test]
    fn test_floor_preimage_valid_cases() {
        // Float64
        assert_preimage_range(
            &FloorFunc::new(),
            ScalarValue::Float64(Some(100.0)),
            ScalarValue::Float64(Some(100.0)),
            ScalarValue::Float64(Some(101.0)),
        );
        // Float32
        assert_preimage_range(
            &FloorFunc::new(),
            ScalarValue::Float32(Some(50.0)),
            ScalarValue::Float32(Some(50.0)),
            ScalarValue::Float32(Some(51.0)),
        );
        // Int64
        assert_preimage_range(
            &FloorFunc::new(),
            ScalarValue::Int64(Some(42)),
            ScalarValue::Int64(Some(42)),
            ScalarValue::Int64(Some(43)),
        );
        // Int32
        assert_preimage_range(
            &FloorFunc::new(),
            ScalarValue::Int32(Some(100)),
            ScalarValue::Int32(Some(100)),
            ScalarValue::Int32(Some(101)),
        );
        // Negative values
        assert_preimage_range(
            &FloorFunc::new(),
            ScalarValue::Float64(Some(-5.0)),
            ScalarValue::Float64(Some(-5.0)),
            ScalarValue::Float64(Some(-4.0)),
        );
        // Zero
        assert_preimage_range(
            &FloorFunc::new(),
            ScalarValue::Float64(Some(0.0)),
            ScalarValue::Float64(Some(0.0)),
            ScalarValue::Float64(Some(1.0)),
        );
    }

    #[test]
    fn test_floor_preimage_non_integer_float() {
        // floor(x) = 1.3 has NO SOLUTION because floor always returns an integer
        // Therefore preimage should return None for non-integer literals
        assert_preimage_none(&FloorFunc::new(), ScalarValue::Float64(Some(1.3)));
        assert_preimage_none(&FloorFunc::new(), ScalarValue::Float64(Some(-2.5)));
        assert_preimage_none(&FloorFunc::new(), ScalarValue::Float32(Some(3.7)));
    }

    #[test]
    fn test_floor_preimage_integer_overflow() {
        // All integer types at MAX value should return None
        assert_preimage_none(&FloorFunc::new(), ScalarValue::Int64(Some(i64::MAX)));
        assert_preimage_none(&FloorFunc::new(), ScalarValue::Int32(Some(i32::MAX)));
        assert_preimage_none(&FloorFunc::new(), ScalarValue::Int16(Some(i16::MAX)));
        assert_preimage_none(&FloorFunc::new(), ScalarValue::Int8(Some(i8::MAX)));
    }

    #[test]
    fn test_floor_preimage_float_edge_cases() {
        // Float64 edge cases
        assert_preimage_none(
            &FloorFunc::new(),
            ScalarValue::Float64(Some(f64::INFINITY)),
        );
        assert_preimage_none(
            &FloorFunc::new(),
            ScalarValue::Float64(Some(f64::NEG_INFINITY)),
        );
        assert_preimage_none(&FloorFunc::new(), ScalarValue::Float64(Some(f64::NAN)));
        assert_preimage_none(&FloorFunc::new(), ScalarValue::Float64(Some(f64::MAX))); // precision loss

        // Float32 edge cases
        assert_preimage_none(
            &FloorFunc::new(),
            ScalarValue::Float32(Some(f32::INFINITY)),
        );
        assert_preimage_none(
            &FloorFunc::new(),
            ScalarValue::Float32(Some(f32::NEG_INFINITY)),
        );
        assert_preimage_none(&FloorFunc::new(), ScalarValue::Float32(Some(f32::NAN)));
        assert_preimage_none(&FloorFunc::new(), ScalarValue::Float32(Some(f32::MAX))); // precision loss
    }

    #[test]
    fn test_floor_preimage_null_values() {
        assert_preimage_none(&FloorFunc::new(), ScalarValue::Float64(None));
        assert_preimage_none(&FloorFunc::new(), ScalarValue::Float32(None));
        assert_preimage_none(&FloorFunc::new(), ScalarValue::Int64(None));
    }

    // ============ Decimal32 Tests (mirrors float/int tests) ============

    #[test]
    fn test_floor_preimage_decimal_valid_cases() {
        // ===== Decimal32 =====
        // Positive integer decimal: 100.00 (scale=2, so raw=10000)
        // floor(x) = 100.00 -> x in [100.00, 101.00)
        assert_preimage_range(
            &FloorFunc::new(),
            ScalarValue::Decimal32(Some(10000), 9, 2),
            ScalarValue::Decimal32(Some(10000), 9, 2), // 100.00
            ScalarValue::Decimal32(Some(10100), 9, 2), // 101.00
        );

        // Smaller positive: 50.00
        assert_preimage_range(
            &FloorFunc::new(),
            ScalarValue::Decimal32(Some(5000), 9, 2),
            ScalarValue::Decimal32(Some(5000), 9, 2), // 50.00
            ScalarValue::Decimal32(Some(5100), 9, 2), // 51.00
        );

        // Negative integer decimal: -5.00
        assert_preimage_range(
            &FloorFunc::new(),
            ScalarValue::Decimal32(Some(-500), 9, 2),
            ScalarValue::Decimal32(Some(-500), 9, 2), // -5.00
            ScalarValue::Decimal32(Some(-400), 9, 2), // -4.00
        );

        // Zero: 0.00
        assert_preimage_range(
            &FloorFunc::new(),
            ScalarValue::Decimal32(Some(0), 9, 2),
            ScalarValue::Decimal32(Some(0), 9, 2), // 0.00
            ScalarValue::Decimal32(Some(100), 9, 2), // 1.00
        );

        // Scale 0 (pure integer): 42
        assert_preimage_range(
            &FloorFunc::new(),
            ScalarValue::Decimal32(Some(42), 9, 0),
            ScalarValue::Decimal32(Some(42), 9, 0),
            ScalarValue::Decimal32(Some(43), 9, 0),
        );

        // ===== Decimal64 =====
        assert_preimage_range(
            &FloorFunc::new(),
            ScalarValue::Decimal64(Some(10000), 18, 2),
            ScalarValue::Decimal64(Some(10000), 18, 2), // 100.00
            ScalarValue::Decimal64(Some(10100), 18, 2), // 101.00
        );

        // Negative
        assert_preimage_range(
            &FloorFunc::new(),
            ScalarValue::Decimal64(Some(-500), 18, 2),
            ScalarValue::Decimal64(Some(-500), 18, 2), // -5.00
            ScalarValue::Decimal64(Some(-400), 18, 2), // -4.00
        );

        // Zero
        assert_preimage_range(
            &FloorFunc::new(),
            ScalarValue::Decimal64(Some(0), 18, 2),
            ScalarValue::Decimal64(Some(0), 18, 2),
            ScalarValue::Decimal64(Some(100), 18, 2),
        );

        // ===== Decimal128 =====
        assert_preimage_range(
            &FloorFunc::new(),
            ScalarValue::Decimal128(Some(10000), 38, 2),
            ScalarValue::Decimal128(Some(10000), 38, 2), // 100.00
            ScalarValue::Decimal128(Some(10100), 38, 2), // 101.00
        );

        // Negative
        assert_preimage_range(
            &FloorFunc::new(),
            ScalarValue::Decimal128(Some(-500), 38, 2),
            ScalarValue::Decimal128(Some(-500), 38, 2), // -5.00
            ScalarValue::Decimal128(Some(-400), 38, 2), // -4.00
        );

        // Zero
        assert_preimage_range(
            &FloorFunc::new(),
            ScalarValue::Decimal128(Some(0), 38, 2),
            ScalarValue::Decimal128(Some(0), 38, 2),
            ScalarValue::Decimal128(Some(100), 38, 2),
        );

        // ===== Decimal256 =====
        assert_preimage_range(
            &FloorFunc::new(),
            ScalarValue::Decimal256(Some(i256::from(10000)), 76, 2),
            ScalarValue::Decimal256(Some(i256::from(10000)), 76, 2), // 100.00
            ScalarValue::Decimal256(Some(i256::from(10100)), 76, 2), // 101.00
        );

        // Negative
        assert_preimage_range(
            &FloorFunc::new(),
            ScalarValue::Decimal256(Some(i256::from(-500)), 76, 2),
            ScalarValue::Decimal256(Some(i256::from(-500)), 76, 2), // -5.00
            ScalarValue::Decimal256(Some(i256::from(-400)), 76, 2), // -4.00
        );

        // Zero
        assert_preimage_range(
            &FloorFunc::new(),
            ScalarValue::Decimal256(Some(i256::ZERO), 76, 2),
            ScalarValue::Decimal256(Some(i256::ZERO), 76, 2),
            ScalarValue::Decimal256(Some(i256::from(100)), 76, 2),
        );
    }

    #[test]
    fn test_floor_preimage_decimal_non_integer() {
        // floor(x) = 1.30 has NO SOLUTION because floor always returns an integer
        // Therefore preimage should return None for non-integer decimals

        // Decimal32
        assert_preimage_none(&FloorFunc::new(), ScalarValue::Decimal32(Some(130), 9, 2)); // 1.30
        assert_preimage_none(&FloorFunc::new(), ScalarValue::Decimal32(Some(-250), 9, 2)); // -2.50
        assert_preimage_none(&FloorFunc::new(), ScalarValue::Decimal32(Some(370), 9, 2)); // 3.70
        assert_preimage_none(&FloorFunc::new(), ScalarValue::Decimal32(Some(1), 9, 2)); // 0.01

        // Decimal64
        assert_preimage_none(&FloorFunc::new(), ScalarValue::Decimal64(Some(130), 18, 2)); // 1.30
        assert_preimage_none(
            &FloorFunc::new(),
            ScalarValue::Decimal64(Some(-250), 18, 2),
        ); // -2.50

        // Decimal128
        assert_preimage_none(
            &FloorFunc::new(),
            ScalarValue::Decimal128(Some(130), 38, 2),
        ); // 1.30
        assert_preimage_none(
            &FloorFunc::new(),
            ScalarValue::Decimal128(Some(-250), 38, 2),
        ); // -2.50

        // Decimal256
        assert_preimage_none(
            &FloorFunc::new(),
            ScalarValue::Decimal256(Some(i256::from(130)), 76, 2),
        ); // 1.30
        assert_preimage_none(
            &FloorFunc::new(),
            ScalarValue::Decimal256(Some(i256::from(-250)), 76, 2),
        ); // -2.50

        // Decimal32: i32::MAX - 50
        // This return None because the value is not an integer, not because it is out of range.
        assert_preimage_none(
            &FloorFunc::new(),
            ScalarValue::Decimal32(Some(i32::MAX - 50), 10, 2),
        );

        // Decimal64: i64::MAX - 50
        // This return None because the value is not an integer, not because it is out of range.
        assert_preimage_none(
            &FloorFunc::new(),
            ScalarValue::Decimal64(Some(i64::MAX - 50), 19, 2),
        );
    }

    #[test]
    fn test_floor_preimage_decimal_overflow() {
        // Test near MAX where adding scale_factor would overflow

        // Decimal32: i32::MAX
        assert_preimage_none(
            &FloorFunc::new(),
            ScalarValue::Decimal32(Some(i32::MAX), 10, 0),
        );

        // Decimal64: i64::MAX
        assert_preimage_none(
            &FloorFunc::new(),
            ScalarValue::Decimal64(Some(i64::MAX), 19, 0),
        );
    }

    #[test]
    fn test_floor_preimage_decimal_edge_cases() {
        // ===== Decimal32 =====
        // Large value that doesn't overflow
        // Decimal(9,2) max value is 9,999,999.99 (stored as 999,999,999)
        // Use a large value that fits Decimal(9,2) and is divisible by 100
        let safe_max_aligned_32 = 999_999_900; // 9,999,999.00
        assert_preimage_range(
            &FloorFunc::new(),
            ScalarValue::Decimal32(Some(safe_max_aligned_32), 9, 2),
            ScalarValue::Decimal32(Some(safe_max_aligned_32), 9, 2),
            ScalarValue::Decimal32(Some(safe_max_aligned_32 + 100), 9, 2),
        );

        // Negative edge: use a large negative value that fits Decimal(9,2)
        // Decimal(9,2) min value is -9,999,999.99 (stored as -999,999,999)
        let min_aligned_32 = -999_999_900; // -9,999,999.00
        assert_preimage_range(
            &FloorFunc::new(),
            ScalarValue::Decimal32(Some(min_aligned_32), 9, 2),
            ScalarValue::Decimal32(Some(min_aligned_32), 9, 2),
            ScalarValue::Decimal32(Some(min_aligned_32 + 100), 9, 2),
        );
    }

    #[test]
    fn test_floor_preimage_decimal_null() {
        assert_preimage_none(&FloorFunc::new(), ScalarValue::Decimal32(None, 9, 2));
        assert_preimage_none(&FloorFunc::new(), ScalarValue::Decimal64(None, 18, 2));
        assert_preimage_none(&FloorFunc::new(), ScalarValue::Decimal128(None, 38, 2));
        assert_preimage_none(&FloorFunc::new(), ScalarValue::Decimal256(None, 76, 2));
    }

    #[test]
    fn test_floor_preimage_decimal_rescales_to_argument_scale() {
        // `floor(x) = arrow_cast(100, 'Decimal128(9,0)')` with x: Decimal128(10, 2)
        // must produce bounds in `x`'s own (10, 2), not the literal's (9, 0)
        assert_preimage_range_with_arg_type(
            &FloorFunc::new(),
            ScalarValue::Decimal128(Some(100), 9, 0),
            DataType::Decimal128(10, 2),
            ScalarValue::Decimal128(Some(10000), 10, 2), // 100.00
            ScalarValue::Decimal128(Some(10100), 10, 2), // 101.00
        );

        // Same, but the argument's scale is wide enough that the rescale needs
        // more than one extra digit of headroom.
        assert_preimage_range_with_arg_type(
            &FloorFunc::new(),
            ScalarValue::Decimal128(Some(-5), 9, 0),
            DataType::Decimal128(12, 4),
            ScalarValue::Decimal128(Some(-50000), 12, 4), // -5.0000
            ScalarValue::Decimal128(Some(-40000), 12, 4), // -4.0000
        );
    }

    #[test]
    fn test_floor_preimage_decimal_argument_type_mismatch_returns_none() {
        assert_preimage_none_with_arg_type(
            &FloorFunc::new(),
            ScalarValue::Decimal128(Some(100), 9, 0),
            DataType::Decimal256(10, 2),
        );
    }

    #[test]
    fn test_floor_preimage_decimal_unresolvable_arg_type() {
        // If the argument's type can't be resolved, degrade to PreimageResult::None gracefully
        let floor_func = FloorFunc::new();
        let info = simplify_context_for(DataType::Decimal128(10, 2));
        let args = vec![col("y")];
        let lit_expr = Expr::Literal(ScalarValue::Decimal128(Some(100), 9, 0), None);

        let result = floor_func.preimage(&args, &lit_expr, &info).unwrap();
        assert!(
            matches!(result, PreimageResult::None),
            "Expected None (not an Err) when the argument's type can't be resolved"
        );
    }

    #[test]
    fn test_floor_decimal_scalar_zero_rows() {
        use datafusion_common::config::ConfigOptions;
        use datafusion_expr::ReturnFieldArgs;

        let udf = FloorFunc::new();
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
        assert_eq!(result, ScalarValue::Decimal32(Some(1), 8, 0));
    }

    #[test]
    fn test_floor_preimage_float_argument_type_mismatch_returns_none() {
        // n + 1 rounds to n + 2 in f32, so the range would keep 16777219.0
        assert_preimage_none_with_arg_type(
            &FloorFunc::new(),
            ScalarValue::Float32(Some(16_777_218.0)),
            DataType::Float64,
        );
    }
}
