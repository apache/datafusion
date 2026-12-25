// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Common-type preference for decimal and floating-point values.
//!
//! # Public Only for Internal Use:
//! This is not a public API and is for internal use only; see [API policy] for details.
//! [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
use super::binary::{comparison_coercion_with_session_timezone, type_union_resolution};
use arrow::datatypes::DataType;

/// Numeric common-type policy. The default retains DataFusion's decimal
/// preference, including floating-point constants in TPC-H q6.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub enum NumericCoercion {
    /// Retain DataFusion's decimal-preferring common types.
    #[default]
    Decimal,
    /// Spark widens DECIMAL mixed with FLOAT or DOUBLE to DOUBLE.
    Float,
}

impl NumericCoercion {
    /// Reserved planning marker for inferred Spark VALUES only. Consumed by the
    /// analyzer after expression coercion, never emitted in the analyzed schema.
    ///
    /// # Public Only for Internal Use:
    /// This is not a public API and is for internal use only; see [API policy] for details.
    /// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
    #[doc(hidden)]
    pub const VALUES_INFERENCE_KEY: &str = "datafusion.internal.values.numeric_coercion";
    /// Return the floating common type only for the Spark decimal/float case.
    pub fn decimal_float<'a>(
        self,
        types: impl IntoIterator<Item = &'a DataType>,
    ) -> Option<DataType> {
        if self == Self::Decimal {
            return None;
        }
        let (mut decimal, mut float) = (false, false);
        for mut t in types {
            // Compare the values, not their dictionary keys or run ends.
            loop {
                t = match t {
                    DataType::Dictionary(_, value) => value.as_ref(),
                    DataType::RunEndEncoded(_, values) => values.data_type(),
                    _ => break,
                };
            }
            if !t.is_numeric() && *t != DataType::Null {
                return None;
            }
            decimal |= t.is_decimal();
            float |= t.is_floating();
        }
        (decimal && float).then_some(DataType::Float64)
    }
    /// Common type for predicates, preserving session timezone rules.
    pub fn comparison(
        self,
        lhs: &DataType,
        rhs: &DataType,
        timezone: Option<&str>,
    ) -> Option<DataType> {
        self.decimal_float([lhs, rhs])
            .or_else(|| comparison_coercion_with_session_timezone(lhs, rhs, timezone))
    }
    /// Common type for VALUES and variadic union-like functions.
    pub fn resolution(self, types: &[DataType]) -> Option<DataType> {
        self.decimal_float(types)
            .or_else(|| type_union_resolution(types))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn encoded_numeric_values_use_the_same_preference() {
        use arrow::datatypes::Field;
        let decimal = DataType::Decimal128(1, 1);
        for float in [
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Float64)),
            DataType::RunEndEncoded(
                Field::new("run_ends", DataType::Int32, false).into(),
                Field::new("values", DataType::Float64, true).into(),
            ),
        ] {
            for (lhs, rhs) in [(&float, &decimal), (&decimal, &float)] {
                assert_eq!(
                    NumericCoercion::Float.comparison(lhs, rhs, None),
                    Some(DataType::Float64)
                );
                assert_eq!(
                    NumericCoercion::Decimal.comparison(lhs, rhs, None),
                    comparison_coercion_with_session_timezone(lhs, rhs, None)
                );
            }
        }
    }

    #[test]
    fn preference_is_opt_in_and_order_independent() {
        for float in [DataType::Float32, DataType::Float64] {
            for decimal in [DataType::Decimal128(2, 1), DataType::Decimal256(40, 2)] {
                for pair in [
                    [float.clone(), decimal.clone()],
                    [decimal.clone(), float.clone()],
                ] {
                    assert_eq!(
                        NumericCoercion::Float.resolution(&pair),
                        Some(DataType::Float64)
                    );
                    assert_eq!(
                        NumericCoercion::Float.comparison(&pair[0], &pair[1], None),
                        Some(DataType::Float64)
                    );
                    assert_eq!(
                        NumericCoercion::Decimal.resolution(&pair),
                        type_union_resolution(&pair)
                    );
                    assert_eq!(
                        NumericCoercion::Decimal.comparison(&pair[0], &pair[1], None),
                        comparison_coercion_with_session_timezone(
                            &pair[0], &pair[1], None
                        )
                    );
                }
            }
        }
        assert_eq!(
            NumericCoercion::Float.decimal_float(&[
                DataType::Float64,
                DataType::Utf8,
                DataType::Decimal128(2, 1)
            ]),
            None
        );
    }
}
