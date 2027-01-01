// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use super::to_timestamp::ToTimestampSecondsFunc;
use crate::datetime::common::*;
use arrow::compute::CastOptions;
use arrow::datatypes::{DataType, TimeUnit};
use datafusion_common::{Result, exec_err};
use datafusion_expr::interval_arithmetic::Interval;
use datafusion_expr::sort_properties::{ExprProperties, SortProperties};
use datafusion_expr::{
    ColumnarValue, Documentation, ScalarFunctionArgs, ScalarUDFImpl, Signature,
    Volatility,
};
use datafusion_macros::user_doc;

#[user_doc(
    doc_section(label = "Time and Date Functions"),
    description = r#"
Converts a value to seconds since the unix epoch (`1970-01-01T00:00:00`).
Supports strings, dates, timestamps, integer, unsigned integer, and float types as input.
Strings are parsed as RFC3339 (e.g. '2023-07-20T05:44:00')
if no [Chrono formats](https://docs.rs/chrono/latest/chrono/format/strftime/index.html) are provided.
Integers, unsigned integers, and floats are interpreted as seconds since the unix epoch (`1970-01-01T00:00:00`)."#,
    syntax_example = "to_unixtime(expression[, ..., format_n])",
    sql_example = r#"
```sql
> select to_unixtime('2020-09-08T12:00:00+00:00');
+------------------------------------------------+
| to_unixtime(Utf8("2020-09-08T12:00:00+00:00")) |
+------------------------------------------------+
| 1599566400                                     |
+------------------------------------------------+
> select to_unixtime('01-14-2023 01:01:30+05:30', '%q', '%d-%m-%Y %H/%M/%S', '%+', '%m-%d-%Y %H:%M:%S%#z');
+-----------------------------------------------------------------------------------------------------------------------------+
| to_unixtime(Utf8("01-14-2023 01:01:30+05:30"),Utf8("%q"),Utf8("%d-%m-%Y %H/%M/%S"),Utf8("%+"),Utf8("%m-%d-%Y %H:%M:%S%#z")) |
+-----------------------------------------------------------------------------------------------------------------------------+
| 1673638290                                                                                                                  |
+-----------------------------------------------------------------------------------------------------------------------------+
```
"#,
    argument(
        name = "expression",
        description = "Expression to operate on. Can be a constant, column, or function, and any combination of arithmetic operators."
    ),
    argument(
        name = "format_n",
        description = "Optional [Chrono format](https://docs.rs/chrono/latest/chrono/format/strftime/index.html) strings to use to parse the expression. Formats will be tried in the order they appear with the first successful one being returned. If none of the formats successfully parse the expression an error will be returned. NULL formats are skipped. If every format is NULL the result is NULL."
    )
)]
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ToUnixtimeFunc {
    signature: Signature,
}

impl Default for ToUnixtimeFunc {
    fn default() -> Self {
        Self::new()
    }
}

impl ToUnixtimeFunc {
    pub fn new() -> Self {
        Self {
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for ToUnixtimeFunc {
    fn name(&self) -> &str {
        "to_unixtime"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Int64)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arg_args = &args.args;
        if arg_args.is_empty() {
            return exec_err!("to_unixtime function requires 1 or more arguments, got 0");
        }

        // validate that any args after the first one are Utf8
        if arg_args.len() > 1 {
            // Format arguments only make sense for string inputs
            match arg_args[0].data_type() {
                DataType::Utf8View | DataType::LargeUtf8 | DataType::Utf8 => {
                    validate_data_types(arg_args, "to_unixtime")?;
                }
                _ => {
                    return exec_err!(
                        "to_unixtime function only accepts format arguments with string input, got {} arguments",
                        arg_args.len()
                    );
                }
            }
        }

        match arg_args[0].data_type() {
            DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float16
            | DataType::Float32
            | DataType::Float64
            | DataType::Null => arg_args[0].cast_to(&DataType::Int64, None),
            DataType::Date64 | DataType::Date32 => arg_args[0]
                .cast_to(&DataType::Timestamp(TimeUnit::Second, None), None)?
                .cast_to(&DataType::Int64, None),
            DataType::Timestamp(_, tz) => arg_args[0]
                .cast_to(&DataType::Timestamp(TimeUnit::Second, tz), None)?
                .cast_to(&DataType::Int64, None),
            DataType::Utf8View | DataType::LargeUtf8 | DataType::Utf8 => {
                ToTimestampSecondsFunc::new_with_config(args.config_options.as_ref())
                    .invoke_with_args(args)?
                    .cast_to(&DataType::Int64, None)
            }
            other => {
                exec_err!("Unsupported data type {} for function to_unixtime", other)
            }
        }
    }

    fn output_ordering(&self, input: &[ExprProperties]) -> Result<SortProperties> {
        if self.preserves_lex_ordering(input)? {
            // Conversions preserve epoch order and report overflow instead of adding NULLs.
            Ok(input[0].sort_properties)
        } else {
            Ok(SortProperties::Unordered)
        }
    }

    fn preserves_lex_ordering(&self, input: &[ExprProperties]) -> Result<bool> {
        let [value] = input else {
            return Ok(false);
        };
        let data_type = value.range.data_type();
        Ok(data_type.is_integer()
            || matches!(
                data_type,
                DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _)
            ))
    }

    fn strictly_order_preserving(&self, input: &[ExprProperties]) -> Result<bool> {
        let [value] = input else {
            return Ok(false);
        };
        let data_type = value.range.data_type();
        // Exact or scaled-by-constant conversions are one-to-one; Date64 and
        // sub-second timestamps truncate to seconds.
        Ok(value.strictly_order_preserving
            && (data_type.is_integer()
                || matches!(
                    data_type,
                    DataType::Date32 | DataType::Timestamp(TimeUnit::Second, _)
                )))
    }

    fn evaluate_bounds(&self, input: &[&Interval]) -> Result<Interval> {
        let [value] = input else {
            return Interval::make_unbounded(&DataType::Int64);
        };
        let cast_options = CastOptions {
            safe: true,
            ..Default::default()
        };
        let interval = match value.data_type() {
            dt if dt.is_integer() => value.cast_to(&DataType::Int64, &cast_options),
            DataType::Date32 | DataType::Date64 => value
                .cast_to(&DataType::Timestamp(TimeUnit::Second, None), &cast_options)
                .and_then(|ts| ts.cast_to(&DataType::Int64, &cast_options)),
            DataType::Timestamp(_, tz) => value
                .cast_to(&DataType::Timestamp(TimeUnit::Second, tz), &cast_options)
                .and_then(|ts| ts.cast_to(&DataType::Int64, &cast_options)),
            _ => return Interval::make_unbounded(&DataType::Int64),
        };
        match interval {
            Ok(interval) => Ok(interval),
            Err(_) => Interval::make_unbounded(&DataType::Int64),
        }
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.doc()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_evaluate_bounds_float64_is_unbounded() -> Result<()> {
        let input = Interval::make(Some(-1.5_f64), Some(2.5))?;
        let bounds = ToUnixtimeFunc::new().evaluate_bounds(&[&input])?;
        assert_eq!(bounds, Interval::make_unbounded(&DataType::Int64)?);
        Ok(())
    }
}
