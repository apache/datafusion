// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::str::FromStr;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, StringBuilder};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Field, FieldRef};
use arrow::json::writer::{EncoderOptions, make_encoder};
use datafusion_common::{
    Result, ScalarValue, exec_datafusion_err, internal_err, plan_datafusion_err, plan_err,
};
use datafusion_expr::{
    ColumnarValue, Documentation, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl,
    Signature, TypeSignature, Volatility,
};
use datafusion_macros::user_doc;
use strum::VariantNames;
use strum_macros::{EnumString, VariantNames};

#[user_doc(
    doc_section(label = "Struct Functions"),
    description = "Converts a value to JSON text, using the same logic as DataFusion's JSON writer \
        (`COPY ... TO 'file.json'`). Returns NULL if the input is NULL.",
    syntax_example = "to_json(expression[, options])",
    sql_example = r#"```sql
> select to_json(named_struct('a', 1, 'b', 'x', 'c', NULL)) as s, to_json([1, 2]) as l, to_json('text') as t;
+-----------------+-------+--------+
| s               | l     | t      |
+-----------------+-------+--------+
| {"a":1,"b":"x"} | [1,2] | "text" |
+-----------------+-------+--------+
> select to_json(named_struct('a', 1, 'b', NULL), map(['explicit_nulls'], ['true'])) as s;
+------------------+
| s                |
+------------------+
| {"a":1,"b":null} |
+------------------+
```"#,
    argument(
        name = "expression",
        description = "Expression to convert. Can be a constant, column, or function, and any combination \
            of operators. Unions and maps with non-string keys are not supported."
    ),
    argument(
        name = "options",
        description = "Optional constant map of strings. Supported option: `explicit_nulls` (`true` or `false`, \
            default `false`) writes NULL struct fields and map entries as `null` instead of omitting them."
    )
)]
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ToJsonFunc {
    signature: Signature,
}

impl Default for ToJsonFunc {
    fn default() -> Self {
        Self::new()
    }
}

impl ToJsonFunc {
    pub fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![TypeSignature::Any(1), TypeSignature::Any(2)],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for ToJsonFunc {
    fn name(&self) -> &str {
        "to_json"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        let (value, options) = match arg_types {
            [value] => (value, None),
            [value, options] => (value, Some(options)),
            _ => {
                return plan_err!(
                    "to_json expects one or two arguments, got {}",
                    arg_types.len()
                );
            }
        };
        if !is_json_encodable(value) {
            return plan_err!("to_json does not support {value}");
        }
        if let Some(options) = options {
            check_options_type(options)?;
        }
        Ok(DataType::Utf8)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let arg_types: Vec<DataType> = args
            .arg_fields
            .iter()
            .map(|f| f.data_type().clone())
            .collect();
        let return_type = self.return_type(&arg_types)?;

        // constant options are checked when the query is planned
        if let Some(Some(options)) = args.scalar_arguments.get(1) {
            ToJsonOptions::try_from_scalar(options)?;
        }

        Ok(Arc::new(Field::new(self.name(), return_type, true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args, arg_fields, ..
        } = args;
        let (Some(input), Some(field)) = (args.first(), arg_fields.first()) else {
            return internal_err!("to_json expects one or two arguments");
        };
        let options = ToJsonOptions::try_new(args.get(1))?;

        match input {
            ColumnarValue::Array(array) => {
                Ok(ColumnarValue::Array(to_json(field, array, &options)?))
            }
            ColumnarValue::Scalar(scalar) => {
                let result = to_json(field, &scalar.to_array()?, &options)?;
                Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                    &result, 0,
                )?))
            }
        }
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.doc()
    }
}

/// Options of `to_json`, named after the [`EncoderOptions`] setting they control.
#[derive(Debug, Clone, Copy, PartialEq, Eq, EnumString, VariantNames)]
#[strum(serialize_all = "snake_case")]
enum ToJsonOption {
    /// [`EncoderOptions::with_explicit_nulls`]
    ExplicitNulls,
}

/// Values of the [`ToJsonOption`]s, with arrow-json's defaults.
#[derive(Debug, Clone, Default, PartialEq)]
struct ToJsonOptions {
    explicit_nulls: bool,
}

impl ToJsonOptions {
    /// Reads the options argument, if there is one. It must be a constant.
    fn try_new(options: Option<&ColumnarValue>) -> Result<Self> {
        match options {
            None => Ok(Self::default()),
            Some(ColumnarValue::Scalar(scalar)) => Self::try_from_scalar(scalar),
            Some(ColumnarValue::Array(_)) => plan_err!(
                "to_json: the options argument must be a constant map of strings"
            ),
        }
    }

    /// Reads a constant map of option names to values.
    fn try_from_scalar(options: &ScalarValue) -> Result<Self> {
        let ScalarValue::Map(map) = options else {
            return plan_err!(
                "to_json: the options argument must be a constant map of strings"
            );
        };
        check_options_type(map.data_type())?;
        if map.len() != 1 || map.is_null(0) {
            return plan_err!("to_json: the options argument must not be NULL");
        }

        let mut parsed = Self::default();
        let entries = map.value(0);
        let keys = cast(entries.column(0), &DataType::Utf8)?;
        let values = cast(entries.column(1), &DataType::Utf8)?;
        let (keys, values) = (keys.as_string::<i32>(), values.as_string::<i32>());
        for i in 0..keys.len() {
            if values.is_null(i) {
                return plan_err!(
                    "to_json: the {} option must not be NULL",
                    keys.value(i)
                );
            }
            parsed.set(keys.value(i), values.value(i))?;
        }
        Ok(parsed)
    }

    /// Applies one entry of the options map.
    fn set(&mut self, key: &str, value: &str) -> Result<()> {
        let option = ToJsonOption::from_str(key).map_err(|_| {
            plan_datafusion_err!(
                "to_json: unsupported option '{key}', supported options: {}",
                ToJsonOption::VARIANTS.join(", ")
            )
        })?;
        match option {
            ToJsonOption::ExplicitNulls => {
                self.explicit_nulls = parse_bool(key, value)?;
            }
        }
        Ok(())
    }

    /// The arrow-json options for these values.
    fn encoder_options(&self) -> EncoderOptions {
        EncoderOptions::default().with_explicit_nulls(self.explicit_nulls)
    }
}

/// Parses the value of a boolean option.
fn parse_bool(key: &str, value: &str) -> Result<bool> {
    match value {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => plan_err!("to_json: the {key} option must be true or false, got '{value}'"),
    }
}

/// The options argument must be a map with string keys and values.
fn check_options_type(data_type: &DataType) -> Result<()> {
    use DataType::*;
    let is_string = |t: &DataType| matches!(t, Utf8 | LargeUtf8 | Utf8View);
    let is_map_of_strings = match data_type {
        Map(entries, _) => match entries.data_type() {
            Struct(kv) => kv.iter().all(|f| is_string(f.data_type())),
            _ => false,
        },
        _ => false,
    };
    if !is_map_of_strings {
        return plan_err!(
            "to_json: the options argument must be a map of strings, got {data_type}"
        );
    }
    Ok(())
}

/// Whether arrow-json can encode `data_type`: every type except unions and
/// maps with non-string keys, at any nesting level.
fn is_json_encodable(data_type: &DataType) -> bool {
    use DataType::*;
    match data_type {
        Union(..) => false,
        Map(entries, _) => match entries.data_type() {
            Struct(kv) if kv.len() == 2 => {
                matches!(kv[0].data_type(), Utf8 | LargeUtf8 | Utf8View)
                    && is_json_encodable(kv[1].data_type())
            }
            _ => false,
        },
        List(field)
        | LargeList(field)
        | ListView(field)
        | LargeListView(field)
        | FixedSizeList(field, _) => is_json_encodable(field.data_type()),
        Struct(fields) => fields.iter().all(|f| is_json_encodable(f.data_type())),
        Dictionary(_, values) => is_json_encodable(values),
        RunEndEncoded(_, values) => is_json_encodable(values.data_type()),
        // every other type has an encoder
        _ => true,
    }
}

/// Encodes every row of `array` as JSON text; a NULL row produces NULL.
/// `field` describes `array` and supplies the key names of nested fields.
fn to_json(
    field: &FieldRef,
    array: &ArrayRef,
    options: &ToJsonOptions,
) -> Result<ArrayRef> {
    let options = options.encoder_options();
    let mut encoder = make_encoder(field, array.as_ref(), &options)?;
    let mut builder = StringBuilder::with_capacity(array.len(), array.len() * 32);
    let mut buf = Vec::with_capacity(128);
    for row in 0..array.len() {
        if encoder.is_null(row) {
            builder.append_null();
            continue;
        }
        buf.clear();
        encoder.encode(row, &mut buf);
        let json = std::str::from_utf8(&buf)
            .map_err(|e| exec_datafusion_err!("to_json produced invalid UTF-8: {e}"))?;
        builder.append_value(json);
    }
    Ok(Arc::new(builder.finish()))
}

#[cfg(test)]
mod tests {
    use super::*;

    use arrow::array::new_empty_array;
    use arrow::datatypes::{
        Field, Fields, IntervalUnit, TimeUnit, UnionFields, UnionMode,
    };

    fn map_of(keys: DataType, values: DataType) -> DataType {
        let entries = Fields::from(vec![
            Field::new("keys", keys, false),
            Field::new("values", values, true),
        ]);
        DataType::Map(
            Arc::new(Field::new("entries", DataType::Struct(entries), false)),
            false,
        )
    }

    /// `is_json_encodable` must agree with what arrow-json's `make_encoder`
    /// accepts. If this fails after an arrow upgrade, update the function.
    #[test]
    fn test_is_json_encodable_matches_arrow_json() {
        let item = |t: DataType| Arc::new(Field::new("item", t, true));
        let union = DataType::Union(
            UnionFields::from_fields(vec![Field::new("a", DataType::Int32, true)]),
            UnionMode::Sparse,
        );
        let int_keys = map_of(DataType::Int32, DataType::Int32);

        let types = vec![
            DataType::Null,
            DataType::Boolean,
            DataType::Int8,
            DataType::UInt64,
            DataType::Float16,
            DataType::Float64,
            DataType::Decimal128(10, 2),
            DataType::Decimal256(50, 2),
            DataType::Utf8,
            DataType::LargeUtf8,
            DataType::Utf8View,
            DataType::Binary,
            DataType::LargeBinary,
            DataType::BinaryView,
            DataType::FixedSizeBinary(3),
            DataType::Date32,
            DataType::Date64,
            DataType::Time32(TimeUnit::Second),
            DataType::Time64(TimeUnit::Nanosecond),
            DataType::Timestamp(TimeUnit::Microsecond, None),
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            DataType::Duration(TimeUnit::Second),
            DataType::Interval(IntervalUnit::MonthDayNano),
            DataType::List(item(DataType::Int32)),
            DataType::LargeList(item(DataType::Int32)),
            DataType::ListView(item(DataType::Int32)),
            DataType::LargeListView(item(DataType::Int32)),
            DataType::FixedSizeList(item(DataType::Int32), 2),
            DataType::Struct(Fields::from(vec![Field::new("x", DataType::Utf8, true)])),
            map_of(DataType::Utf8, DataType::Int32),
            map_of(DataType::LargeUtf8, DataType::Int32),
            map_of(DataType::Utf8View, DataType::Int32),
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            DataType::RunEndEncoded(
                Arc::new(Field::new("run_ends", DataType::Int32, false)),
                Arc::new(Field::new("values", DataType::Utf8, true)),
            ),
            // not encodable, at the top level and nested
            union.clone(),
            int_keys.clone(),
            DataType::List(item(union.clone())),
            DataType::Struct(Fields::from(vec![Field::new("m", int_keys.clone(), true)])),
            map_of(DataType::Utf8, union.clone()),
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(int_keys)),
            DataType::RunEndEncoded(
                Arc::new(Field::new("run_ends", DataType::Int32, false)),
                Arc::new(Field::new("values", union, true)),
            ),
        ];

        for data_type in types {
            let field = Arc::new(Field::new("v", data_type.clone(), true));
            let empty = new_empty_array(&data_type);
            let encodable =
                make_encoder(&field, empty.as_ref(), &EncoderOptions::default()).is_ok();
            assert_eq!(is_json_encodable(&data_type), encodable, "{data_type}");
            assert_eq!(
                ToJsonFunc::new().return_type(&[data_type]).is_ok(),
                encodable
            );
        }
    }
}
