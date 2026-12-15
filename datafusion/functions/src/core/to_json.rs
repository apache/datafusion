// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, StringBuilder, new_empty_array};
use arrow::datatypes::{DataType, Field, FieldRef};
use arrow::json::writer::{EncoderOptions, make_encoder};
use datafusion_common::utils::take_function_args;
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, plan_datafusion_err};
use datafusion_expr::{
    ColumnarValue, Documentation, ScalarFunctionArgs, ScalarUDFImpl, Signature,
    Volatility,
};
use datafusion_macros::user_doc;

#[user_doc(
    doc_section(label = "Struct Functions"),
    description = "Returns the JSON text of a value: a struct becomes an object keyed by its field names, \
        a list an array, a map an object, and a scalar its JSON form. The text is what DataFusion's \
        JSON writer (`COPY ... TO 'file.json'`) produces: NULL struct fields and NULL map entries are \
        omitted, non-finite floats are `null`, binary is hexadecimal, and timestamps are written in \
        RFC 3339 form. A NULL input returns NULL.",
    syntax_example = "to_json(expression)",
    sql_example = r#"```sql
> select to_json(named_struct('a', 1, 'b', 'x', 'c', NULL)) as s, to_json([1, 2]) as l, to_json('text') as t;
+-----------------+-------+--------+
| s               | l     | t      |
+-----------------+-------+--------+
| {"a":1,"b":"x"} | [1,2] | "text" |
+-----------------+-------+--------+
```"#,
    argument(
        name = "expression",
        description = "Value to serialize: a struct, list, map or scalar expression. Types without a JSON \
            form, such as unions or maps with non-string keys, are rejected when the query is planned."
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
            signature: Signature::any(1, Volatility::Immutable),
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
        let [arg_type] = take_function_args(self.name(), arg_types)?;
        // arrow-json decides what it can encode; probe with an empty array so an
        // unsupported type fails when the query is planned, not per batch
        let field = Arc::new(Field::new("value", arg_type.clone(), true));
        let empty = new_empty_array(arg_type);
        make_encoder(&field, empty.as_ref(), &EncoderOptions::default()).map_err(
            |e| plan_datafusion_err!("to_json does not support {arg_type}: {e}"),
        )?;
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args, arg_fields, ..
        } = args;
        let [input] = take_function_args(self.name(), args)?;
        let [field] = take_function_args(self.name(), arg_fields)?;

        match input {
            ColumnarValue::Array(array) => {
                Ok(ColumnarValue::Array(to_json(&field, &array)?))
            }
            ColumnarValue::Scalar(scalar) => {
                let result = to_json(&field, &scalar.to_array()?)?;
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

/// Encodes every row of `array` as JSON text; a NULL row produces NULL.
/// `field` describes `array` and supplies the key names of nested fields.
fn to_json(field: &FieldRef, array: &ArrayRef) -> Result<ArrayRef> {
    let options = EncoderOptions::default();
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

    use arrow::datatypes::{UnionFields, UnionMode};

    // A union cannot be built from SQL, so the planning-time rejection of a
    // type without a JSON form is checked here; the rest is in to_json.slt
    #[test]
    fn test_return_type_rejects_union() {
        let union = DataType::Union(
            UnionFields::from_fields(vec![Field::new("a", DataType::Int32, true)]),
            UnionMode::Sparse,
        );
        let err = ToJsonFunc::new().return_type(&[union]).unwrap_err();
        assert!(
            err.to_string().contains("to_json does not support Union"),
            "{err}"
        );
    }
}
