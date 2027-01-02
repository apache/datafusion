// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use arrow::array::{
    Array, BooleanArray, MapBuilder, MapFieldNames, StringArray, StringBuilder,
    StructArray,
};
use arrow::datatypes::{DataType, Field, Fields};
use datafusion_common::{Result, ScalarValue, utils::take_function_args};
use datafusion_expr::{
    ColumnarValue, Documentation, ScalarFunctionArgs, ScalarUDFImpl, Signature,
    Volatility,
};
use datafusion_macros::user_doc;
use std::sync::Arc;

#[user_doc(
    doc_section(label = "Other Functions"),
    description = "Returns a struct containing the Arrow field information of the expression, including name, data type, nullability, and metadata. Column and nested-field names are preserved. Names of computed expressions are unspecified and can change with query optimization.",
    syntax_example = "arrow_field(expression)",
    sql_example = r#"```sql
> select arrow_field(1);
+--------------------------------------------------------------+
| arrow_field(Int64(1))                                        |
+--------------------------------------------------------------+
| {name: lit, data_type: Int64, nullable: false, metadata: {}} |
+--------------------------------------------------------------+

> select arrow_field(1)['data_type'];
+-----------------------------------+
| arrow_field(Int64(1))[data_type]  |
+-----------------------------------+
| Int64                             |
+-----------------------------------+
```"#,
    argument(
        name = "expression",
        description = "Expression to evaluate. The expression can be a constant, column, or function, and any combination of operators."
    )
)]
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ArrowFieldFunc {
    signature: Signature,
}

impl Default for ArrowFieldFunc {
    fn default() -> Self {
        Self::new()
    }
}

impl ArrowFieldFunc {
    pub fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }

    fn return_struct_type() -> DataType {
        DataType::Struct(Fields::from(vec![
            Field::new("name", DataType::Utf8, false),
            Field::new("data_type", DataType::Utf8, false),
            Field::new("nullable", DataType::Boolean, false),
            Field::new(
                "metadata",
                DataType::Map(
                    Arc::new(Field::new(
                        "entries",
                        DataType::Struct(Fields::from(vec![
                            Field::new("keys", DataType::Utf8, false),
                            Field::new("values", DataType::Utf8, true),
                        ])),
                        false,
                    )),
                    false,
                ),
                false,
            ),
        ]))
    }
}

impl ScalarUDFImpl for ArrowFieldFunc {
    fn name(&self) -> &str {
        "arrow_field"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn uses_argument_fields(&self) -> bool {
        true
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(Self::return_struct_type())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let return_type = args.return_type().clone();
        let [field] = take_function_args(self.name(), args.arg_fields)?;

        // Build the name array
        let name_array =
            Arc::new(StringArray::from(vec![field.name().as_str()])) as Arc<dyn Array>;

        // Build the data_type array
        let data_type_str = field.data_type().to_string();
        let data_type_array =
            Arc::new(StringArray::from(vec![data_type_str.as_str()])) as Arc<dyn Array>;

        // Build the nullable array
        let nullable_array =
            Arc::new(BooleanArray::from(vec![field.is_nullable()])) as Arc<dyn Array>;

        // Build the metadata map array (same pattern as arrow_metadata.rs)
        let metadata = field.metadata();
        // Match the field names declared in `return_type` (the arrow-rs
        // default changed to `key`/`value` in arrow 60)
        let map_field_names = MapFieldNames {
            entry: "entries".to_string(),
            key: "keys".to_string(),
            value: "values".to_string(),
        };
        let mut map_builder = MapBuilder::new(
            Some(map_field_names),
            StringBuilder::new(),
            StringBuilder::new(),
        );

        for (k, v) in metadata {
            map_builder.keys().append_value(k);
            map_builder.values().append_value(v);
        }
        map_builder.append(true)?;

        let metadata_array = Arc::new(map_builder.finish()) as Arc<dyn Array>;

        // Build the struct
        let DataType::Struct(fields) = return_type else {
            unreachable!()
        };

        let struct_array = StructArray::new(
            fields,
            vec![name_array, data_type_array, nullable_array, metadata_array],
            None,
        );

        Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
            &struct_array,
            0,
        )?))
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.doc()
    }
}
