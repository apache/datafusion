// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! [`ScalarUDFImpl`] definitions for map_entries function.

use crate::utils::{get_map_entry_field, make_scalar_function};
use arrow::array::{Array, ArrayRef, ListArray, StructArray};
use arrow::datatypes::{DataType, Field, FieldRef, Fields};
use datafusion_common::utils::take_function_args;
use datafusion_common::{Result, cast::as_map_array, internal_err};
use datafusion_expr::{
    ArrayFunctionSignature, ColumnarValue, Documentation, ScalarFunctionArgs,
    ScalarUDFImpl, Signature, TypeSignature, Volatility,
};
use datafusion_macros::user_doc;
use std::sync::Arc;

make_udf_expr_and_func!(
    MapEntriesFunc,
    map_entries,
    map,
    "Return a list of all entries in the map.",
    map_entries_udf
);

#[user_doc(
    doc_section(label = "Map Functions"),
    description = "Returns a list of all entries in the map.",
    syntax_example = "map_entries(map)",
    sql_example = r#"```sql
SELECT map_entries(MAP {'a': 1, 'b': NULL, 'c': 3});
----
[{'key': a, 'value': 1}, {'key': b, 'value': NULL}, {'key': c, 'value': 3}]

SELECT map_entries(map([100, 5], [42, 43]));
----
[{'key': 100, 'value': 42}, {'key': 5, 'value': 43}]
```"#,
    argument(
        name = "map",
        description = "Map expression. Can be a constant, column, or function, and any combination of map operators."
    )
)]
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct MapEntriesFunc {
    signature: Signature,
}

impl Default for MapEntriesFunc {
    fn default() -> Self {
        Self::new()
    }
}

impl MapEntriesFunc {
    pub fn new() -> Self {
        Self {
            signature: Signature::new(
                TypeSignature::ArraySignature(ArrayFunctionSignature::MapArray),
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for MapEntriesFunc {
    fn name(&self) -> &str {
        "map_entries"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        let [map_type] = take_function_args(self.name(), arg_types)?;
        let map_fields = get_map_entry_field(map_type)?;
        let key = map_fields[0]
            .as_ref()
            .clone()
            .with_name("key")
            .with_nullable(false);
        let value = map_fields[1]
            .as_ref()
            .clone()
            .with_name("value")
            .with_nullable(true);
        let fields = Fields::from(vec![key, value]);
        Ok(DataType::List(Arc::new(Field::new_list_field(
            DataType::Struct(fields),
            false,
        ))))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let DataType::List(item) = args.return_field.data_type() else {
            return internal_err!("map_entries return field must be a List");
        };
        make_scalar_function(|args| map_entries_inner(args, item))(&args.args)
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.doc()
    }
}

fn map_entries_inner(args: &[ArrayRef], item: &FieldRef) -> Result<ArrayRef> {
    let [map_arg] = take_function_args("map_entries", args)?;
    let map = as_map_array(map_arg)?;
    let DataType::Struct(fields) = item.data_type() else {
        return internal_err!("map_entries list item must be a Struct");
    };
    let entries = if map.entries().fields() == fields {
        map.entries().clone()
    } else {
        let (_, columns, nulls) = map.entries().clone().into_parts();
        StructArray::try_new(fields.clone(), columns, nulls)?
    };
    Ok(Arc::new(ListArray::try_new(
        Arc::clone(item),
        map.offsets().clone(),
        Arc::new(entries),
        map.nulls().cloned(),
    )?))
}
