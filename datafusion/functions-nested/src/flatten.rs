// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! [`ScalarUDFImpl`] definitions for flatten function.

use crate::utils::make_scalar_function;
use arrow::array::{Array, ArrayRef, GenericListArray, OffsetSizeTrait, UInt64Array};
use arrow::buffer::OffsetBuffer;
use arrow::datatypes::{
    DataType,
    DataType::{FixedSizeList, LargeList, List, Null},
};
use datafusion_common::cast::{as_large_list_array, as_list_array};
use datafusion_common::{Result, exec_err, utils::take_function_args};
use datafusion_expr::{
    ColumnarValue, Documentation, ScalarFunctionArgs, ScalarUDFImpl, Signature,
    Volatility,
};
use datafusion_macros::user_doc;
use std::sync::Arc;

make_udf_expr_and_func!(
    Flatten,
    flatten,
    array,
    "flattens an array of arrays into a single array.",
    flatten_udf
);

#[user_doc(
    doc_section(label = "Array Functions"),
    description = "Converts an array of arrays to a flat array.\n\n- Applies to any depth of nested arrays\n- Does not change arrays that are already flat\n\nThe flattened array contains all the elements from all source arrays. A NULL inner array adds no elements, while NULL elements inside an inner array are kept, so `[[9, NULL], NULL]` becomes `[9, NULL]`. A NULL input row stays NULL.",
    syntax_example = "flatten(array)",
    sql_example = r#"```sql
> select flatten([[1, 2], [3, 4]]);
+------------------------------+
| flatten(List([1,2], [3,4]))  |
+------------------------------+
| [1, 2, 3, 4]                 |
+------------------------------+
```"#,
    argument(
        name = "array",
        description = "Array expression. Can be a constant, column, or function, and any combination of array operators."
    )
)]
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Flatten {
    signature: Signature,
    aliases: Vec<String>,
}

impl Default for Flatten {
    fn default() -> Self {
        Self::new()
    }
}

impl Flatten {
    pub fn new() -> Self {
        Self {
            signature: Signature::array(Volatility::Immutable),
            aliases: vec![],
        }
    }
}

impl ScalarUDFImpl for Flatten {
    fn name(&self) -> &str {
        "flatten"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        let data_type = match &arg_types[0] {
            List(field) => match field.data_type() {
                List(field) | FixedSizeList(field, _) => List(Arc::clone(field)),
                LargeList(field) => LargeList(Arc::clone(field)),
                _ => arg_types[0].clone(),
            },
            LargeList(field) => match field.data_type() {
                List(field) | LargeList(field) | FixedSizeList(field, _) => {
                    LargeList(Arc::clone(field))
                }
                _ => arg_types[0].clone(),
            },
            Null => Null,
            _ => exec_err!(
                "Not reachable, data_type should be List, LargeList or FixedSizeList"
            )?,
        };

        Ok(data_type)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        make_scalar_function(flatten_inner)(&args.args)
    }

    fn aliases(&self) -> &[String] {
        &self.aliases
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.doc()
    }
}

fn flatten_inner(args: &[ArrayRef]) -> Result<ArrayRef> {
    let [array] = take_function_args("flatten", args)?;

    match array.data_type() {
        List(_) => {
            let (_field, offsets, values, nulls) =
                as_list_array(&array)?.clone().into_parts();
            let values = cast_fsl_to_list(values)?;

            match values.data_type() {
                List(_) => {
                    let (inner, offsets) =
                        empty_null_ranges(as_list_array(&values)?, &offsets)?;
                    let (inner_field, inner_offsets, inner_values, _) =
                        inner.into_parts();
                    let offsets =
                        get_offsets_for_flatten::<i32, i32>(inner_offsets, &offsets);
                    let flattened_array = GenericListArray::<i32>::new(
                        inner_field,
                        offsets,
                        inner_values,
                        nulls,
                    );

                    Ok(Arc::new(flattened_array) as ArrayRef)
                }
                LargeList(_) => {
                    let (inner, offsets) =
                        empty_null_ranges(as_large_list_array(&values)?, &offsets)?;
                    let (inner_field, inner_offsets, inner_values, _) =
                        inner.into_parts();
                    let offsets =
                        get_offsets_for_flatten::<i64, i32>(inner_offsets, &offsets);
                    let flattened_array = GenericListArray::<i64>::new(
                        inner_field,
                        offsets,
                        inner_values,
                        nulls,
                    );
                    Ok(Arc::new(flattened_array) as ArrayRef)
                }
                _ => Ok(Arc::clone(array) as ArrayRef),
            }
        }
        LargeList(_) => {
            let (_field, offsets, values, nulls) =
                as_large_list_array(&array)?.clone().into_parts();
            let values = cast_fsl_to_list(values)?;

            match values.data_type() {
                List(_) => {
                    let (inner, offsets) =
                        empty_null_ranges(as_list_array(&values)?, &offsets)?;
                    let (inner_field, inner_offsets, inner_values, _) =
                        inner.into_parts();
                    let offsets = get_large_offsets_for_flatten(inner_offsets, &offsets);
                    let flattened_array = GenericListArray::<i64>::new(
                        inner_field,
                        offsets,
                        inner_values,
                        nulls,
                    );

                    Ok(Arc::new(flattened_array) as ArrayRef)
                }
                LargeList(_) => {
                    let (inner, offsets) =
                        empty_null_ranges(as_large_list_array(&values)?, &offsets)?;
                    let (inner_field, inner_offsets, inner_values, _) =
                        inner.into_parts();
                    let offsets =
                        get_offsets_for_flatten::<i64, i64>(inner_offsets, &offsets);
                    let flattened_array = GenericListArray::<i64>::new(
                        inner_field,
                        offsets,
                        inner_values,
                        nulls,
                    );

                    Ok(Arc::new(flattened_array) as ArrayRef)
                }
                _ => Ok(Arc::clone(array) as ArrayRef),
            }
        }
        Null => Ok(Arc::clone(array)),
        _ => {
            exec_err!("flatten does not support type '{}'", array.data_type())
        }
    }
}

// Create new offsets that are equivalent to `flatten` the array.
fn get_offsets_for_flatten<O: OffsetSizeTrait, P: OffsetSizeTrait>(
    inner_offsets: OffsetBuffer<O>,
    outer_offsets: &OffsetBuffer<P>,
) -> OffsetBuffer<O> {
    let buffer = inner_offsets.into_inner();
    let offsets: Vec<O> = outer_offsets
        .iter()
        .map(|i| buffer[i.to_usize().unwrap()])
        .collect();
    OffsetBuffer::new(offsets.into())
}

// Create new large offsets that are equivalent to `flatten` the array.
fn get_large_offsets_for_flatten<O: OffsetSizeTrait, P: OffsetSizeTrait>(
    inner_offsets: OffsetBuffer<O>,
    outer_offsets: &OffsetBuffer<P>,
) -> OffsetBuffer<i64> {
    let buffer = inner_offsets.into_inner();
    let offsets: Vec<i64> = outer_offsets
        .iter()
        .map(|i| buffer[i.to_usize().unwrap()].to_i64().unwrap())
        .collect();
    OffsetBuffer::new(offsets.into())
}

// Keeps only the rows the outer offsets reach and empties NULL rows that cover values.
fn empty_null_ranges<O: OffsetSizeTrait, P: OffsetSizeTrait>(
    list: &GenericListArray<O>,
    outer_offsets: &OffsetBuffer<P>,
) -> Result<(GenericListArray<O>, OffsetBuffer<P>)> {
    let first = outer_offsets[0];
    let last = outer_offsets[outer_offsets.len() - 1];
    let visible = list.slice(first.as_usize(), (last - first).as_usize());
    let offsets = visible.offsets();
    let has_hidden_values = visible.nulls().is_some_and(|nulls| {
        nulls
            .iter()
            .zip(offsets.windows(2))
            .any(|(valid, range)| !valid && range[0] != range[1])
    });
    if !has_hidden_values {
        return Ok((list.clone(), outer_offsets.clone()));
    }

    let kept = offsets
        .windows(2)
        .enumerate()
        .filter(|(row, _)| visible.is_valid(*row))
        .map(|(_, range)| (range[1] - range[0]).as_usize())
        .sum();
    let mut take_indices = Vec::with_capacity(kept);
    let mut new_offsets = Vec::with_capacity(offsets.len());
    new_offsets.push(O::usize_as(0));
    for (row, range) in offsets.windows(2).enumerate() {
        if visible.is_valid(row) {
            take_indices.extend(range[0].as_usize() as u64..range[1].as_usize() as u64);
        }
        new_offsets.push(O::usize_as(take_indices.len()));
    }
    let values = arrow::compute::take(
        visible.values(),
        &UInt64Array::from_iter_values(take_indices),
        None,
    )?;
    let (field, _, _, nulls) = visible.into_parts();
    let list = GenericListArray::try_new(
        field,
        OffsetBuffer::new(new_offsets.into()),
        values,
        nulls,
    )?;
    let outer_offsets: Vec<P> = outer_offsets.iter().map(|&o| o - first).collect();
    Ok((list, OffsetBuffer::new(outer_offsets.into())))
}

fn cast_fsl_to_list(array: ArrayRef) -> Result<ArrayRef> {
    match array.data_type() {
        FixedSizeList(field, _) => {
            Ok(arrow::compute::cast(&array, &List(Arc::clone(field)))?)
        }
        _ => Ok(array),
    }
}

#[cfg(test)]
mod tests {
    use super::flatten_inner;
    use arrow::array::{Array, ArrayRef, AsArray, Int32Array, LargeListArray, ListArray};
    use arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
    use arrow::datatypes::{DataType, Field, Int32Type};
    use datafusion_common::Result;
    use std::sync::Arc;

    #[test]
    fn test_flatten_null_list_with_nonempty_range() -> Result<()> {
        let inner = ListArray::new(
            Arc::new(Field::new_list_field(DataType::Int32, true)),
            OffsetBuffer::new(ScalarBuffer::from(vec![0, 1, 4])),
            Arc::new(Int32Array::from(vec![9, 1, 2, 3])),
            Some(NullBuffer::from(vec![true, false])),
        );
        let outer = ListArray::new(
            Arc::new(Field::new_list_field(inner.data_type().clone(), true)),
            OffsetBuffer::new(ScalarBuffer::from(vec![0, 2])),
            Arc::new(inner),
            None,
        );

        let result = flatten_inner(&[Arc::new(outer) as ArrayRef])?;
        let expected =
            ListArray::from_iter_primitive::<Int32Type, _, _>(vec![Some(vec![Some(9)])]);
        assert_eq!(result.as_list::<i32>(), &expected);

        Ok(())
    }

    #[test]
    fn test_flatten_sliced_list_only_reads_visible_rows() -> Result<()> {
        let values = Int32Array::from(vec![9, 1, 2, 3, 7]);
        let inner = ListArray::new(
            Arc::new(Field::new_list_field(DataType::Int32, true)),
            OffsetBuffer::new(ScalarBuffer::from(vec![0, 1, 4, 5])),
            Arc::new(values.clone()),
            Some(NullBuffer::from(vec![true, false, true])),
        );
        let outer = ListArray::new(
            Arc::new(Field::new_list_field(inner.data_type().clone(), true)),
            OffsetBuffer::new(ScalarBuffer::from(vec![0, 1, 3])),
            Arc::new(inner),
            None,
        );

        let first = flatten_inner(&[Arc::new(outer.slice(0, 1)) as ArrayRef])?;
        let first = first.as_list::<i32>();
        let expected =
            ListArray::from_iter_primitive::<Int32Type, _, _>(vec![Some(vec![Some(9)])]);
        assert_eq!(first, &expected);
        assert_eq!(
            first.values().as_primitive::<Int32Type>().values().as_ptr(),
            values.values().as_ptr()
        );

        let second = flatten_inner(&[Arc::new(outer.slice(1, 1)) as ArrayRef])?;
        let expected =
            ListArray::from_iter_primitive::<Int32Type, _, _>(vec![Some(vec![Some(7)])]);
        assert_eq!(second.as_list::<i32>(), &expected);

        Ok(())
    }

    #[test]
    fn test_flatten_sliced_list_of_large_lists() -> Result<()> {
        let inner = LargeListArray::new(
            Arc::new(Field::new_list_field(DataType::Int32, true)),
            OffsetBuffer::new(ScalarBuffer::from(vec![0i64, 1, 3, 5, 6])),
            Arc::new(Int32Array::from(vec![
                Some(8),
                Some(1),
                None,
                Some(5),
                Some(6),
                Some(2),
            ])),
            Some(NullBuffer::from(vec![true, true, false, true])),
        );
        let outer = ListArray::new(
            Arc::new(Field::new_list_field(inner.data_type().clone(), true)),
            OffsetBuffer::new(ScalarBuffer::from(vec![0, 1, 4])),
            Arc::new(inner),
            None,
        );

        let result = flatten_inner(&[Arc::new(outer.slice(1, 1)) as ArrayRef])?;
        assert!(matches!(result.data_type(), DataType::LargeList(_)));
        let expected = LargeListArray::from_iter_primitive::<Int32Type, _, _>(vec![
            Some(vec![Some(1), None, Some(2)]),
        ]);
        assert_eq!(result.as_list::<i64>(), &expected);

        Ok(())
    }
}
