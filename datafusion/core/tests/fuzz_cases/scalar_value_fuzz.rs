// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, FixedSizeListArray, Int32Array, ListArray, MapArray, StructArray,
    UnionArray, make_comparator,
};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::compute::{SortOptions, cast};
use arrow::datatypes::{DataType, Field, Fields, UnionFields};
use arrow_schema::{
    DECIMAL32_MAX_PRECISION, DECIMAL64_MAX_PRECISION, DECIMAL128_MAX_PRECISION,
    DECIMAL256_MAX_PRECISION,
};
use datafusion_common::ScalarValue;
use datafusion_common::utils::compare_rows;
use rand::random;

use super::record_batch_generator::{RecordBatchGenerator, get_supported_types_columns};

const NUM_SEEDS: usize = 32;

#[test]
fn scalar_value_eq_array_consistency() {
    for_each_array(|context, array| {
        for (index, expected) in extract_scalars(array, context).iter().enumerate() {
            assert!(
                expected
                    .eq_array(array, index)
                    .unwrap_or_else(|e| panic!("eq_array failed for {context}: {e}")),
                "eq_array disagreed with try_from_array at index {index} for {context}"
            );
        }
    });
}

#[test]
fn scalar_value_iter_to_array_roundtrip() {
    for_each_array(|context, array| {
        let expected = extract_scalars(array, context);
        let rebuilt = ScalarValue::iter_to_array(expected.iter().cloned())
            .unwrap_or_else(|e| panic!("iter_to_array failed for {context}: {e}"));

        assert_eq!(
            rebuilt.data_type(),
            array.data_type(),
            "iter_to_array changed the type for {context}"
        );
        assert_eq!(
            rebuilt.len(),
            array.len(),
            "iter_to_array changed the length for {context}"
        );

        let actual = extract_scalars(&rebuilt, context);
        assert_eq!(
            actual, expected,
            "iter_to_array changed values for {context}"
        );
    });
}

#[test]
fn scalar_value_iter_to_array_rejects_mixed_parameterized_types() {
    let mut mutation_counts = [0; MutationKind::COUNT];

    for_each_array(|context, array| {
        if array.len() < 2 {
            return;
        }

        let scalars = extract_scalars(array, context);
        for (kind, mutated) in type_parameter_mutations(&scalars[1]) {
            assert_ne!(mutated.data_type(), scalars[0].data_type());
            let mut mutated_scalars = scalars.clone();
            mutated_scalars[1] = mutated;

            let error = ScalarValue::iter_to_array(mutated_scalars).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("Inconsistent types in ScalarValue::iter_to_array"),
                "iter_to_array returned an unexpected error for {kind:?} mutation of {context}: {error}"
            );
            mutation_counts[kind as usize] += 1;
        }
    });

    for kind in MutationKind::ALL {
        assert!(
            mutation_counts[kind as usize] > 0,
            "no {kind:?} mutations were tested"
        );
    }
}

#[test]
fn scalar_value_to_array_roundtrip() {
    for_each_array(|context, array| {
        for (index, expected) in extract_scalars(array, context).iter().enumerate() {
            let singleton = expected
                .to_array()
                .unwrap_or_else(|e| panic!("to_array failed for {context}: {e}"));
            assert_eq!(
                singleton.len(),
                1,
                "to_array returned the wrong length at index {index} for {context}"
            );

            let actual = ScalarValue::try_from_array(&singleton, 0).unwrap_or_else(|e| {
                panic!(
                    "try_from_array failed on to_array output at index {index} for {context}: {e}"
                )
            });
            assert_eq!(
                &actual, expected,
                "to_array roundtrip changed index {index} for {context}"
            );
        }
    });
}

/// Rows compared with each other, per array, in `scalar_value_ordering_consistency`
const NUM_ORDERING_ROWS: usize = 16;

#[test]
fn scalar_value_ordering_consistency() {
    for_each_array(|context, array| {
        assert_ordering_matches_arrow(context, array);

        // The comparison of a nested value depends little on the type of its leaves
        if matches!(
            array.data_type(),
            DataType::Int64 | DataType::Float64 | DataType::Dictionary(_, _)
        ) {
            for nested in nested_arrays(array) {
                let context = format!("{context}, nested in {}", nested.data_type());
                assert_ordering_matches_arrow(&context, &nested);
            }
        }
    });
}

fn assert_ordering_matches_arrow(context: &str, array: &ArrayRef) {
    let array = array.slice(0, array.len().min(NUM_ORDERING_ROWS));
    let scalars = extract_scalars(&array, context);
    for (descending, nulls_first) in
        [(false, false), (false, true), (true, false), (true, true)]
    {
        let options = SortOptions::new(descending, nulls_first);
        let arrow = make_comparator(&array, &array, options)
            .unwrap_or_else(|e| panic!("make_comparator failed for {context}: {e}"));
        for (i, left) in scalars.iter().enumerate() {
            for (j, right) in scalars.iter().enumerate() {
                let actual = compare_rows(
                    std::slice::from_ref(left),
                    std::slice::from_ref(right),
                    &[options],
                )
                .unwrap_or_else(|e| panic!("compare_rows failed for {context}: {e}"));
                assert_eq!(
                    actual,
                    arrow(i, j),
                    "compare_rows disagreed with Arrow on {left} and {right} with {options:?} for {context}"
                );
            }
        }
    }
}

/// Returns arrays of each nested type that hold the values of `values`. They include
/// empty and null nested values.
fn nested_arrays(values: &ArrayRef) -> Vec<ArrayRef> {
    let data_type = values.data_type();
    let list_field =
        |data_type: &DataType| Arc::new(Field::new_list_field(data_type.clone(), true));
    let nulls = |len| Some(NullBuffer::from_iter((0..len).map(|i| i % 6 != 5)));

    let mut lengths = vec![];
    let mut remaining = values.len();
    for length in [1, 0, 2, 3, 1, 2].into_iter().cycle() {
        if remaining == 0 {
            break;
        }
        let length = length.min(remaining);
        lengths.push(length);
        remaining -= length;
    }
    let offsets = OffsetBuffer::from_lengths(lengths.iter().copied());

    let list: ArrayRef = Arc::new(ListArray::new(
        list_field(data_type),
        offsets.clone(),
        Arc::clone(values),
        nulls(lengths.len()),
    ));

    let half = values.len() / 2;
    let fixed_size_list: ArrayRef = Arc::new(FixedSizeListArray::new(
        list_field(data_type),
        2,
        values.slice(0, half * 2),
        nulls(half),
    ));
    let struct_array: ArrayRef = Arc::new(StructArray::new(
        Fields::from(vec![
            Field::new("a", data_type.clone(), true),
            Field::new("b", data_type.clone(), true),
        ]),
        vec![values.slice(0, half), values.slice(half, half)],
        nulls(half),
    ));

    let union: ArrayRef = Arc::new(
        UnionArray::try_new(
            UnionFields::try_new(
                vec![0, 1],
                vec![
                    Field::new("a", data_type.clone(), true),
                    Field::new("b", data_type.clone(), true),
                ],
            )
            .unwrap(),
            (0..half).map(|i| (i % 2) as i8).collect(),
            None,
            vec![values.slice(0, half), values.slice(half, half)],
        )
        .unwrap(),
    );

    let entry_fields = Fields::from(vec![
        Field::new("key", DataType::Int32, false),
        Field::new("value", data_type.clone(), true),
    ]);
    let keys = Int32Array::from_iter_values((0..values.len() as i32).map(|i| i % 2));
    let map: ArrayRef = Arc::new(MapArray::new(
        Arc::new(Field::new(
            "entries",
            DataType::Struct(entry_fields.clone()),
            false,
        )),
        offsets,
        StructArray::new(entry_fields, vec![Arc::new(keys), Arc::clone(values)], None),
        nulls(lengths.len()),
        false,
    ));

    let in_list = |array: &ArrayRef| -> ArrayRef {
        Arc::new(ListArray::new(
            list_field(array.data_type()),
            OffsetBuffer::from_repeated_length(1, array.len()),
            Arc::clone(array),
            None,
        ))
    };
    let cast_list = |data_type: DataType| cast(&list, &data_type).unwrap();

    vec![
        cast_list(DataType::LargeList(list_field(data_type))),
        cast_list(DataType::ListView(list_field(data_type))),
        cast_list(DataType::LargeListView(list_field(data_type))),
        in_list(&list),
        in_list(&struct_array),
        in_list(&map),
        in_list(&union),
        list,
        fixed_size_list,
        struct_array,
        map,
        union,
    ]
}

#[derive(Debug, Clone, Copy)]
enum MutationKind {
    DecimalPrecision,
    DecimalScale,
    TimestampTimezone,
    FixedSizeBinaryWidth,
}

impl MutationKind {
    const ALL: [Self; 4] = [
        Self::DecimalPrecision,
        Self::DecimalScale,
        Self::TimestampTimezone,
        Self::FixedSizeBinaryWidth,
    ];
    const COUNT: usize = Self::ALL.len();
}

fn type_parameter_mutations(scalar: &ScalarValue) -> Vec<(MutationKind, ScalarValue)> {
    use ScalarValue::*;

    macro_rules! decimal_mutations {
        ($CONSTRUCTOR:ident, $VALUE:ident, $PRECISION:ident, $SCALE:ident, $MAX:expr) => {{
            let mut mutations = vec![(
                MutationKind::DecimalScale,
                $CONSTRUCTOR(*$VALUE, *$PRECISION, different_scale(*$SCALE)),
            )];
            if let Some(precision) = different_precision(*$PRECISION, *$SCALE, $MAX) {
                mutations.push((
                    MutationKind::DecimalPrecision,
                    $CONSTRUCTOR(*$VALUE, precision, *$SCALE),
                ));
            }
            mutations
        }};
    }

    match scalar {
        Decimal32(value, precision, scale) => decimal_mutations!(
            Decimal32,
            value,
            precision,
            scale,
            DECIMAL32_MAX_PRECISION
        ),
        Decimal64(value, precision, scale) => decimal_mutations!(
            Decimal64,
            value,
            precision,
            scale,
            DECIMAL64_MAX_PRECISION
        ),
        Decimal128(value, precision, scale) => decimal_mutations!(
            Decimal128,
            value,
            precision,
            scale,
            DECIMAL128_MAX_PRECISION
        ),
        Decimal256(value, precision, scale) => decimal_mutations!(
            Decimal256,
            value,
            precision,
            scale,
            DECIMAL256_MAX_PRECISION
        ),
        TimestampSecond(value, timezone) => vec![(
            MutationKind::TimestampTimezone,
            TimestampSecond(*value, toggled_timezone(timezone.as_ref())),
        )],
        TimestampMillisecond(value, timezone) => vec![(
            MutationKind::TimestampTimezone,
            TimestampMillisecond(*value, toggled_timezone(timezone.as_ref())),
        )],
        TimestampMicrosecond(value, timezone) => vec![(
            MutationKind::TimestampTimezone,
            TimestampMicrosecond(*value, toggled_timezone(timezone.as_ref())),
        )],
        TimestampNanosecond(value, timezone) => vec![(
            MutationKind::TimestampTimezone,
            TimestampNanosecond(*value, toggled_timezone(timezone.as_ref())),
        )],
        FixedSizeBinary(width, _) => vec![(
            MutationKind::FixedSizeBinaryWidth,
            FixedSizeBinary(width + 1, None),
        )],
        _ => vec![],
    }
}

fn different_precision(precision: u8, scale: i8, max_precision: u8) -> Option<u8> {
    if precision < max_precision {
        Some(precision + 1)
    } else if precision > 1 && scale <= (precision - 1) as i8 {
        Some(precision - 1)
    } else {
        None
    }
}

fn different_scale(scale: i8) -> i8 {
    if scale == i8::MIN {
        scale + 1
    } else {
        scale - 1
    }
}

fn toggled_timezone(timezone: Option<&Arc<str>>) -> Option<Arc<str>> {
    if timezone.is_some() {
        None
    } else {
        Some(Arc::from("UTC"))
    }
}

fn for_each_array(mut check: impl FnMut(&str, &ArrayRef)) {
    for _ in 0..NUM_SEEDS {
        let seed = random();
        let columns = get_supported_types_columns(seed);
        let batch = RecordBatchGenerator::new(1, 128, columns)
            .with_seed(seed)
            .generate()
            .unwrap_or_else(|e| panic!("failed to generate batch for seed {seed}: {e}"));

        for (field, array) in batch.schema().fields().iter().zip(batch.columns()) {
            let mut check_array = |array: &ArrayRef| {
                let context = format!(
                    "seed={seed}, column={}, type={}, len={}, offset={}",
                    field.name(),
                    array.data_type(),
                    array.len(),
                    array.offset()
                );
                check(&context, array);
            };

            check_array(array);

            // Also exercise arrays with non-zero offsets.
            if array.len() > 2 {
                check_array(&array.slice(1, array.len() - 2));
            }
        }
    }
}

fn extract_scalars(array: &ArrayRef, context: &str) -> Vec<ScalarValue> {
    (0..array.len())
        .map(|index| {
            ScalarValue::try_from_array(array, index).unwrap_or_else(|e| {
                panic!("try_from_array failed at index {index} for {context}: {e}")
            })
        })
        .collect()
}
