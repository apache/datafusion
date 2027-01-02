// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use arrow::array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, DictionaryArray, Int32Array,
    ListArray, MapArray, StringArray, StringViewArray, StructArray,
};
use arrow::buffer::{OffsetBuffer, ScalarBuffer};
use arrow::datatypes::{DataType, Field, Int32Type};
use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use datafusion_common::ScalarValue;
use datafusion_common::config::ConfigOptions;
use datafusion_expr::planner::ExprPlanner;
use datafusion_expr::{ColumnarValue, Expr, ScalarFunctionArgs};
use datafusion_functions_nested::map::map_udf;
use datafusion_functions_nested::map_entries::map_entries_udf;
use datafusion_functions_nested::map_extract::map_extract_udf;
use datafusion_functions_nested::planner::NestedFunctionPlanner;
use rand::prelude::*;
use std::collections::HashSet;
use std::hash::Hash;
use std::hint::black_box;
use std::sync::Arc;

const MAP_ROWS: usize = 1000;
const MAP_KEYS_PER_ROW: usize = 1000;

fn gen_unique_values<T>(rng: &mut StdRng, mut make_value: impl FnMut(i32) -> T) -> Vec<T>
where
    T: Eq + Hash,
{
    let mut values = HashSet::with_capacity(MAP_KEYS_PER_ROW);

    while values.len() < MAP_KEYS_PER_ROW {
        values.insert(make_value(rng.random_range(0..10000)));
    }

    values.into_iter().collect()
}

fn gen_repeat_values<T: Clone>(values: &[T], repeats: usize) -> Vec<T> {
    let mut repeated = Vec::with_capacity(values.len() * repeats);

    for _ in 0..repeats {
        repeated.extend_from_slice(values);
    }

    repeated
}

fn gen_utf8_values(rng: &mut StdRng) -> Vec<String> {
    gen_unique_values(rng, |value| value.to_string())
}

fn gen_binary_values(rng: &mut StdRng) -> Vec<Vec<u8>> {
    gen_unique_values(rng, |value| value.to_le_bytes().to_vec())
}

fn gen_primitive_values(rng: &mut StdRng) -> Vec<i32> {
    gen_unique_values(rng, |value| value)
}

fn list_array(values: ArrayRef, row_count: usize, values_per_row: usize) -> ArrayRef {
    let offsets = (0..=row_count)
        .map(|index| (index * values_per_row) as i32)
        .collect::<Vec<_>>();
    Arc::new(ListArray::new(
        Arc::new(Field::new_list_field(values.data_type().clone(), true)),
        OffsetBuffer::new(ScalarBuffer::from(offsets)),
        values,
        None,
    ))
}

fn bench_map_case(c: &mut Criterion, name: &str, keys: ArrayRef, values: ArrayRef) {
    let number_rows = keys.len();
    let keys = ColumnarValue::Array(keys);
    let values = ColumnarValue::Array(values);

    let return_type = map_udf()
        .return_type(&[keys.data_type(), values.data_type()])
        .expect("should get return type");
    let arg_fields = vec![
        Field::new("a", keys.data_type(), true).into(),
        Field::new("a", values.data_type(), true).into(),
    ];
    let return_field = Field::new("f", return_type, true).into();
    let config_options = Arc::new(ConfigOptions::default());

    c.bench_function(name, |b| {
        b.iter(|| {
            black_box(
                map_udf()
                    .invoke_with_args(ScalarFunctionArgs {
                        args: vec![keys.clone(), values.clone()],
                        arg_fields: arg_fields.clone(),
                        number_rows,
                        return_field: Arc::clone(&return_field),
                        config_options: Arc::clone(&config_options),
                    })
                    .expect("map should work on valid values"),
            );
        });
    });
}

fn criterion_benchmark(c: &mut Criterion) {
    c.bench_function("make_map_1000", |b| {
        let mut rng = StdRng::seed_from_u64(0);
        let keys = gen_utf8_values(&mut rng);
        let values = gen_primitive_values(&mut rng);
        let mut buffer = Vec::new();
        for i in 0..1000 {
            buffer.push(Expr::Literal(
                ScalarValue::Utf8(Some(keys[i].clone())),
                None,
            ));
            buffer.push(Expr::Literal(ScalarValue::Int32(Some(values[i])), None));
        }
        let planner = NestedFunctionPlanner {};
        b.iter(|| {
            black_box(
                planner
                    .plan_make_map(buffer.clone())
                    .expect("map should work on valid values"),
            );
        });
    });

    let mut rng = StdRng::seed_from_u64(0);
    let values = Arc::new(Int32Array::from(gen_repeat_values(
        &gen_primitive_values(&mut rng),
        MAP_ROWS,
    ))) as ArrayRef;
    let values = list_array(values, MAP_ROWS, MAP_KEYS_PER_ROW);
    let map_cases = [
        (
            "map_1000_utf8",
            list_array(
                Arc::new(StringArray::from(gen_repeat_values(
                    &gen_utf8_values(&mut rng),
                    MAP_ROWS,
                ))) as ArrayRef,
                MAP_ROWS,
                MAP_KEYS_PER_ROW,
            ),
        ),
        (
            "map_1000_binary",
            list_array(
                Arc::new(BinaryArray::from_iter_values(gen_repeat_values(
                    &gen_binary_values(&mut rng),
                    MAP_ROWS,
                ))) as ArrayRef,
                MAP_ROWS,
                MAP_KEYS_PER_ROW,
            ),
        ),
        (
            "map_1000_utf8_view",
            list_array(
                Arc::new(StringViewArray::from(gen_repeat_values(
                    &gen_utf8_values(&mut rng),
                    MAP_ROWS,
                ))) as ArrayRef,
                MAP_ROWS,
                MAP_KEYS_PER_ROW,
            ),
        ),
        (
            "map_1000_binary_view",
            list_array(
                Arc::new(BinaryViewArray::from_iter_values(gen_repeat_values(
                    &gen_binary_values(&mut rng),
                    MAP_ROWS,
                ))) as ArrayRef,
                MAP_ROWS,
                MAP_KEYS_PER_ROW,
            ),
        ),
        (
            "map_1000_int32",
            list_array(
                Arc::new(Int32Array::from(gen_repeat_values(
                    &gen_primitive_values(&mut rng),
                    MAP_ROWS,
                ))) as ArrayRef,
                MAP_ROWS,
                MAP_KEYS_PER_ROW,
            ),
        ),
    ];

    for (name, keys) in map_cases {
        bench_map_case(c, name, keys, Arc::clone(&values));
    }
}

fn bench_map_extract(c: &mut Criterion) {
    // DataFusion's default execution batch size.
    const ROWS: usize = 8192;

    let udf = map_extract_udf();
    let config_options = Arc::new(ConfigOptions::default());
    let mut group = c.benchmark_group("map_extract");

    // Cases are named `{key type}/{lookup}/{rows}x{entries}`. `shuffled` looks
    // up a key that every row holds at a different position, and `varying`
    // looks up a different key per row, mixing matches and misses.
    let shapes: &[(usize, &[&str])] = &[
        (4, &["last", "shuffled", "missing", "varying"]),
        (32, &["first", "last", "shuffled", "missing", "varying"]),
    ];
    for &(width, lookups) in shapes {
        for key_type in ["int32", "utf8", "utf8_view", "struct"] {
            let make_keys = |keys: Vec<i32>| -> ArrayRef {
                match key_type {
                    "int32" => Arc::new(Int32Array::from(keys)),
                    "utf8" => Arc::new(StringArray::from_iter_values(
                        keys.iter().map(|key| format!("key_{key:016}")),
                    )),
                    "utf8_view" => Arc::new(StringViewArray::from_iter_values(
                        keys.iter().map(|key| format!("key_{key:016}")),
                    )),
                    "struct" => Arc::new(StructArray::from(vec![(
                        Arc::new(Field::new("key", DataType::Int32, false)),
                        Arc::new(Int32Array::from(keys)) as ArrayRef,
                    )])),
                    _ => unreachable!(),
                }
            };
            // Every row holds the keys `0..width`. With `shuffled`, each
            // row's entries are rotated by the row number.
            let make_map = |shuffled: bool| -> ArrayRef {
                let keys = (0..ROWS)
                    .flat_map(|row| {
                        (0..width).map(move |position| {
                            if shuffled {
                                ((position + row) % width) as i32
                            } else {
                                position as i32
                            }
                        })
                    })
                    .collect();
                let keys = make_keys(keys);
                let entries = StructArray::from(vec![
                    (
                        Arc::new(Field::new("key", keys.data_type().clone(), false)),
                        keys,
                    ),
                    (
                        Arc::new(Field::new("value", DataType::Int32, false)),
                        Arc::new(Int32Array::from_iter_values(0..(ROWS * width) as i32))
                            as ArrayRef,
                    ),
                ]);
                Arc::new(MapArray::new(
                    Arc::new(Field::new("entries", entries.data_type().clone(), false)),
                    OffsetBuffer::from_lengths(std::iter::repeat_n(width, ROWS)),
                    entries,
                    None,
                    false,
                ))
            };
            let map = make_map(false);
            let shuffled_map = make_map(true);
            for &lookup in lookups {
                let (map, query_keys) = match lookup {
                    "first" => (&map, vec![0]),
                    "last" => (&map, vec![width.saturating_sub(1) as i32]),
                    "shuffled" => (&shuffled_map, vec![0]),
                    "missing" => (&map, vec![width as i32]),
                    "varying" => (
                        &map,
                        (0..ROWS).map(|row| (row % (width + 1)) as i32).collect(),
                    ),
                    _ => unreachable!(),
                };
                let query_keys = make_keys(query_keys);
                let query_keys = if lookup == "varying" {
                    ColumnarValue::Array(query_keys)
                } else {
                    ColumnarValue::Scalar(
                        ScalarValue::try_from_array(&query_keys, 0).unwrap(),
                    )
                };
                let args = vec![ColumnarValue::Array(Arc::clone(map)), query_keys];
                let arg_fields = args
                    .iter()
                    .map(|arg| Field::new("arg", arg.data_type(), true).into())
                    .collect::<Vec<_>>();
                let return_type = udf
                    .return_type(
                        &args
                            .iter()
                            .map(ColumnarValue::data_type)
                            .collect::<Vec<_>>(),
                    )
                    .unwrap();
                let return_field = Arc::new(Field::new("result", return_type, true));
                group.bench_function(
                    BenchmarkId::new(
                        format!("{key_type}/{lookup}"),
                        format!("{ROWS}x{width}"),
                    ),
                    |b| {
                        b.iter(|| {
                            black_box(
                                udf.invoke_with_args(ScalarFunctionArgs {
                                    args: args.clone(),
                                    arg_fields: arg_fields.clone(),
                                    number_rows: ROWS,
                                    return_field: Arc::clone(&return_field),
                                    config_options: Arc::clone(&config_options),
                                })
                                .unwrap(),
                            )
                        });
                    },
                );
            }
        }
    }
    group.finish();
}

fn bench_map_entries(c: &mut Criterion) {
    const ROWS: usize = 8192;
    const WIDTH: usize = 16;
    const TOTAL_ENTRIES: usize = ROWS * WIDTH;

    let udf = map_entries_udf();
    let config_options = Arc::new(ConfigOptions::default());
    let mut group = c.benchmark_group("map_entries");

    let values: ArrayRef =
        Arc::new(Int32Array::from_iter_values(0..TOTAL_ENTRIES as i32));
    let offsets = OffsetBuffer::from_lengths(std::iter::repeat_n(WIDTH, ROWS));

    let make_map = |keys: ArrayRef, value_nullable: bool| -> ArrayRef {
        let entries = StructArray::from(vec![
            (
                Arc::new(Field::new("key", keys.data_type().clone(), false)),
                keys,
            ),
            (
                Arc::new(Field::new("value", DataType::Int32, value_nullable)),
                Arc::clone(&values),
            ),
        ]);
        Arc::new(MapArray::new(
            Arc::new(Field::new("entries", entries.data_type().clone(), false)),
            offsets.clone(),
            entries,
            None,
            false,
        ))
    };

    let utf8_keys: ArrayRef = Arc::new(StringArray::from_iter_values(
        (0..TOTAL_ENTRIES).map(|i| format!("key_{}", i % WIDTH)),
    ));

    let dict_values_no_null = Arc::new(StringArray::from_iter_values(
        (0..WIDTH).map(|i| format!("key_{i}")),
    ));
    let dict_keys_no_null =
        Int32Array::from_iter_values((0..TOTAL_ENTRIES).map(|i| (i % WIDTH) as i32));
    let dict_no_null: ArrayRef = Arc::new(
        DictionaryArray::<Int32Type>::try_new(dict_keys_no_null, dict_values_no_null)
            .unwrap(),
    );

    // Dictionary contains an unreferenced NULL at index 0; all key indices are 1..=WIDTH.
    let dict_values_with_null = Arc::new(StringArray::from_iter(
        std::iter::once(None).chain((0..WIDTH).map(|i| Some(format!("key_{i}")))),
    ));
    let dict_keys_with_null =
        Int32Array::from_iter_values((0..TOTAL_ENTRIES).map(|i| (i % WIDTH + 1) as i32));
    let dict_unreferenced_null: ArrayRef = Arc::new(
        DictionaryArray::<Int32Type>::try_new(dict_keys_with_null, dict_values_with_null)
            .unwrap(),
    );

    let cases = [
        ("canonical/utf8", make_map(Arc::clone(&utf8_keys), true)),
        ("canonical/dict_utf8_no_null", make_map(dict_no_null, true)),
        (
            "canonical/dict_utf8_unreferenced_null",
            make_map(dict_unreferenced_null, true),
        ),
        (
            "non_canonical/non_nullable_value",
            make_map(utf8_keys, false),
        ),
    ];

    for (name, map) in cases {
        let arg = ColumnarValue::Array(map);
        let arg_fields = vec![Field::new("arg", arg.data_type(), true).into()];
        let return_type = udf.return_type(&[arg.data_type()]).unwrap();
        let return_field = Arc::new(Field::new("result", return_type, true));

        group.bench_function(BenchmarkId::new(name, format!("{ROWS}x{WIDTH}")), |b| {
            b.iter(|| {
                black_box(
                    udf.invoke_with_args(ScalarFunctionArgs {
                        args: vec![arg.clone()],
                        arg_fields: arg_fields.clone(),
                        number_rows: ROWS,
                        return_field: Arc::clone(&return_field),
                        config_options: Arc::clone(&config_options),
                    })
                    .unwrap(),
                )
            });
        });
    }

    group.finish();
}

criterion_group!(
    benches,
    criterion_benchmark,
    bench_map_extract,
    bench_map_entries
);
criterion_main!(benches);
