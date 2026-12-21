// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

// Benchmarks `GroupsAccumulator::update_batch` for `MAX` on a struct column.
//
// - `new_groups`: every row starts a group of its own, so the number of groups
//   grows with each batch.
// - `fixed_groups`: every batch updates the same groups. `ascending` values
//   replace the current max on every row, `random` values rarely do.

use std::sync::Arc;

use arrow::array::{ArrayRef, Int64Array, StructArray};
use arrow::datatypes::{DataType, Field, Fields, Schema};
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use datafusion_expr::{GroupsAccumulator, function::AccumulatorArgs};
use datafusion_functions_aggregate::min_max;
use datafusion_physical_expr::expressions::col;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

const BATCH_SIZE: usize = 8192;
const FIXED_GROUPS_BATCHES: usize = 10;

fn struct_fields() -> Fields {
    Fields::from(vec![
        Field::new("a", DataType::Int64, true),
        Field::new("b", DataType::Int64, true),
    ])
}

fn create_max_struct_accumulator() -> Box<dyn GroupsAccumulator> {
    let field = Arc::new(Field::new("value", DataType::Struct(struct_fields()), true));
    let input_schema = Arc::new(Schema::new(vec![Arc::clone(&field)]));

    min_max::max_udaf()
        .create_groups_accumulator(AccumulatorArgs {
            return_field: Arc::clone(&field),
            schema: &input_schema,
            expr_fields: &[field],
            ignore_nulls: true,
            order_bys: &[],
            is_reversed: false,
            name: "max_struct",
            is_distinct: false,
            exprs: &[col("value", &input_schema).unwrap()],
        })
        .unwrap()
}

fn struct_array(values: impl Iterator<Item = i64>) -> ArrayRef {
    let column: ArrayRef = Arc::new(Int64Array::from_iter_values(values));
    Arc::new(StructArray::new(
        struct_fields(),
        vec![Arc::clone(&column), column],
        None,
    ))
}

fn bench_new_groups(c: &mut Criterion) {
    let mut group = c.benchmark_group("min_max_struct/new_groups");
    group.sample_size(10);
    let values = [struct_array(0..BATCH_SIZE as i64)];

    for num_batches in [10, 50, 100] {
        let batches: Vec<Vec<usize>> = (0..num_batches)
            .map(|batch| (batch * BATCH_SIZE..(batch + 1) * BATCH_SIZE).collect())
            .collect();

        group.throughput(Throughput::Elements((num_batches * BATCH_SIZE) as u64));
        group.bench_function(BenchmarkId::from_parameter(num_batches), |b| {
            b.iter_with_large_drop(|| {
                let mut accumulator = create_max_struct_accumulator();
                for (batch, group_indices) in batches.iter().enumerate() {
                    accumulator
                        .update_batch(
                            &values,
                            group_indices,
                            None,
                            (batch + 1) * BATCH_SIZE,
                        )
                        .unwrap();
                }
                accumulator
            });
        });
    }
    group.finish();
}

fn bench_fixed_groups(c: &mut Criterion) {
    let mut group = c.benchmark_group("min_max_struct/fixed_groups");
    group.sample_size(10);
    group.throughput(Throughput::Elements(
        (FIXED_GROUPS_BATCHES * BATCH_SIZE) as u64,
    ));

    let mut rng = StdRng::seed_from_u64(42);
    let num_rows = FIXED_GROUPS_BATCHES * BATCH_SIZE;
    let ascending: Vec<i64> = (0..num_rows as i64).collect();
    let random: Vec<i64> = (0..num_rows).map(|_| rng.random()).collect();

    for (order, values) in [("ascending", ascending), ("random", random)] {
        let batches: Vec<ArrayRef> = values
            .chunks(BATCH_SIZE)
            .map(|chunk| struct_array(chunk.iter().copied()))
            .collect();

        for num_groups in [1, 1_000, BATCH_SIZE] {
            let group_indices: Vec<usize> =
                (0..BATCH_SIZE).map(|row| row % num_groups).collect();

            group.bench_function(BenchmarkId::new(order, num_groups), |b| {
                b.iter_with_large_drop(|| {
                    let mut accumulator = create_max_struct_accumulator();
                    for batch in &batches {
                        accumulator
                            .update_batch(
                                std::slice::from_ref(batch),
                                &group_indices,
                                None,
                                num_groups,
                            )
                            .unwrap();
                    }
                    accumulator
                });
            });
        }
    }
    group.finish();
}

criterion_group!(benches, bench_new_groups, bench_fixed_groups);
criterion_main!(benches);
