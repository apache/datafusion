// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::hint::black_box;
use std::sync::Arc;

use arrow::array::{ArrayRef, Float64Array};
use arrow::datatypes::{DataType, Field, Schema};
use criterion::{BatchSize, Criterion, criterion_group, criterion_main};
use datafusion_expr::function::AccumulatorArgs;
use datafusion_expr::groups_accumulator::{EmitTo, GroupsAccumulator};
use datafusion_expr::{Accumulator, AggregateUDFImpl};
use datafusion_functions_aggregate::approx_percentile_cont::ApproxPercentileCont;
use datafusion_functions_aggregate::percentile_cont::PercentileCont;
use datafusion_functions_aggregate_common::aggregate::groups_accumulator::GroupsAccumulatorAdapter;
use datafusion_physical_expr::expressions::{col, lit};

const STEP_SIZE: usize = 128;
const SLIDES_PER_ITER: usize = 32;
const WINDOW_SIZES: [usize; 3] = [256, 4096, 16384];
const ADAPTER_GROUPS: usize = 8192;
const MULTI_BATCH_GROUPS: usize = 1024;
const BATCHES: usize = 200;

fn prepare_accumulator() -> Box<dyn Accumulator> {
    let schema = Arc::new(Schema::new(vec![Field::new("f", DataType::Float64, true)]));
    let value_expr = col("f", &schema).unwrap();
    let percentile_expr = lit(0.5_f64);
    let value_field = value_expr.return_field(&schema).unwrap();
    let percentile_field = percentile_expr.return_field(&schema).unwrap();
    let accumulator_args = AccumulatorArgs {
        return_field: Field::new("f", DataType::Float64, true).into(),
        schema: &schema,
        expr_fields: &[value_field, percentile_field],
        ignore_nulls: false,
        order_bys: &[],
        is_reversed: false,
        name: "percentile_cont(f, 0.5)",
        is_distinct: false,
        exprs: &[value_expr, percentile_expr],
    };
    PercentileCont::new().accumulator(accumulator_args).unwrap()
}

fn prepare_approx_accumulator() -> Box<dyn Accumulator> {
    let schema = Arc::new(Schema::new(vec![Field::new("f", DataType::Float64, true)]));
    let value_expr = col("f", &schema).unwrap();
    let percentile_expr = lit(0.5_f64);
    let value_field = value_expr.return_field(&schema).unwrap();
    let percentile_field = percentile_expr.return_field(&schema).unwrap();
    let accumulator_args = AccumulatorArgs {
        return_field: Field::new("f", DataType::Float64, true).into(),
        schema: &schema,
        expr_fields: &[value_field, percentile_field],
        ignore_nulls: false,
        order_bys: &[],
        is_reversed: false,
        name: "approx_percentile_cont(f, 0.5)",
        is_distinct: false,
        exprs: &[value_expr, percentile_expr],
    };
    ApproxPercentileCont::new()
        .accumulator(accumulator_args)
        .unwrap()
}

fn stream_array(len: usize, null_stride: Option<usize>) -> ArrayRef {
    let values = (0..len)
        .map(|idx| {
            if null_stride.is_some_and(|stride| idx % stride == 0) {
                None
            } else {
                Some(idx as f64)
            }
        })
        .collect::<Vec<_>>();
    Arc::new(Float64Array::from(values)) as ArrayRef
}

/// Benchmark the sliding window cycle: retract + update + evaluate
fn sliding_window_bench(
    c: &mut Criterion,
    name: &str,
    window_size: usize,
    stream: &ArrayRef,
) {
    c.bench_function(name, |b| {
        b.iter_batched(
            || {
                let mut accumulator = prepare_accumulator();
                let initial = stream.slice(0, window_size);
                accumulator
                    .update_batch(std::slice::from_ref(&initial))
                    .unwrap();
                accumulator
            },
            |mut accumulator| {
                for slide in 0..SLIDES_PER_ITER {
                    let offset = slide * STEP_SIZE;
                    let retract = stream.slice(offset, STEP_SIZE);
                    let update = stream.slice(offset + window_size, STEP_SIZE);
                    accumulator
                        .retract_batch(std::slice::from_ref(&retract))
                        .unwrap();
                    accumulator
                        .update_batch(std::slice::from_ref(&update))
                        .unwrap();
                    black_box(accumulator.evaluate().unwrap());
                }
            },
            BatchSize::SmallInput,
        )
    });
}

fn grouped_adapter_benchmark(c: &mut Criterion) {
    let values = stream_array(ADAPTER_GROUPS, None);
    let group_indices: Vec<_> = (0..ADAPTER_GROUPS).collect();

    c.bench_function(
        "approx_percentile_cont/groups_accumulator_adapter/8192_groups",
        |b| {
            b.iter_batched(
                || GroupsAccumulatorAdapter::new(|| Ok(prepare_approx_accumulator())),
                |mut accumulator| {
                    accumulator
                        .update_batch(
                            std::slice::from_ref(&values),
                            &group_indices,
                            None,
                            ADAPTER_GROUPS,
                        )
                        .unwrap();
                    black_box(accumulator);
                },
                BatchSize::SmallInput,
            );
        },
    );
}

fn grouped_adapter_multi_batch_benchmark(c: &mut Criterion) {
    let values = stream_array(MULTI_BATCH_GROUPS * BATCHES, None);
    let group_indices: Vec<_> = (0..MULTI_BATCH_GROUPS).collect();

    c.bench_function(
        "approx_percentile_cont/groups_accumulator_adapter/1024_groups_200_batches",
        |b| {
            b.iter(|| {
                let mut accumulator =
                    GroupsAccumulatorAdapter::new(|| Ok(prepare_approx_accumulator()));
                for batch in 0..BATCHES {
                    let values =
                        values.slice(batch * MULTI_BATCH_GROUPS, MULTI_BATCH_GROUPS);
                    accumulator
                        .update_batch(&[values], &group_indices, None, MULTI_BATCH_GROUPS)
                        .unwrap();
                }
                accumulator.evaluate(EmitTo::All).unwrap()
            });
        },
    );
}

fn percentile_cont_benchmark(c: &mut Criterion) {
    for window_size in WINDOW_SIZES {
        let stream_len = window_size + STEP_SIZE * SLIDES_PER_ITER;
        let stream_no_nulls = stream_array(stream_len, None);
        let stream_with_nulls = stream_array(stream_len, Some(10));

        sliding_window_bench(
            c,
            &format!(
                "percentile_cont sliding_window f64 no_nulls window_size={window_size}"
            ),
            window_size,
            &stream_no_nulls,
        );

        sliding_window_bench(
            c,
            &format!(
                "percentile_cont sliding_window f64 with_nulls window_size={window_size}"
            ),
            window_size,
            &stream_with_nulls,
        );
    }
}

criterion_group!(
    benches,
    percentile_cont_benchmark,
    grouped_adapter_benchmark,
    grouped_adapter_multi_batch_benchmark
);
criterion_main!(benches);
