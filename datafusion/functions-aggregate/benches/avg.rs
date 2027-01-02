// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::hint::black_box;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, BooleanArray, DurationNanosecondArray};
use arrow::datatypes::{DataType, DurationNanosecondType, Field, Schema, TimeUnit};
use arrow::util::bench_util::{create_boolean_array, create_primitive_array_with_seed};

use datafusion_expr::{
    Accumulator, AggregateUDFImpl, EmitTo, GroupsAccumulator, function::AccumulatorArgs,
};
use datafusion_functions_aggregate::average::Avg;
use datafusion_physical_expr::expressions::col;

use criterion::{
    BatchSize, BenchmarkId, Criterion, Throughput, criterion_group, criterion_main,
};

const BATCH_SIZE: usize = 8192;

/// Batches fed to one accumulator per iteration. Several batches are needed for
/// `GROUP BY` runs, otherwise each group is touched only once or twice per
/// iteration and per-group state allocation dominates the measurement.
const NUM_BATCHES: usize = 8;

fn with_accumulator_args<T>(f: impl FnOnce(AccumulatorArgs<'_>) -> T) -> T {
    let data_type = DataType::Duration(TimeUnit::Nanosecond);
    let expr_field = Arc::new(Field::new("f", data_type.clone(), true));
    let return_field = Arc::new(Field::new("avg", data_type, true));
    let schema = Arc::new(Schema::new(vec![Arc::clone(&expr_field)]));
    let exprs = [col("f", &schema).unwrap()];
    let args = AccumulatorArgs {
        return_field,
        schema: &schema,
        expr_fields: std::slice::from_ref(&expr_field),
        ignore_nulls: false,
        order_bys: &[],
        is_reversed: false,
        name: "AVG(f)",
        is_distinct: false,
        exprs: &exprs,
    };
    f(args)
}

fn prepare_scalar_accumulator() -> Box<dyn Accumulator> {
    with_accumulator_args(|args| Avg::new().accumulator(args).unwrap())
}

fn prepare_groups_accumulator() -> Box<dyn GroupsAccumulator> {
    with_accumulator_args(|args| Avg::new().create_groups_accumulator(args).unwrap())
}

/// Distinct seeded batches so the timed loop streams data instead of re-reading
/// one cache-hot array. `create_primitive_array_with_seed` fills values across
/// the whole `i64` range, so these benchmarks measure magnitude rather than
/// plausible durations; [`duration_batches_realistic`] covers those.
fn duration_batches(null_pct: f32) -> Vec<ArrayRef> {
    (0..NUM_BATCHES)
        .map(|seed| {
            Arc::new(create_primitive_array_with_seed::<DurationNanosecondType>(
                BATCH_SIZE,
                null_pct,
                seed as u64,
            )) as ArrayRef
        })
        .collect()
}

/// Nanoseconds in one year. `i64` nanoseconds span about ±292 years, so this is
/// the magnitude of a plausible duration column.
const REALISTIC_RANGE_NS: i128 = 365 * 86_400_000_000_000;

/// Batches of plausible durations in `±1 year`, without nulls. The full-range
/// batches above exercise the widened accumulator at its extremes; these keep
/// every sum inside `i64`, so `duration_avg` takes its `i64` fast path instead
/// of the 128-bit division.
///
/// The generator is deterministic, so the bound is measured rather than assumed:
/// over the 65,536 rows timed here the scalar sum is 1.4e18, the largest
/// 16-group sum 2.0e18 and the largest 4096-group sum 3.5e17, all below
/// `i64::MAX` (9.2e18). At `±100 years` the 4096-group sums reach 3.2e19 and the
/// fast path is missed.
fn duration_batches_realistic() -> Vec<ArrayRef> {
    (0..NUM_BATCHES)
        .map(|seed| {
            let values: Vec<Option<i64>> = (0..BATCH_SIZE)
                .map(|i| {
                    let mixed = mix_u64(seed * BATCH_SIZE + i) as i128;
                    let signed = mixed % (2 * REALISTIC_RANGE_NS + 1);
                    Some((signed - REALISTIC_RANGE_NS) as i64)
                })
                .collect();
            Arc::new(DurationNanosecondArray::from(values)) as ArrayRef
        })
        .collect()
}

/// Deterministic 64-bit mixer (SplitMix64 finalizer) so power-of-two moduli do
/// not collapse to sequential or constant-stride patterns.
fn mix_u64(i: usize) -> u64 {
    let mut x = (i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    x ^= x >> 30;
    x = x.wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

/// Deterministic pseudo-random group indices in `0..num_groups`.
fn group_indices(len: usize, num_groups: usize) -> Vec<usize> {
    (0..len)
        .map(|i| (mix_u64(i) as usize) % num_groups)
        .collect()
}

/// Deterministic permutation of `0..num_groups`, so merged states do not land
/// on groups in the order they are stored.
fn shuffled_indices(num_groups: usize) -> Vec<usize> {
    let mut indices: Vec<usize> = (0..num_groups).collect();
    for i in (1..num_groups).rev() {
        let j = (mix_u64(i) as usize) % (i + 1);
        indices.swap(i, j);
    }
    indices
}

fn bench_scalar(c: &mut Criterion) {
    let mut group = c.benchmark_group("avg duration scalar update_batch");
    group.throughput(Throughput::Elements((BATCH_SIZE * NUM_BATCHES) as u64));

    for (label, batches) in [
        ("no_nulls", duration_batches(0.0)),
        ("30pct_nulls", duration_batches(0.3)),
        ("no_nulls_realistic", duration_batches_realistic()),
    ] {
        group.bench_function(label, |b| {
            b.iter_batched_ref(
                prepare_scalar_accumulator,
                |acc| {
                    for values in &batches {
                        acc.update_batch(std::slice::from_ref(values)).unwrap();
                    }
                    black_box(acc);
                },
                BatchSize::SmallInput,
            )
        });
    }

    group.finish();

    let batches = duration_batches(0.0);
    let values = &batches[0];

    // Finalizing one scalar is O(1), so a rows/s figure would be meaningless.
    // `PerIteration` keeps one pre-populated accumulator alive at a time; the
    // setup cost is excluded from the measurement either way.
    let mut group = c.benchmark_group("avg duration scalar evaluate");
    group.bench_function("1_batch", |b| {
        b.iter_batched_ref(
            || {
                let mut acc = prepare_scalar_accumulator();
                acc.update_batch(std::slice::from_ref(values)).unwrap();
                acc
            },
            |acc| black_box(acc.evaluate().unwrap()),
            BatchSize::PerIteration,
        )
    });
    group.finish();

    // Merging a scalar state rebuilds the running sum from `Decimal128` partials.
    let states: Vec<ArrayRef> = {
        let mut acc = prepare_scalar_accumulator();
        for values in &batches {
            acc.update_batch(std::slice::from_ref(values)).unwrap();
        }
        acc.state()
            .unwrap()
            .into_iter()
            .map(|state| state.to_array().unwrap())
            .collect()
    };

    let mut group = c.benchmark_group("avg duration scalar merge_batch");
    group.throughput(Throughput::Elements(1));
    group.bench_function("1_state", |b| {
        b.iter_batched_ref(
            prepare_scalar_accumulator,
            |acc| {
                acc.merge_batch(&states).unwrap();
                black_box(acc);
            },
            BatchSize::SmallInput,
        )
    });
    group.finish();
}

fn bench_groups(c: &mut Criterion) {
    let batches_no_nulls = duration_batches(0.0);
    let batches_30pct_nulls = duration_batches(0.3);
    let filter: BooleanArray = create_boolean_array(BATCH_SIZE, 0.0, 0.5);

    let mut group = c.benchmark_group("avg duration groups update_batch");
    group.throughput(Throughput::Elements((BATCH_SIZE * NUM_BATCHES) as u64));

    for num_groups in [16usize, 4096] {
        let indices = group_indices(BATCH_SIZE, num_groups);

        for (label, batches, opt_filter) in [
            ("no_nulls", &batches_no_nulls, None),
            ("30pct_nulls", &batches_30pct_nulls, None),
            ("filter", &batches_no_nulls, Some(&filter)),
        ] {
            group.bench_function(BenchmarkId::new(label, num_groups), |b| {
                b.iter_batched_ref(
                    prepare_groups_accumulator,
                    |acc| {
                        for values in batches {
                            acc.update_batch(
                                std::slice::from_ref(values),
                                &indices,
                                opt_filter,
                                num_groups,
                            )
                            .unwrap();
                        }
                        black_box(acc);
                    },
                    BatchSize::SmallInput,
                )
            });
        }
    }

    group.finish();

    // Finalization cost depends on the number of groups and on whether the sum
    // fits `i64`, which is the branch `duration_avg` takes. `iter_batched_ref`
    // only times the routine, and `PerIteration` keeps one pre-populated
    // accumulator alive at a time.
    let batches_realistic = duration_batches_realistic();
    let mut group = c.benchmark_group("avg duration groups evaluate");

    for (label, num_groups, batches) in [
        ("16", 16usize, &batches_no_nulls),
        ("4096", 4096usize, &batches_no_nulls),
        ("4096_realistic", 4096usize, &batches_realistic),
    ] {
        let indices = group_indices(BATCH_SIZE, num_groups);

        group.throughput(Throughput::Elements(num_groups as u64));
        group.bench_function(BenchmarkId::from_parameter(label), |b| {
            b.iter_batched_ref(
                || {
                    let mut acc = prepare_groups_accumulator();
                    for values in batches {
                        acc.update_batch(
                            std::slice::from_ref(values),
                            &indices,
                            None,
                            num_groups,
                        )
                        .unwrap();
                    }
                    acc
                },
                |acc| black_box(acc.evaluate(EmitTo::All).unwrap()),
                BatchSize::PerIteration,
            )
        });
    }

    group.finish();

    // Merging partial states, as the final phase of a two-phase `GROUP BY` does.
    let mut group = c.benchmark_group("avg duration groups merge_batch");

    for num_groups in [16usize, 4096] {
        let update_indices = group_indices(BATCH_SIZE, num_groups);
        let merge_indices = shuffled_indices(num_groups);
        let states: Vec<ArrayRef> = {
            let mut partial = prepare_groups_accumulator();
            for values in &batches_no_nulls {
                partial
                    .update_batch(
                        std::slice::from_ref(values),
                        &update_indices,
                        None,
                        num_groups,
                    )
                    .unwrap();
            }
            partial.state(EmitTo::All).unwrap()
        };
        // One merge is timed per iteration, so resize the group vectors in setup
        // to keep their allocation out of the measurement.
        let empty_states: Vec<ArrayRef> = states.iter().map(|s| s.slice(0, 0)).collect();

        group.throughput(Throughput::Elements(num_groups as u64));
        group.bench_function(BenchmarkId::from_parameter(num_groups), |b| {
            b.iter_batched_ref(
                || {
                    let mut acc = prepare_groups_accumulator();
                    acc.merge_batch(&empty_states, &[], num_groups).unwrap();
                    acc
                },
                |acc| {
                    acc.merge_batch(&states, &merge_indices, num_groups)
                        .unwrap();
                    black_box(acc);
                },
                BatchSize::SmallInput,
            )
        });
    }

    group.finish();
}

criterion_group!(benches, bench_scalar, bench_groups);
criterion_main!(benches);
