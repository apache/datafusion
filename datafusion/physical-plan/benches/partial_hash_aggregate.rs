// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Benchmarks for partial hash aggregation across clustered, wide-key,
//! bounded-random, unique-random, skewed unique-tail, skewed bounded-tail,
//! Zipf, repeated sorted chunks, and multi-column key distributions.

use std::hint::black_box;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{ArrayRef, Int64Array, StringViewArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use criterion::{Criterion, criterion_group, criterion_main};
use datafusion_execution::TaskContext;
use datafusion_functions_aggregate::sum::sum_udaf;
use datafusion_physical_expr::aggregate::AggregateExprBuilder;
use datafusion_physical_expr::expressions::col;
use datafusion_physical_plan::aggregates::{
    AggregateExec, AggregateMode, GroupClusteringMode, PhysicalGroupBy,
};
use datafusion_physical_plan::test::TestMemoryExec;
use datafusion_physical_plan::{ExecutionPlan, collect};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use tokio::runtime::Runtime;

const BATCH_SIZE: usize = 8192;

fn int_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]))
}

fn string_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("k", DataType::Utf8View, false),
        Field::new("v", DataType::Int64, false),
    ]))
}

fn multi_col_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("k1", DataType::Int64, false),
        Field::new("k2", DataType::Utf8View, false),
        Field::new("v", DataType::Int64, false),
    ]))
}

fn wide_key_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("k1", DataType::Int64, false),
        Field::new("k2", DataType::Int64, false),
        Field::new("k3", DataType::Utf8View, false),
        Field::new("k4", DataType::Utf8View, false),
        Field::new("v", DataType::Int64, false),
    ]))
}

fn clustered_int_batches(total_rows: usize, rows_per_key: usize) -> Vec<RecordBatch> {
    let schema = int_schema();
    (0..total_rows)
        .step_by(BATCH_SIZE)
        .map(|start| {
            let end = (start + BATCH_SIZE).min(total_rows);
            let len = end - start;
            let keys: ArrayRef = Arc::new(Int64Array::from_iter_values(
                (start..end).map(|r| (r / rows_per_key) as i64),
            ));
            let vals: ArrayRef = Arc::new(Int64Array::from(vec![1_i64; len]));
            RecordBatch::try_new(Arc::clone(&schema), vec![keys, vals]).unwrap()
        })
        .collect()
}

fn clustered_string_batches(total_rows: usize, rows_per_key: usize) -> Vec<RecordBatch> {
    let schema = string_schema();
    (0..total_rows)
        .step_by(BATCH_SIZE)
        .map(|start| {
            let end = (start + BATCH_SIZE).min(total_rows);
            let len = end - start;
            let keys: ArrayRef = Arc::new(StringViewArray::from_iter_values(
                (start..end).map(|r| format!("order-{:08}-payload", r / rows_per_key)),
            ));
            let vals: ArrayRef = Arc::new(Int64Array::from(vec![1_i64; len]));
            RecordBatch::try_new(Arc::clone(&schema), vec![keys, vals]).unwrap()
        })
        .collect()
}

fn clustered_multi_col_batches(
    total_rows: usize,
    rows_per_key: usize,
) -> Vec<RecordBatch> {
    let schema = multi_col_schema();
    (0..total_rows)
        .step_by(BATCH_SIZE)
        .map(|start| {
            let end = (start + BATCH_SIZE).min(total_rows);
            let len = end - start;
            let k1: ArrayRef = Arc::new(Int64Array::from_iter_values(
                (start..end).map(|r| (r / rows_per_key) as i64),
            ));
            let k2: ArrayRef = Arc::new(StringViewArray::from_iter_values(
                (start..end).map(|r| format!("cat_{}", (r / rows_per_key) % 16)),
            ));
            let vals: ArrayRef = Arc::new(Int64Array::from(vec![1_i64; len]));
            RecordBatch::try_new(Arc::clone(&schema), vec![k1, k2, vals]).unwrap()
        })
        .collect()
}

fn clustered_wide_key_batches(
    total_rows: usize,
    rows_per_key: usize,
) -> Vec<RecordBatch> {
    let schema = wide_key_schema();
    (0..total_rows)
        .step_by(BATCH_SIZE)
        .map(|start| {
            let end = (start + BATCH_SIZE).min(total_rows);
            let len = end - start;
            let k1: ArrayRef = Arc::new(Int64Array::from_iter_values(
                (start..end).map(|r| (r / rows_per_key) as i64),
            ));
            let k2: ArrayRef = Arc::new(Int64Array::from_iter_values(
                (start..end).map(|r| ((r / rows_per_key) % 997) as i64),
            ));
            let k3: ArrayRef =
                Arc::new(StringViewArray::from_iter_values((start..end).map(|r| {
                    format!("region-{:04}-segment", (r / rows_per_key) % 256)
                })));
            let k4: ArrayRef =
                Arc::new(StringViewArray::from_iter_values((start..end).map(|r| {
                    format!("order-key-{:08}-wide-suffix", r / rows_per_key)
                })));
            let vals: ArrayRef = Arc::new(Int64Array::from(vec![1_i64; len]));
            RecordBatch::try_new(Arc::clone(&schema), vec![k1, k2, k3, k4, vals]).unwrap()
        })
        .collect()
}

fn repeated_sorted_chunks_batches(
    num_chunks: usize,
    keys_per_chunk: usize,
    rows_per_key: usize,
) -> Vec<RecordBatch> {
    let schema = int_schema();
    let chunk_rows = keys_per_chunk * rows_per_key;
    let mut batches = Vec::with_capacity(num_chunks * chunk_rows.div_ceil(BATCH_SIZE));
    for _ in 0..num_chunks {
        for start in (0..chunk_rows).step_by(BATCH_SIZE) {
            let end = (start + BATCH_SIZE).min(chunk_rows);
            let len = end - start;
            let keys: ArrayRef = Arc::new(Int64Array::from_iter_values(
                (start..end).map(|r| (r / rows_per_key) as i64),
            ));
            let vals: ArrayRef = Arc::new(Int64Array::from(vec![1_i64; len]));
            batches.push(
                RecordBatch::try_new(Arc::clone(&schema), vec![keys, vals]).unwrap(),
            );
        }
    }
    batches
}

fn uniform_random_int_batches(total_rows: usize, domain: i64) -> Vec<RecordBatch> {
    let schema = int_schema();
    let mut rng = StdRng::seed_from_u64(42);
    (0..total_rows)
        .step_by(BATCH_SIZE)
        .map(|start| {
            let end = (start + BATCH_SIZE).min(total_rows);
            let len = end - start;
            let keys: ArrayRef = Arc::new(Int64Array::from_iter_values(
                (0..len).map(|_| rng.random_range(0..domain)),
            ));
            let vals: ArrayRef = Arc::new(Int64Array::from(vec![1_i64; len]));
            RecordBatch::try_new(Arc::clone(&schema), vec![keys, vals]).unwrap()
        })
        .collect()
}

fn skewed_unique_tail_batches(total_rows: usize) -> Vec<RecordBatch> {
    let schema = int_schema();
    let mut rng = StdRng::seed_from_u64(7);
    let mut next_unique = 1_i64;
    (0..total_rows)
        .step_by(BATCH_SIZE)
        .map(|start| {
            let end = (start + BATCH_SIZE).min(total_rows);
            let len = end - start;
            let keys: ArrayRef =
                Arc::new(Int64Array::from_iter_values((0..len).map(|_| {
                    if rng.random_ratio(4, 5) {
                        0
                    } else {
                        let k = next_unique;
                        next_unique += 1;
                        k
                    }
                })));
            let vals: ArrayRef = Arc::new(Int64Array::from(vec![1_i64; len]));
            RecordBatch::try_new(Arc::clone(&schema), vec![keys, vals]).unwrap()
        })
        .collect()
}

fn skewed_bounded_tail_batches(total_rows: usize, tail_domain: i64) -> Vec<RecordBatch> {
    let schema = int_schema();
    let mut rng = StdRng::seed_from_u64(17);
    (0..total_rows)
        .step_by(BATCH_SIZE)
        .map(|start| {
            let end = (start + BATCH_SIZE).min(total_rows);
            let len = end - start;
            let keys: ArrayRef =
                Arc::new(Int64Array::from_iter_values((0..len).map(|_| {
                    if rng.random_ratio(4, 5) {
                        0
                    } else {
                        1 + rng.random_range(0..tail_domain)
                    }
                })));
            let vals: ArrayRef = Arc::new(Int64Array::from(vec![1_i64; len]));
            RecordBatch::try_new(Arc::clone(&schema), vec![keys, vals]).unwrap()
        })
        .collect()
}

fn zipf_int_batches(total_rows: usize, domain: usize) -> Vec<RecordBatch> {
    let schema = int_schema();
    let mut cdf = Vec::with_capacity(domain);
    let mut acc = 0.0_f64;
    for rank in 1..=domain {
        acc += 1.0 / (rank as f64);
        cdf.push(acc);
    }
    for v in &mut cdf {
        *v /= acc;
    }
    let mut rng = StdRng::seed_from_u64(29);
    (0..total_rows)
        .step_by(BATCH_SIZE)
        .map(|start| {
            let end = (start + BATCH_SIZE).min(total_rows);
            let len = end - start;
            let keys: ArrayRef =
                Arc::new(Int64Array::from_iter_values((0..len).map(|_| {
                    let u: f64 = rng.random_range(0.0..1.0);
                    cdf.partition_point(|&p| p < u).min(domain - 1) as i64
                })));
            let vals: ArrayRef = Arc::new(Int64Array::from(vec![1_i64; len]));
            RecordBatch::try_new(Arc::clone(&schema), vec![keys, vals]).unwrap()
        })
        .collect()
}

fn build_partial_plan(
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
    group_cols: &[&str],
) -> Arc<AggregateExec> {
    let input =
        TestMemoryExec::try_new_exec(&[batches], Arc::clone(&schema), None).unwrap();
    let group_exprs = group_cols
        .iter()
        .map(|&name| (col(name, &schema).unwrap(), name.to_string()))
        .collect();
    let aggr = Arc::new(
        AggregateExprBuilder::new(sum_udaf(), vec![col("v", &schema).unwrap()])
            .schema(Arc::clone(&schema))
            .alias("sum_v")
            .build()
            .unwrap(),
    );
    let plan = AggregateExec::try_new(
        AggregateMode::Partial,
        PhysicalGroupBy::new_single(group_exprs),
        vec![aggr],
        vec![None],
        input,
        schema,
    )
    .unwrap();
    assert_eq!(plan.group_clustering_mode(), &GroupClusteringMode::None);
    Arc::new(plan)
}

fn build_two_stage_plan(
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
    group_cols: &[&str],
) -> Arc<dyn ExecutionPlan> {
    let partial = build_partial_plan(Arc::clone(&schema), batches, group_cols);
    let group_exprs = group_cols
        .iter()
        .map(|&name| (col(name, &schema).unwrap(), name.to_string()))
        .collect();
    let group_by = PhysicalGroupBy::new_single(group_exprs).as_final();
    let aggr = partial.aggr_expr().to_vec();
    let final_agg = AggregateExec::try_new(
        AggregateMode::Final,
        group_by,
        aggr,
        vec![None],
        partial,
        schema,
    )
    .unwrap();
    Arc::new(final_agg)
}

fn bench_partial_hash_aggregate(c: &mut Criterion) {
    let runtime = Runtime::new().unwrap();
    let mut group = c.benchmark_group("partial_hash_aggregate");
    group.sample_size(10);
    group.warm_up_time(Duration::from_millis(250));
    group.measurement_time(Duration::from_secs(2));

    type PlanBuilder = Box<dyn Fn() -> Arc<dyn ExecutionPlan>>;
    let cases: Vec<(&str, PlanBuilder)> = vec![
        (
            "partial_clustered_int_1m_groups",
            Box::new(|| {
                build_partial_plan(
                    int_schema(),
                    clustered_int_batches(4_194_304, 4),
                    &["k"],
                )
            }),
        ),
        (
            "partial_clustered_utf8view_256k_groups",
            Box::new(|| {
                build_partial_plan(
                    string_schema(),
                    clustered_string_batches(1_048_576, 4),
                    &["k"],
                )
            }),
        ),
        (
            "partial_clustered_multi_col_256k_groups",
            Box::new(|| {
                build_partial_plan(
                    multi_col_schema(),
                    clustered_multi_col_batches(1_048_576, 4),
                    &["k1", "k2"],
                )
            }),
        ),
        (
            "partial_clustered_wide_key_256k_groups",
            Box::new(|| {
                build_partial_plan(
                    wide_key_schema(),
                    clustered_wide_key_batches(1_048_576, 4),
                    &["k1", "k2", "k3", "k4"],
                )
            }),
        ),
        (
            "partial_random_bounded_10k_groups",
            Box::new(|| {
                build_partial_plan(
                    int_schema(),
                    uniform_random_int_batches(1_048_576, 10_000),
                    &["k"],
                )
            }),
        ),
        (
            "partial_random_bounded_80k_groups",
            Box::new(|| {
                build_partial_plan(
                    int_schema(),
                    uniform_random_int_batches(1_048_576, 80_000),
                    &["k"],
                )
            }),
        ),
        (
            "partial_random_unique_1m_rows",
            Box::new(|| {
                build_partial_plan(
                    int_schema(),
                    uniform_random_int_batches(1_048_576, 100_000_000),
                    &["k"],
                )
            }),
        ),
        (
            "partial_skewed_long_tail_2m_rows",
            Box::new(|| {
                build_partial_plan(
                    int_schema(),
                    skewed_unique_tail_batches(2_097_152),
                    &["k"],
                )
            }),
        ),
        (
            "two_stage_clustered_int_1m_groups",
            Box::new(|| {
                build_two_stage_plan(
                    int_schema(),
                    clustered_int_batches(4_194_304, 4),
                    &["k"],
                )
            }),
        ),
        (
            "two_stage_random_bounded_10k_groups",
            Box::new(|| {
                build_two_stage_plan(
                    int_schema(),
                    uniform_random_int_batches(1_048_576, 10_000),
                    &["k"],
                )
            }),
        ),
        (
            "two_stage_skewed_bounded_tail_10k",
            Box::new(|| {
                build_two_stage_plan(
                    int_schema(),
                    skewed_bounded_tail_batches(1_048_576, 10_000),
                    &["k"],
                )
            }),
        ),
        (
            "two_stage_zipf_20k",
            Box::new(|| {
                build_two_stage_plan(
                    int_schema(),
                    zipf_int_batches(1_048_576, 20_000),
                    &["k"],
                )
            }),
        ),
        (
            "two_stage_repeated_sorted_chunks_32k",
            Box::new(|| {
                build_two_stage_plan(
                    int_schema(),
                    repeated_sorted_chunks_batches(16, 32_768, 4),
                    &["k"],
                )
            }),
        ),
    ];

    for (name, build_plan) in cases {
        let mut plan: Option<Arc<dyn ExecutionPlan>> = None;
        group.bench_function(name, |b| {
            let plan = plan.get_or_insert_with(&build_plan);
            b.iter(|| {
                black_box(
                    runtime
                        .block_on(collect(
                            Arc::clone(plan),
                            Arc::new(TaskContext::default()),
                        ))
                        .unwrap(),
                )
            });
        });
    }

    group.finish();
}

criterion_group!(benches, bench_partial_hash_aggregate);
criterion_main!(benches);
