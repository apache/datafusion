// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::hint::black_box;
use std::sync::Arc;

use arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray, StringViewArray};
use arrow::compute::SortOptions;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use criterion::{
    BatchSize, BenchmarkId, Criterion, Throughput, criterion_group, criterion_main,
};
use datafusion_common::ScalarValue;
use datafusion_execution::TaskContext;
use datafusion_physical_expr::expressions::col;
use datafusion_physical_expr::{
    LexOrdering, Partitioning, PhysicalExpr, PhysicalSortExpr, RangePartitioning,
    SplitPoint,
};
use datafusion_physical_plan::metrics::Time;
use datafusion_physical_plan::repartition::{
    BatchPartitioner, RangeExpr, RepartitionExec,
};
use datafusion_physical_plan::test::TestMemoryExec;
use datafusion_physical_plan::{ExecutionPlan, collect_partitioned};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

const BATCH_SIZE: usize = 8192;
const PARTITION_COUNTS: [usize; 7] = [8, 16, 32, 64, 128, 256, 512];
const HASH_PARTITION_COUNTS: [usize; 4] = [4, 8, 32, 128];
const HASH_INPUT_PARTITIONS: usize = 4;
const HASH_BATCHES_PER_PARTITION: usize = 32;
const SEED: u64 = 42;

fn create_hash_partitions() -> (SchemaRef, Vec<Vec<RecordBatch>>) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Int64, false),
        Field::new("payload", DataType::Utf8View, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from_iter_values(0..BATCH_SIZE as i64)) as ArrayRef,
            Arc::new(StringViewArray::from_iter_values(
                (0..BATCH_SIZE).map(|i| format!("payload-{i:016}")),
            )) as ArrayRef,
        ],
    )
    .unwrap();
    let partitions = (0..HASH_INPUT_PARTITIONS)
        .map(|_| vec![batch.clone(); HASH_BATCHES_PER_PARTITION])
        .collect();
    (schema, partitions)
}

fn hash_repartition_plan(
    schema: &SchemaRef,
    partitions: &[Vec<RecordBatch>],
    output_partitions: usize,
) -> Arc<dyn ExecutionPlan> {
    let input =
        TestMemoryExec::try_new_exec(partitions, Arc::clone(schema), None).unwrap();
    Arc::new(
        RepartitionExec::try_new(
            input,
            Partitioning::Hash(vec![col("key", schema).unwrap()], output_partitions),
        )
        .unwrap(),
    )
}

fn bench_hash_repartition_utf8_view(c: &mut Criterion) {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let context = Arc::new(TaskContext::default());
    let (schema, partitions) = create_hash_partitions();
    let mut group = c.benchmark_group("hash_repartition_utf8_view");
    group.throughput(Throughput::Elements(
        (BATCH_SIZE * HASH_BATCHES_PER_PARTITION * HASH_INPUT_PARTITIONS) as u64,
    ));

    for output_partitions in HASH_PARTITION_COUNTS {
        group.bench_with_input(
            BenchmarkId::new("partitions", output_partitions),
            &output_partitions,
            |b, &output_partitions| {
                b.iter_batched(
                    || hash_repartition_plan(&schema, &partitions, output_partitions),
                    |plan| {
                        black_box(
                            runtime
                                .block_on(collect_partitioned(plan, Arc::clone(&context)))
                                .unwrap(),
                        );
                    },
                    BatchSize::LargeInput,
                );
            },
        );
    }
    group.finish();
}

fn create_i64_uniform_batch(schema: &SchemaRef, max_val: i64) -> RecordBatch {
    let mut rng = StdRng::seed_from_u64(SEED);
    let key_values: Vec<i64> = (0..BATCH_SIZE)
        .map(|_| rng.random_range(0..max_val))
        .collect();
    let payload_values: Vec<i64> = (0..BATCH_SIZE).map(|i| i as i64).collect();

    RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(Int64Array::from(key_values)) as ArrayRef,
            Arc::new(Int64Array::from(payload_values)) as ArrayRef,
        ],
    )
    .unwrap()
}

fn create_i64_sequential_batch(schema: &SchemaRef, max_val: i64) -> RecordBatch {
    let key_values: Vec<i64> = (0..BATCH_SIZE)
        .map(|i| ((i as i64) * max_val) / (BATCH_SIZE as i64))
        .collect();
    let payload_values: Vec<i64> = (0..BATCH_SIZE).map(|i| i as i64).collect();

    RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(Int64Array::from(key_values)) as ArrayRef,
            Arc::new(Int64Array::from(payload_values)) as ArrayRef,
        ],
    )
    .unwrap()
}

fn create_utf8_uniform_batch(schema: &SchemaRef, max_val: usize) -> RecordBatch {
    let mut rng = StdRng::seed_from_u64(SEED);
    let key_strings: Vec<String> = (0..BATCH_SIZE)
        .map(|_| format!("key_{:010}", rng.random_range(0..max_val)))
        .collect();
    let payload_values: Vec<i64> = (0..BATCH_SIZE).map(|i| i as i64).collect();

    RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(StringArray::from_iter_values(
                key_strings.iter().map(String::as_str),
            )) as ArrayRef,
            Arc::new(Int64Array::from(payload_values)) as ArrayRef,
        ],
    )
    .unwrap()
}

fn create_composite_i64_batch(schema: &SchemaRef, max_val: i64) -> RecordBatch {
    let mut rng = StdRng::seed_from_u64(SEED);
    let key1_values: Vec<i64> = (0..BATCH_SIZE)
        .map(|_| rng.random_range(0..max_val))
        .collect();
    let key2_values: Vec<i64> = (0..BATCH_SIZE)
        .map(|_| rng.random_range(0..max_val))
        .collect();
    let payload_values: Vec<i64> = (0..BATCH_SIZE).map(|i| i as i64).collect();

    RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(Int64Array::from(key1_values)) as ArrayRef,
            Arc::new(Int64Array::from(key2_values)) as ArrayRef,
            Arc::new(Int64Array::from(payload_values)) as ArrayRef,
        ],
    )
    .unwrap()
}

fn bench_range_repartition_i64_uniform(c: &mut Criterion) {
    let mut group = c.benchmark_group("range_repartition_i64_uniform");
    group.throughput(Throughput::Elements(BATCH_SIZE as u64));

    let schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Int64, false),
        Field::new("payload", DataType::Int64, false),
    ]));

    let max_val = 1_000_000i64;
    let batch = create_i64_uniform_batch(&schema, max_val);

    for &num_partitions in &PARTITION_COUNTS {
        let ordering = LexOrdering::new(vec![PhysicalSortExpr::new(
            col("key", &schema).unwrap(),
            SortOptions::default(),
        )])
        .unwrap();

        let split_points: Vec<SplitPoint> = (1..num_partitions)
            .map(|i| {
                let val = (i as i64 * max_val) / (num_partitions as i64);
                SplitPoint::new(vec![ScalarValue::Int64(Some(val))])
            })
            .collect();

        let range_part = RangePartitioning::try_new(ordering, split_points).unwrap();

        group.bench_with_input(
            BenchmarkId::new("partitions", num_partitions),
            &num_partitions,
            |b, _| {
                let mut partitioner = BatchPartitioner::try_new_range_partitioner(
                    &range_part,
                    &schema,
                    Time::default(),
                )
                .unwrap();
                b.iter(|| {
                    partitioner
                        .partition(batch.clone(), |p, b| {
                            black_box((p, b));
                            Ok(())
                        })
                        .unwrap();
                });
            },
        );
    }
    group.finish();
}

fn bench_range_repartition_i64_sequential(c: &mut Criterion) {
    let mut group = c.benchmark_group("range_repartition_i64_sequential");
    group.throughput(Throughput::Elements(BATCH_SIZE as u64));

    let schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Int64, false),
        Field::new("payload", DataType::Int64, false),
    ]));

    let max_val = 1_000_000i64;
    let batch = create_i64_sequential_batch(&schema, max_val);

    for &num_partitions in &PARTITION_COUNTS {
        let ordering = LexOrdering::new(vec![PhysicalSortExpr::new(
            col("key", &schema).unwrap(),
            SortOptions::default(),
        )])
        .unwrap();

        let split_points: Vec<SplitPoint> = (1..num_partitions)
            .map(|i| {
                let val = (i as i64 * max_val) / (num_partitions as i64);
                SplitPoint::new(vec![ScalarValue::Int64(Some(val))])
            })
            .collect();

        let range_part = RangePartitioning::try_new(ordering, split_points).unwrap();

        group.bench_with_input(
            BenchmarkId::new("partitions", num_partitions),
            &num_partitions,
            |b, _| {
                let mut partitioner = BatchPartitioner::try_new_range_partitioner(
                    &range_part,
                    &schema,
                    Time::default(),
                )
                .unwrap();
                b.iter(|| {
                    partitioner
                        .partition(batch.clone(), |p, b| {
                            black_box((p, b));
                            Ok(())
                        })
                        .unwrap();
                });
            },
        );
    }
    group.finish();
}

fn bench_range_repartition_utf8_uniform(c: &mut Criterion) {
    let mut group = c.benchmark_group("range_repartition_utf8_uniform");
    group.throughput(Throughput::Elements(BATCH_SIZE as u64));

    let schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Utf8, false),
        Field::new("payload", DataType::Int64, false),
    ]));

    let max_val = 1_000_000usize;
    let batch = create_utf8_uniform_batch(&schema, max_val);

    for &num_partitions in &PARTITION_COUNTS {
        let ordering = LexOrdering::new(vec![PhysicalSortExpr::new(
            col("key", &schema).unwrap(),
            SortOptions::default(),
        )])
        .unwrap();

        let split_points: Vec<SplitPoint> = (1..num_partitions)
            .map(|i| {
                let val = (i * max_val) / num_partitions;
                SplitPoint::new(vec![ScalarValue::Utf8(Some(format!("key_{val:010}")))])
            })
            .collect();

        let range_part = RangePartitioning::try_new(ordering, split_points).unwrap();

        group.bench_with_input(
            BenchmarkId::new("partitions", num_partitions),
            &num_partitions,
            |b, _| {
                let mut partitioner = BatchPartitioner::try_new_range_partitioner(
                    &range_part,
                    &schema,
                    Time::default(),
                )
                .unwrap();
                b.iter(|| {
                    partitioner
                        .partition(batch.clone(), |p, b| {
                            black_box((p, b));
                            Ok(())
                        })
                        .unwrap();
                });
            },
        );
    }
    group.finish();
}

fn bench_range_repartition_composite_i64(c: &mut Criterion) {
    let mut group = c.benchmark_group("range_repartition_composite_i64");
    group.throughput(Throughput::Elements(BATCH_SIZE as u64));

    let schema = Arc::new(Schema::new(vec![
        Field::new("key1", DataType::Int64, false),
        Field::new("key2", DataType::Int64, false),
        Field::new("payload", DataType::Int64, false),
    ]));

    let max_val = 1_000_000i64;
    let batch = create_composite_i64_batch(&schema, max_val);

    for &num_partitions in &PARTITION_COUNTS {
        let ordering = LexOrdering::new(vec![
            PhysicalSortExpr::new(col("key1", &schema).unwrap(), SortOptions::default()),
            PhysicalSortExpr::new(col("key2", &schema).unwrap(), SortOptions::default()),
        ])
        .unwrap();

        let split_points: Vec<SplitPoint> = (1..num_partitions)
            .map(|i| {
                let val1 = (i as i64 * max_val) / (num_partitions as i64);
                let val2 = 0i64;
                SplitPoint::new(vec![
                    ScalarValue::Int64(Some(val1)),
                    ScalarValue::Int64(Some(val2)),
                ])
            })
            .collect();

        let range_part = RangePartitioning::try_new(ordering, split_points).unwrap();

        group.bench_with_input(
            BenchmarkId::new("partitions", num_partitions),
            &num_partitions,
            |b, _| {
                let mut partitioner = BatchPartitioner::try_new_range_partitioner(
                    &range_part,
                    &schema,
                    Time::default(),
                )
                .unwrap();
                b.iter(|| {
                    partitioner
                        .partition(batch.clone(), |p, b| {
                            black_box((p, b));
                            Ok(())
                        })
                        .unwrap();
                });
            },
        );
    }
    group.finish();
}

fn bench_range_expr_routing_i64(c: &mut Criterion) {
    let mut group = c.benchmark_group("range_expr_routing_i64");
    group.throughput(Throughput::Elements(BATCH_SIZE as u64));

    let schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Int64, false),
        Field::new("payload", DataType::Int64, false),
    ]));

    let max_val = 1_000_000i64;
    let batch = create_i64_uniform_batch(&schema, max_val);

    for &num_partitions in &PARTITION_COUNTS {
        let col_expr = col("key", &schema).unwrap();
        let ordering = LexOrdering::new(vec![PhysicalSortExpr::new(
            Arc::clone(&col_expr),
            SortOptions::default(),
        )])
        .unwrap();

        let split_points: Vec<SplitPoint> = (1..num_partitions)
            .map(|i| {
                let val = (i as i64 * max_val) / (num_partitions as i64);
                SplitPoint::new(vec![ScalarValue::Int64(Some(val))])
            })
            .collect();

        let range_part = RangePartitioning::try_new(ordering, split_points).unwrap();
        let range_expr =
            RangeExpr::try_new_with_schema(vec![col_expr], &range_part, &batch.schema())
                .unwrap();

        group.bench_with_input(
            BenchmarkId::new("partitions", num_partitions),
            &num_partitions,
            |b, _| {
                b.iter(|| {
                    let res = range_expr.evaluate(&batch).unwrap();
                    black_box(res);
                });
            },
        );
    }
    group.finish();
}

fn bench_range_partitioner_construction(c: &mut Criterion) {
    let mut group = c.benchmark_group("range_partitioner_construction");

    let schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Int64, false),
        Field::new("payload", DataType::Int64, false),
    ]));

    let max_val = 1_000_000i64;

    for &num_partitions in &PARTITION_COUNTS {
        let ordering = LexOrdering::new(vec![PhysicalSortExpr::new(
            col("key", &schema).unwrap(),
            SortOptions::default(),
        )])
        .unwrap();

        let split_points: Vec<SplitPoint> = (1..num_partitions)
            .map(|i| {
                let val = (i as i64 * max_val) / (num_partitions as i64);
                SplitPoint::new(vec![ScalarValue::Int64(Some(val))])
            })
            .collect();

        let range_part = RangePartitioning::try_new(ordering, split_points).unwrap();

        group.bench_with_input(
            BenchmarkId::new("partitions", num_partitions),
            &num_partitions,
            |b, _| {
                b.iter(|| {
                    let partitioner = BatchPartitioner::try_new_range_partitioner(
                        black_box(&range_part),
                        black_box(&schema),
                        Time::default(),
                    )
                    .unwrap();
                    black_box(partitioner);
                });
            },
        );
    }
    group.finish();
}

criterion_group!(
    benches,
    bench_hash_repartition_utf8_view,
    bench_range_repartition_i64_uniform,
    bench_range_repartition_i64_sequential,
    bench_range_repartition_utf8_uniform,
    bench_range_repartition_composite_i64,
    bench_range_expr_routing_i64,
    bench_range_partitioner_construction
);
criterion_main!(benches);
