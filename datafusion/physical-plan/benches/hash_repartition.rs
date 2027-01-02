// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Benchmarks hash partitioning in [`BatchPartitioner`] and [`RepartitionExec`].

use std::hint::black_box;
use std::sync::Arc;

use arrow::array::{ArrayRef, Int64Array, RecordBatch, StringViewArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use criterion::{
    BatchSize, BenchmarkId, Criterion, Throughput, criterion_group, criterion_main,
};
use datafusion_execution::TaskContext;
use datafusion_physical_expr::Partitioning;
use datafusion_physical_expr::expressions::col;
use datafusion_physical_plan::metrics::Time;
use datafusion_physical_plan::repartition::{BatchPartitioner, RepartitionExec};
use datafusion_physical_plan::test::TestMemoryExec;
use datafusion_physical_plan::{ExecutionPlan, collect_partitioned};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

const BATCH_SIZE: usize = 8192;
/// Powers of two reduce a hash with a mask. The other counts cover both ways of
/// reducing by a multiplier: 12 and 48 have a 64-bit multiplier, and 14 and 56
/// need a 65-bit one.
const PARTITION_COUNTS: [usize; 5] = [12, 14, 16, 48, 56];
const EXEC_OUTPUT_PARTITIONS: [usize; 4] = [4, 8, 32, 128];
const EXEC_INPUT_PARTITIONS: [usize; 2] = [1, 4];
const EXEC_BATCHES: usize = 128;
const SEED: u64 = 42;

fn create_batch(schema: &SchemaRef, keys: Vec<i64>) -> RecordBatch {
    let payload: Vec<i64> = (0..BATCH_SIZE as i64).collect();
    RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(Int64Array::from(keys)) as ArrayRef,
            Arc::new(Int64Array::from(payload)) as ArrayRef,
        ],
    )
    .unwrap()
}

fn create_exec_batch(schema: &SchemaRef, keys: Vec<i64>) -> RecordBatch {
    RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(Int64Array::from(keys)) as ArrayRef,
            Arc::new(StringViewArray::from_iter_values(
                (0..BATCH_SIZE).map(|i| format!("payload-{i:016}")),
            )) as ArrayRef,
        ],
    )
    .unwrap()
}

fn repartition_plan(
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

fn bench_hash_repartition(c: &mut Criterion) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Int64, false),
        Field::new("payload", DataType::Int64, false),
    ]));

    let mut rng = StdRng::seed_from_u64(SEED);
    // Random keys spread rows over all partitions in no predictable order, and
    // a constant key sends every row to the same partition
    let inputs = [
        (
            "random",
            create_batch(&schema, (0..BATCH_SIZE).map(|_| rng.random()).collect()),
        ),
        ("constant", create_batch(&schema, vec![42; BATCH_SIZE])),
    ];

    for (name, batch) in &inputs {
        let mut group = c.benchmark_group(format!("hash_repartition_{name}"));
        group.throughput(Throughput::Elements(BATCH_SIZE as u64));
        for num_partitions in PARTITION_COUNTS {
            group.bench_with_input(
                BenchmarkId::new("partitions", num_partitions),
                &num_partitions,
                |b, &num_partitions| {
                    let mut partitioner = BatchPartitioner::new_hash_partitioner(
                        vec![col("key", &schema).unwrap()],
                        num_partitions,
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

    let exec_schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Int64, false),
        Field::new("payload", DataType::Utf8View, false),
    ]));
    let mut rng = StdRng::seed_from_u64(SEED);
    let exec_inputs = [
        (
            "random",
            create_exec_batch(
                &exec_schema,
                (0..BATCH_SIZE).map(|_| rng.random()).collect(),
            ),
        ),
        (
            "constant",
            create_exec_batch(&exec_schema, vec![42; BATCH_SIZE]),
        ),
    ];
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let context = Arc::new(TaskContext::default());
    for (name, batch) in &exec_inputs {
        for input_partitions in EXEC_INPUT_PARTITIONS {
            let batches_per_partition = EXEC_BATCHES / input_partitions;
            let partitions = (0..input_partitions)
                .map(|_| vec![batch.clone(); batches_per_partition])
                .collect::<Vec<_>>();
            let mut group = c.benchmark_group(format!(
                "hash_repartition_exec_{name}_{input_partitions}_inputs"
            ));
            group.throughput(Throughput::Elements((BATCH_SIZE * EXEC_BATCHES) as u64));
            for output_partitions in EXEC_OUTPUT_PARTITIONS {
                group.bench_with_input(
                    BenchmarkId::new("partitions", output_partitions),
                    &output_partitions,
                    |b, &output_partitions| {
                        b.iter_batched(
                            || {
                                repartition_plan(
                                    &exec_schema,
                                    &partitions,
                                    output_partitions,
                                )
                            },
                            |plan| {
                                black_box(
                                    runtime
                                        .block_on(collect_partitioned(
                                            plan,
                                            Arc::clone(&context),
                                        ))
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
    }
}

criterion_group!(benches, bench_hash_repartition);
criterion_main!(benches);
