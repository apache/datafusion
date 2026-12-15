// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Benchmarks [`BatchPartitioner`] with hash partitioning.

use std::hint::black_box;
use std::sync::Arc;

use arrow::array::{ArrayRef, Int64Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use datafusion_physical_expr::expressions::col;
use datafusion_physical_plan::metrics::Time;
use datafusion_physical_plan::repartition::BatchPartitioner;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

const BATCH_SIZE: usize = 8192;
/// Powers of two reduce a hash with a mask. The other counts cover both ways of
/// reducing by a multiplier: 12 and 48 have a 64-bit multiplier, and 14 and 56
/// need a 65-bit one.
const PARTITION_COUNTS: [usize; 5] = [12, 14, 16, 48, 56];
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
}

criterion_group!(benches, bench_hash_repartition);
criterion_main!(benches);
