// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! What a comparison costs when the `CAST` stays on a dictionary-encoded
//! column, against the shape the unwrap-cast rewrite produces instead.
//!
//! `dict/*` is the pair the rewrite chooses between: `cast_on_column` is
//! `CAST(c AS Int64) = Int64(k)`, which materializes the dictionary for every
//! batch, and `literal_in_dict` is `c = Dictionary(Int32, Int32(k))`.
//! `plain/*` is the same comparison on an undictionaried `Int32` column, which
//! the rewrite does not change, so its two numbers should move together.
//!
//! `seq` cycles the keys in order and `rand` draws them from a seeded rng, so
//! each shape is measured on well- and poorly-predicted input.

use std::hint::black_box;
use std::sync::Arc;

use arrow::array::{ArrayRef, DictionaryArray, Int32Array};
use arrow::datatypes::{DataType, Field, Int32Type, Schema};
use arrow::record_batch::RecordBatch;
use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use datafusion_common::ScalarValue;
use datafusion_expr::Operator;
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::expressions::{BinaryExpr, Column, Literal, cast};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

const ROWS: usize = 8192;
/// 10 and 256 are where real dictionaries sit; 8192 is one distinct value per
/// row, the point where the encoding buys nothing.
const CARDINALITIES: [usize; 3] = [10, 256, 8192];
/// The value compared against. Matching one key in `cardinality` keeps the
/// selectivity tied to the grid rather than to a hand-picked rate.
const TARGET: i32 = 3;

fn keys(cardinality: usize, random: bool) -> Int32Array {
    if random {
        let mut rng = StdRng::seed_from_u64(27810);
        (0..ROWS)
            .map(|_| rng.random_range(0..cardinality as i32))
            .collect::<Vec<_>>()
            .into()
    } else {
        (0..ROWS)
            .map(|i| (i % cardinality) as i32)
            .collect::<Vec<_>>()
            .into()
    }
}

fn dict_batch(cardinality: usize, random: bool) -> (Schema, RecordBatch) {
    let values = Int32Array::from((0..cardinality as i32).collect::<Vec<_>>());
    let array: ArrayRef = Arc::new(
        DictionaryArray::<Int32Type>::try_new(
            keys(cardinality, random),
            Arc::new(values),
        )
        .unwrap(),
    );
    let schema = Schema::new(vec![Field::new("c", array.data_type().clone(), false)]);
    let batch = RecordBatch::try_new(Arc::new(schema.clone()), vec![array]).unwrap();
    (schema, batch)
}

fn plain_batch(cardinality: usize, random: bool) -> (Schema, RecordBatch) {
    let array: ArrayRef = Arc::new(keys(cardinality, random));
    let schema = Schema::new(vec![Field::new("c", DataType::Int32, false)]);
    let batch = RecordBatch::try_new(Arc::new(schema.clone()), vec![array]).unwrap();
    (schema, batch)
}

fn cast_on_column(schema: &Schema) -> Arc<dyn PhysicalExpr> {
    let column = Arc::new(Column::new("c", 0)) as Arc<dyn PhysicalExpr>;
    Arc::new(BinaryExpr::new(
        cast(column, schema, DataType::Int64).unwrap(),
        Operator::Eq,
        Arc::new(Literal::new(ScalarValue::Int64(Some(TARGET as i64)))),
    ))
}

fn literal_in_dict() -> Arc<dyn PhysicalExpr> {
    Arc::new(BinaryExpr::new(
        Arc::new(Column::new("c", 0)),
        Operator::Eq,
        Arc::new(Literal::new(ScalarValue::Dictionary(
            Box::new(DataType::Int32),
            Box::new(ScalarValue::Int32(Some(TARGET))),
        ))),
    ))
}

fn literal_plain() -> Arc<dyn PhysicalExpr> {
    Arc::new(BinaryExpr::new(
        Arc::new(Column::new("c", 0)),
        Operator::Eq,
        Arc::new(Literal::new(ScalarValue::Int32(Some(TARGET)))),
    ))
}

fn benchmark(c: &mut Criterion) {
    for random in [false, true] {
        let shape = if random { "rand" } else { "seq" };
        for cardinality in CARDINALITIES {
            let (schema, batch) = dict_batch(cardinality, random);
            let mut group = c.benchmark_group(format!("dict/{shape}"));
            for (name, expr) in [
                ("cast_on_column", cast_on_column(&schema)),
                ("literal_in_dict", literal_in_dict()),
            ] {
                group.bench_function(BenchmarkId::new(name, cardinality), |b| {
                    b.iter(|| expr.evaluate(black_box(&batch)).unwrap())
                });
            }
            group.finish();

            let (schema, batch) = plain_batch(cardinality, random);
            let mut group = c.benchmark_group(format!("plain/{shape}"));
            for (name, expr) in [
                ("cast_on_column", cast_on_column(&schema)),
                ("literal_plain", literal_plain()),
            ] {
                group.bench_function(BenchmarkId::new(name, cardinality), |b| {
                    b.iter(|| expr.evaluate(black_box(&batch)).unwrap())
                });
            }
            group.finish();
        }
    }
}

criterion_group!(benches, benchmark);
criterion_main!(benches);
