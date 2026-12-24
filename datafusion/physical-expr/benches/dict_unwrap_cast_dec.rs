// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! What the decimal `IN` comparison costs when the `CAST` stays on a
//! dictionary-encoded `Decimal128(38, 24)` column, against the shape the
//! unwrap-cast rewrite produces instead.
//!
//! `cast_on_column` is `CAST(c AS Decimal256(44, 24)) IN (4, 5, 6, 7)` — the
//! form the planner emits for `c IN (4, 5, 6, 7)` before #27810, which casts
//! every row to `Decimal256`. `literal_in_dict` is the rewritten `c IN
//! (Dictionary(Int32, Decimal128(4)), …)`, which compares under the dictionary
//! and leaves no cast on the column.
//!
//! Four targets keep both sides an `InListExpr`: the planner expands a
//! two-element `IN` into `OR`-ed equalities, so only a longer list exercises the
//! set-membership path the rewrite actually changes.

use std::hint::black_box;
use std::sync::Arc;

use arrow::array::{ArrayRef, Decimal128Array, DictionaryArray, Int32Array};
use arrow::datatypes::{DataType, Field, Int32Type, Schema, i256};
use arrow::record_batch::RecordBatch;
use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use datafusion_common::ScalarValue;
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::expressions::{Column, InListExpr, Literal, cast};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

const ROWS: usize = 8192;
const CARDINALITIES: [usize; 3] = [10, 256, 8192];
/// The decimal column's value type: matches `dict_prices` in `simplify_expr.slt`.
const PRECISION: u8 = 38;
const SCALE: i8 = 24;
/// `IN (4, 5, 6, 7)`, matching four keys on the `0..cardinality` grid.
const TARGETS: [i128; 4] = [4, 5, 6, 7];

fn unit() -> i128 {
    10_i128.pow(SCALE as u32)
}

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

/// A dictionary column whose value type is `Decimal128(38, 24)`; the distinct
/// values are the integers `0..cardinality` scaled to decimal.
fn dict_batch(cardinality: usize, random: bool) -> (Schema, RecordBatch) {
    let values =
        Decimal128Array::from_iter_values((0..cardinality as i128).map(|k| k * unit()))
            .with_precision_and_scale(PRECISION, SCALE)
            .unwrap();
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

/// `CAST(c AS Decimal256(44, 24)) IN (4, 5, 6, 7)`.
fn cast_on_column(schema: &Schema) -> Arc<dyn PhysicalExpr> {
    let column = Arc::new(Column::new("c", 0)) as Arc<dyn PhysicalExpr>;
    let casted = cast(column, schema, DataType::Decimal256(44, SCALE)).unwrap();
    let list = TARGETS
        .iter()
        .map(|t| {
            Arc::new(Literal::new(ScalarValue::Decimal256(
                Some(i256::from_i128(t * unit())),
                44,
                SCALE,
            ))) as Arc<dyn PhysicalExpr>
        })
        .collect::<Vec<_>>();
    Arc::new(InListExpr::try_new(casted, list, false, schema).unwrap())
}

/// `c IN (Dictionary(Int32, Decimal128(4)), …, Dictionary(Int32, Decimal128(7)))`.
fn literal_in_dict(schema: &Schema) -> Arc<dyn PhysicalExpr> {
    let column = Arc::new(Column::new("c", 0)) as Arc<dyn PhysicalExpr>;
    let list = TARGETS
        .iter()
        .map(|t| {
            Arc::new(Literal::new(ScalarValue::Dictionary(
                Box::new(DataType::Int32),
                Box::new(ScalarValue::Decimal128(Some(t * unit()), PRECISION, SCALE)),
            ))) as Arc<dyn PhysicalExpr>
        })
        .collect::<Vec<_>>();
    Arc::new(InListExpr::try_new(column, list, false, schema).unwrap())
}

fn benchmark(c: &mut Criterion) {
    for random in [false, true] {
        let shape = if random { "rand" } else { "seq" };
        for cardinality in CARDINALITIES {
            let (schema, batch) = dict_batch(cardinality, random);
            let mut group = c.benchmark_group(format!("dict_dec_in/{shape}"));
            for (name, expr) in [
                ("cast_on_column", cast_on_column(&schema)),
                ("literal_in_dict", literal_in_dict(&schema)),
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
