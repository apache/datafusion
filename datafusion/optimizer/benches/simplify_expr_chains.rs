// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Microbenchmarks for `ExprSimplifier` on long binary operator chains
//! (e.g., left-leaning `OR`-of-`AND`s with and without common factors).

use arrow::datatypes::{DataType, Field, Schema};
use criterion::{BatchSize, BenchmarkId, Criterion, criterion_group, criterion_main};
use datafusion_common::DFSchema;
use datafusion_expr::simplify::SimplifyContext;
use datafusion_expr::{Expr, col, lit};
use datafusion_optimizer::simplify_expressions::ExprSimplifier;
use std::hint::black_box;
use std::sync::Arc;

fn utf8_schema() -> Arc<DFSchema> {
    Arc::new(
        DFSchema::try_from(Schema::new(vec![
            Field::new("a", DataType::Utf8, false),
            Field::new("b", DataType::Utf8, false),
        ]))
        .unwrap(),
    )
}

fn int_schema() -> Arc<DFSchema> {
    Arc::new(
        DFSchema::try_from(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
        ]))
        .unwrap(),
    )
}

fn simplifier(schema: Arc<DFSchema>) -> ExprSimplifier {
    ExprSimplifier::new(SimplifyContext::builder().with_schema(schema).build())
}

/// `(a = 'x0' AND b = 'y0') OR (a = 'x1' AND b = 'y1') OR ...`
fn or_of_conjunctions_disjoint(n: usize) -> Expr {
    (0..n)
        .map(|i| {
            col("a")
                .eq(lit(format!("x{i}")))
                .and(col("b").eq(lit(format!("y{i}"))))
        })
        .reduce(Expr::or)
        .unwrap()
}

/// `(a = 1 AND b = 0) OR (a = 1 AND b = 1) OR ...`
fn or_of_conjunctions_common_factor(n: usize) -> Expr {
    (0..n)
        .map(|i| col("a").eq(lit(1i64)).and(col("b").eq(lit(i as i64))))
        .reduce(Expr::or)
        .unwrap()
}

fn bench_or_of_conjunctions_disjoint(c: &mut Criterion) {
    let mut group = c.benchmark_group("simplify_expr_chains/or_of_conjunctions_disjoint");
    let simplifier = simplifier(utf8_schema());
    for n in [300usize, 600] {
        let expr = or_of_conjunctions_disjoint(n);
        group.bench_with_input(BenchmarkId::from_parameter(n), &expr, |b, expr| {
            b.iter_batched(
                || expr.clone(),
                |expr| black_box(simplifier.simplify(expr).unwrap()),
                BatchSize::SmallInput,
            )
        });
    }
    group.finish();
}

fn bench_or_of_conjunctions_common_factor(c: &mut Criterion) {
    let mut group =
        c.benchmark_group("simplify_expr_chains/or_of_conjunctions_common_factor");
    let simplifier = simplifier(int_schema());
    for n in [300usize, 600] {
        let expr = or_of_conjunctions_common_factor(n);
        group.bench_with_input(BenchmarkId::from_parameter(n), &expr, |b, expr| {
            b.iter_batched(
                || expr.clone(),
                |expr| black_box(simplifier.simplify(expr).unwrap()),
                BatchSize::SmallInput,
            )
        });
    }
    group.finish();
}

fn bench_small_baseline(c: &mut Criterion) {
    let mut group = c.benchmark_group("simplify_expr_chains/small_baseline");
    let simplifier = simplifier(utf8_schema());
    let expr = col("a").eq(lit("x0")).and(col("b").eq(lit("y0")));
    group.bench_function("single_and", |b| {
        b.iter_batched(
            || expr.clone(),
            |expr| black_box(simplifier.simplify(expr).unwrap()),
            BatchSize::SmallInput,
        )
    });
    group.finish();
}

criterion_group!(
    benches,
    bench_or_of_conjunctions_disjoint,
    bench_or_of_conjunctions_common_factor,
    bench_small_baseline,
);
criterion_main!(benches);
