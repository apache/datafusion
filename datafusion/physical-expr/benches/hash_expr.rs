// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Hashing a physical expression, from shallow ones to deeply nested ones.

use std::hash::{BuildHasher, RandomState};
use std::hint::black_box;
use std::sync::Arc;

use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use datafusion_expr::Operator;
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::expressions::{BinaryExpr, Column, lit};

/// `a + 1 + ... + 1` with `depth` additions.
fn deep_sum(depth: usize) -> Arc<dyn PhysicalExpr> {
    let mut expr = Arc::new(Column::new("a", 0)) as Arc<dyn PhysicalExpr>;
    for _ in 0..depth {
        expr = Arc::new(BinaryExpr::new(expr, Operator::Plus, lit(1)));
    }
    expr
}

fn hash_expr(c: &mut Criterion) {
    let state = RandomState::new();
    let mut group = c.benchmark_group("hash_expr");
    for depth in [0, 2, 5, 20, 50, 200, 400] {
        let expr = deep_sum(depth);
        group.bench_with_input(BenchmarkId::new("depth", depth), &expr, |b, expr| {
            b.iter(|| state.hash_one(black_box(expr)))
        });
    }
    group.finish();
}

criterion_group!(benches, hash_expr);
criterion_main!(benches);
