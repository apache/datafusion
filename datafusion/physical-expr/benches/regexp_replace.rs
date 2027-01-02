// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! `regexp_replace` with a constant pattern, replacement and flags.
//!
//! Evaluates a [`ScalarFunctionExpr`] instead of calling the function directly,
//! so that state the function keeps between batches is part of the measurement.

use std::hint::black_box;
use std::sync::Arc;

use arrow::array::StringViewArray;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use criterion::{Criterion, criterion_group, criterion_main};
use datafusion_common::ScalarValue;
use datafusion_common::config::ConfigOptions;
use datafusion_physical_expr::expressions::{Column, Literal};
use datafusion_physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

const ROWS: usize = 8192;

/// The pattern of ClickBench Q28.
const URL_DOMAIN: &str = r"^https?://(?:www\.)?([^/]+)/.*$";

fn bench_replace(
    c: &mut Criterion,
    name: &str,
    values: impl Iterator<Item = String>,
    literals: &[&str],
) {
    let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8View, true)]));
    let values = Arc::new(StringViewArray::from_iter_values(values));
    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![values]).unwrap();

    let mut args: Vec<Arc<dyn PhysicalExpr>> = vec![Arc::new(Column::new("s", 0))];
    for literal in literals {
        let value = ScalarValue::Utf8View(Some(literal.to_string()));
        args.push(Arc::new(Literal::new(value)));
    }
    let expr = ScalarFunctionExpr::try_new(
        datafusion_functions::regex::regexp_replace(),
        args,
        &schema,
        Arc::new(ConfigOptions::new()),
    )
    .unwrap();

    let id = format!("regexp_replace_static {name} {}", batch.num_rows());
    c.bench_function(&id, |b| {
        b.iter(|| black_box(expr.evaluate(black_box(&batch)).unwrap()))
    });
}

fn criterion_benchmark(c: &mut Criterion) {
    // Well predicted: every row matches. The small batch shows the cost per batch.
    for rows in [64, ROWS] {
        let urls = (0..rows).map(|i| {
            format!("https://www.subdomain-{i:04}.example.com/path/to/page?id={i}")
        });
        bench_replace(c, "url_extract", urls, &[URL_DOMAIN, r"\1"]);
    }

    // Poorly predicted: random mix of matches and lengths.
    let mut rng = StdRng::seed_from_u64(42);
    let mixed = (0..ROWS).map(|_| match rng.random_range(0..4) {
        0 => format!("http://a{}.co/x", rng.random_range(0..99)),
        1 => format!(
            "https://www.long-domain-{}.example.org/some/long/path",
            rng.random_range(0..9999)
        ),
        2 => format!("plain-unmatched-long-string-{}", rng.random_range(0..9999)),
        _ => format!("short-{}", rng.random_range(0..99)),
    });
    bench_replace(c, "mixed_extract", mixed, &[URL_DOMAIN, r"\1"]);

    let pairs = (0..ROWS).map(|i| format!("item_{i} {i} next_{} {}", i + 1, i * 2));
    bench_replace(
        c,
        "capture_global",
        pairs,
        &[r"(\w+)\s+(\d+)", r"\2 \1", "g"],
    );
}

criterion_group!(benches, criterion_benchmark);
criterion_main!(benches);
