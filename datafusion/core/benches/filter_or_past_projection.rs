// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Benchmarks a filter with many `(a = .. AND b IN (..)) OR ..` branches on
//! columns computed in a subquery projection, against the same filter on plain
//! columns. Pushing such a filter below the projection copies the projected
//! expressions into every branch (see
//! <https://github.com/apache/datafusion/issues/27631>).
//!
//! `computed` starts the `OR` with a computed column, so common subexpression
//! elimination can still compute that column once per row. `computed_after_plain`
//! starts it with a branch on a plain column, so every copy is evaluated.
//! `computed_all_match` uses branches that together match every row, so a
//! filter evaluated below the projection removes nothing.

use arrow::array::{RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use datafusion::datasource::MemTable;
use datafusion::physical_plan::collect;
use datafusion::physical_plan::execution_plan::reset_plan_states;
use datafusion::prelude::SessionContext;
use std::hint::black_box;
use std::sync::Arc;
use tokio::runtime::Runtime;

const NUM_BATCHES: usize = 4;
const BATCH_SIZE: usize = 8192;
const NUM_SERVICES: usize = 500;
const NUM_TOPICS: usize = 50;
const BRANCH_COUNTS: [usize; 3] = [3, 10, 50];

fn service(i: usize) -> String {
    format!("svc-{}", i % NUM_SERVICES)
}

fn topic(i: usize) -> String {
    format!("topic-{}", i % NUM_TOPICS)
}

/// Registers `tags_t` (one `key:value,...` string column) and `plain_t` (the
/// same values already split into `a` and `b`).
fn create_context() -> SessionContext {
    let tags_schema =
        Arc::new(Schema::new(vec![Field::new("tags", DataType::Utf8, false)]));
    let plain_schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Utf8, false),
        Field::new("b", DataType::Utf8, false),
    ]));

    let mut tags_batches = Vec::with_capacity(NUM_BATCHES);
    let mut plain_batches = Vec::with_capacity(NUM_BATCHES);
    for batch in 0..NUM_BATCHES {
        let rows = (batch * BATCH_SIZE..(batch + 1) * BATCH_SIZE).collect::<Vec<_>>();
        let tags = StringArray::from_iter_values(rows.iter().map(|&i| {
            format!(
                "env:prod,service:{},topic:{},version:v1",
                service(i),
                topic(i / NUM_SERVICES)
            )
        }));
        let a = StringArray::from_iter_values(rows.iter().map(|&i| service(i)));
        let b =
            StringArray::from_iter_values(rows.iter().map(|&i| topic(i / NUM_SERVICES)));
        tags_batches.push(
            RecordBatch::try_new(Arc::clone(&tags_schema), vec![Arc::new(tags)]).unwrap(),
        );
        plain_batches.push(
            RecordBatch::try_new(
                Arc::clone(&plain_schema),
                vec![Arc::new(a), Arc::new(b)],
            )
            .unwrap(),
        );
    }

    let ctx = SessionContext::new();
    ctx.register_table(
        "tags_t",
        Arc::new(MemTable::try_new(tags_schema, vec![tags_batches]).unwrap()),
    )
    .unwrap();
    ctx.register_table(
        "plain_t",
        Arc::new(MemTable::try_new(plain_schema, vec![plain_batches]).unwrap()),
    )
    .unwrap();
    ctx
}

fn or_predicate(branches: usize) -> String {
    (0..branches)
        .map(|i| {
            format!(
                "(a = '{}' AND b IN ('{}', '{}'))",
                service(i),
                topic(i),
                topic(i + 1)
            )
        })
        .collect::<Vec<_>>()
        .join(" OR ")
}

/// Like [`or_predicate`], but every row matches one of the branches: each
/// branch takes a share of the services and all the topics. Each branch also
/// has a topic no row has, so the branches share no condition that the
/// optimizer could take out of the `OR`.
fn all_match_predicate(branches: usize) -> String {
    (0..branches)
        .map(|branch| {
            let services = (branch..NUM_SERVICES)
                .step_by(branches)
                .map(|i| format!("'{}'", service(i)))
                .collect::<Vec<_>>()
                .join(", ");
            let topics = (0..NUM_TOPICS)
                .map(topic)
                .chain([format!("none-{branch}")])
                .map(|t| format!("'{t}'"))
                .collect::<Vec<_>>()
                .join(", ");
            format!("(a IN ({services}) AND b IN ({topics}))")
        })
        .collect::<Vec<_>>()
        .join(" OR ")
}

fn computed_query_with_predicate(predicate: &str) -> String {
    format!(
        "SELECT a, b FROM ( \
           SELECT split_part(split_part(tags, 'service:', 2), ',', 1) AS a, \
                  split_part(split_part(tags, 'topic:', 2), ',', 1) AS b, \
                  tags \
           FROM tags_t \
         ) WHERE {predicate}"
    )
}

fn computed_query(branches: usize) -> String {
    computed_query_with_predicate(&or_predicate(branches))
}

fn computed_after_plain_query(branches: usize) -> String {
    computed_query_with_predicate(&format!("tags = '' OR {}", or_predicate(branches)))
}

fn computed_all_match_query(branches: usize) -> String {
    computed_query_with_predicate(&all_match_predicate(branches))
}

fn plain_query(branches: usize) -> String {
    format!("SELECT a, b FROM plain_t WHERE {}", or_predicate(branches))
}

fn criterion_benchmark(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    let ctx = create_context();

    let queries = [
        ("computed", computed_query as fn(usize) -> String),
        ("computed_after_plain", computed_after_plain_query),
        ("computed_all_match", computed_all_match_query),
        ("plain", plain_query),
    ];

    let mut group = c.benchmark_group("filter_or_past_projection");
    group.sample_size(10);
    for (name, query) in queries {
        for branches in BRANCH_COUNTS {
            let sql = query(branches);

            group.bench_function(
                BenchmarkId::new(format!("plan/{name}"), branches),
                |b| {
                    b.iter(|| {
                        let plan = rt
                            .block_on(async {
                                ctx.sql(&sql).await?.create_physical_plan().await
                            })
                            .unwrap();
                        black_box(plan)
                    })
                },
            );

            let plan = rt
                .block_on(async { ctx.sql(&sql).await?.create_physical_plan().await })
                .unwrap();
            group.bench_function(
                BenchmarkId::new(format!("execute/{name}"), branches),
                |b| {
                    b.iter(|| {
                        let plan = reset_plan_states(Arc::clone(&plan)).unwrap();
                        black_box(rt.block_on(collect(plan, ctx.task_ctx())).unwrap())
                    })
                },
            );
        }
    }
    group.finish();
}

criterion_group!(benches, criterion_benchmark);
criterion_main!(benches);
