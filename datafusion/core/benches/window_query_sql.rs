// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

mod data_utils;

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use data_utils::create_table_provider;
use datafusion::arrow::{
    array::{
        Array, ArrayRef, AsArray, DictionaryArray, Int32Array, ListArray, StructArray,
    },
    buffer::OffsetBuffer,
    datatypes::{Field, Int32Type, Int64Type, UInt64Type},
    record_batch::RecordBatch,
};
use datafusion::catalog::MemTable;
use datafusion::error::Result;
use datafusion::execution::context::{SessionConfig, SessionContext};
use datafusion::physical_plan::displayable;
use datafusion::prelude::col;
use parking_lot::Mutex;
use std::hint::black_box;
use std::sync::Arc;
use tokio::runtime::Runtime;

#[expect(clippy::needless_pass_by_value)]
fn query(ctx: Arc<Mutex<SessionContext>>, rt: &Runtime, sql: &str) {
    let df = rt.block_on(ctx.lock().sql(sql)).unwrap();
    black_box(rt.block_on(df.collect()).unwrap());
}

fn create_context(
    partitions_len: usize,
    array_len: usize,
    batch_size: usize,
) -> Result<Arc<Mutex<SessionContext>>> {
    let ctx = SessionContext::new();
    let provider = create_table_provider(partitions_len, array_len, batch_size)?;
    ctx.register_table("t", provider)?;
    Ok(Arc::new(Mutex::new(ctx)))
}

fn criterion_benchmark(c: &mut Criterion) {
    let partitions_len = 8;
    let array_len = 1024 * 1024;
    let batch_size = 8 * 1024;
    let ctx = create_context(partitions_len, array_len, batch_size).unwrap();
    let rt = Runtime::new().unwrap();

    c.bench_function("window empty over, aggregate functions", |b| {
        b.iter(|| {
            query(
                ctx.clone(),
                &rt,
                "SELECT \
                    MAX(f64) OVER (), \
                    MIN(f32) OVER (), \
                    SUM(u64_narrow) OVER () \
                FROM t",
            )
        })
    });

    c.bench_function("window empty over, built-in functions", |b| {
        b.iter(|| {
            query(
                ctx.clone(),
                &rt,
                "SELECT \
                    FIRST_VALUE(f64) OVER (), \
                    LAST_VALUE(f32) OVER (), \
                    NTH_VALUE(u64_narrow, 50) OVER () \
                FROM t",
            )
        })
    });

    c.bench_function("window order by, aggregate functions", |b| {
        b.iter(|| {
            query(
                ctx.clone(),
                &rt,
                "SELECT \
                    MAX(f64) OVER (ORDER BY u64_narrow), \
                    MIN(f32) OVER (ORDER BY u64_narrow DESC), \
                    SUM(u64_narrow) OVER (ORDER BY u64_narrow ASC) \
                FROM t",
            )
        })
    });

    c.bench_function("window order by, built-in functions", |b| {
        b.iter(|| {
            query(
                ctx.clone(),
                &rt,
                "SELECT \
                  FIRST_VALUE(f64) OVER (ORDER BY u64_narrow), \
                  LAST_VALUE(f32) OVER (ORDER BY u64_narrow DESC), \
                  NTH_VALUE(u64_narrow, 50) OVER (ORDER BY u64_narrow ASC) \
                FROM t",
            )
        })
    });

    c.bench_function("window partition by, u64_wide, aggregate functions", |b| {
        b.iter(|| {
            query(
                ctx.clone(),
                &rt,
                "SELECT \
                  MAX(f64) OVER (PARTITION BY u64_wide), \
                  MIN(f32) OVER (PARTITION BY u64_wide), \
                  SUM(u64_narrow) OVER (PARTITION BY u64_wide) \
                FROM t",
            )
        })
    });

    c.bench_function(
        "window partition by, u64_narrow, aggregate functions",
        |b| {
            b.iter(|| {
                query(
                    ctx.clone(),
                    &rt,
                    "SELECT \
                  MAX(f64) OVER (PARTITION BY u64_narrow), \
                  MIN(f32) OVER (PARTITION BY u64_narrow), \
                  SUM(u64_narrow) OVER (PARTITION BY u64_narrow) \
                FROM t",
                )
            })
        },
    );

    c.bench_function("window partition by, u64_wide, built-in functions", |b| {
        b.iter(|| {
            query(
                ctx.clone(),
                &rt,
                "SELECT \
                  FIRST_VALUE(f64) OVER (PARTITION BY u64_wide), \
                  LAST_VALUE(f32) OVER (PARTITION BY u64_wide), \
                  NTH_VALUE(u64_narrow, 50) OVER (PARTITION BY u64_wide) \
                FROM t",
            )
        })
    });

    c.bench_function("window partition by, u64_narrow, built-in functions", |b| {
        b.iter(|| {
            query(
                ctx.clone(),
                &rt,
                "SELECT \
                  FIRST_VALUE(f64) OVER (PARTITION BY u64_narrow), \
                  LAST_VALUE(f32) OVER (PARTITION BY u64_narrow), \
                  NTH_VALUE(u64_narrow, 50) OVER (PARTITION BY u64_narrow) \
                FROM t",
            )
        })
    });

    c.bench_function(
        "window partition and order by, u64_wide, aggregate functions",
        |b| {
            b.iter(|| {
                query(
                    ctx.clone(),
                    &rt,
                    "SELECT \
                        MAX(f64) OVER (PARTITION BY u64_wide ORDER by f64), \
                        MIN(f32) OVER (PARTITION BY u64_wide ORDER by f64), \
                        SUM(u64_narrow) OVER (PARTITION BY u64_wide ORDER by f64) \
                    FROM t",
                )
            })
        },
    );

    c.bench_function(
        "window partition and order by, u64_narrow, aggregate functions",
        |b| {
            b.iter(|| {
                query(
                    ctx.clone(),
                    &rt,
                    "SELECT \
                        MAX(f64) OVER (PARTITION BY u64_narrow ORDER by f64), \
                        MIN(f32) OVER (PARTITION BY u64_narrow ORDER by f64), \
                        SUM(u64_narrow) OVER (PARTITION BY u64_narrow ORDER by f64) \
                    FROM t",
                )
            })
        },
    );

    c.bench_function(
        "window partition and order by, u64_wide, built-in functions",
        |b| {
            b.iter(|| {
                query(
                    ctx.clone(),
                    &rt,
                    "SELECT \
                        FIRST_VALUE(f64) OVER (PARTITION BY u64_wide ORDER by f64), \
                        LAST_VALUE(f32) OVER (PARTITION BY u64_wide ORDER by f64), \
                        NTH_VALUE(u64_narrow, 50) OVER (PARTITION BY u64_wide ORDER by f64) \
                    FROM t",
                )
            })
        },
    );

    c.bench_function(
        "window partition and order by, u64_narrow, built-in functions",
        |b| {
            b.iter(|| {
                query(
                    ctx.clone(),
                    &rt,
                    "SELECT \
                        FIRST_VALUE(f64) OVER (PARTITION BY u64_narrow ORDER by f64), \
                        LAST_VALUE(f32) OVER (PARTITION BY u64_narrow ORDER by f64), \
                        NTH_VALUE(u64_narrow, 50) OVER (PARTITION BY u64_narrow ORDER by f64) \
                    FROM t",
                )
            })
        },
    );
}

#[derive(Clone, Copy)]
enum PeerKeys {
    Primitive,
    Repeated,
    Distinct,
    Nulls,
    Independent,
    Wrapped,
}

const PEER_ROWS: usize = 262_144;
const PEER_BATCH_SIZE: usize = 4096;

fn peer_context(
    keys: PeerKeys,
    rows: usize,
    batch_size: usize,
    list_size: usize,
    partitions: usize,
    composite: bool,
) -> Result<Arc<Mutex<SessionContext>>> {
    let mut batches = Vec::new();
    for start in (0..rows).step_by(batch_size) {
        let key: ArrayRef = match keys {
            PeerKeys::Primitive => Arc::new(Int32Array::from_iter_values(
                (start..start + batch_size).map(|row| (row / 64) as i32),
            )),
            _ => {
                let (dictionary_keys, values) = match keys {
                    PeerKeys::Repeated | PeerKeys::Distinct => {
                        let values = (start..start + batch_size)
                            .map(|row| {
                                Some(match keys {
                                    PeerKeys::Repeated => (row / 64) as i32,
                                    _ => row as i32,
                                })
                            })
                            .collect::<Vec<_>>();
                        ((0..batch_size as i32).map(Some).collect::<Vec<_>>(), values)
                    }
                    _ => {
                        let reverse =
                            matches!(keys, PeerKeys::Independent | PeerKeys::Wrapped)
                                && (start / batch_size).is_multiple_of(2);
                        let null_key = i32::from(!reverse);
                        let values = if reverse {
                            vec![None, Some(7)]
                        } else {
                            vec![Some(7), None]
                        };
                        let dictionary_keys = (start * list_size
                            ..(start + batch_size) * list_size)
                            .map(|index| {
                                let bits =
                                    (index as u64).wrapping_mul(0x9e3779b97f4a7c15);
                                let missing =
                                    (bits ^ (bits >> 29)).count_ones().is_multiple_of(2);
                                if missing { None } else { Some(null_key) }
                            })
                            .collect::<Vec<_>>();
                        (dictionary_keys, values)
                    }
                };
                let child = Arc::new(DictionaryArray::<Int32Type>::try_new(
                    Int32Array::from(dictionary_keys),
                    Arc::new(Int32Array::from(values)),
                )?);
                Arc::new(ListArray::new(
                    Arc::new(Field::new("item", child.data_type().clone(), true)),
                    OffsetBuffer::from_lengths(std::iter::repeat_n(
                        list_size, batch_size,
                    )),
                    child,
                    None,
                ))
            }
        };
        let key: ArrayRef = if matches!(keys, PeerKeys::Wrapped) {
            Arc::new(StructArray::new(
                vec![Arc::new(Field::new("list", key.data_type().clone(), true))].into(),
                vec![key],
                None,
            ))
        } else {
            key
        };
        let secondary = Int32Array::from_iter_values(
            (start..start + batch_size)
                .map(|row| if composite { (row / 64) as i32 } else { 0 }),
        );
        // Keep each partition contiguous to exclude sorting from the workload.
        let partition = (start / (rows / partitions)) as i32;
        batches.push(RecordBatch::try_from_iter([
            ("k", key),
            ("s", Arc::new(secondary)),
            ("p", Arc::new(Int32Array::from_value(partition, batch_size))),
        ])?);
    }
    let mut ordering = Vec::new();
    if partitions > 1 {
        ordering.push(col("p").sort(true, false));
    }
    ordering.push(col("k").sort(true, false));
    if composite {
        ordering.push(col("s").sort(true, false));
    }
    let table = MemTable::try_new(batches[0].schema(), vec![batches])?
        .with_sort_order(vec![ordering]);
    let ctx = SessionContext::new_with_config(
        SessionConfig::new()
            .with_target_partitions(1)
            .with_batch_size(batch_size),
    );
    ctx.register_table("peers", Arc::new(table))?;
    Ok(Arc::new(Mutex::new(ctx)))
}

fn nested_window_peers(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    let mut group = c.benchmark_group("nested_window_peers");
    group.sample_size(10);
    group.throughput(Throughput::Elements(PEER_ROWS as u64));
    for (name, keys, width, partitions, composite) in [
        ("primitive", PeerKeys::Primitive, 1, 1, false),
        ("stable_nested", PeerKeys::Repeated, 1, 1, false),
        ("distinct_nested", PeerKeys::Distinct, 1, 1, false),
        ("mixed_nulls", PeerKeys::Nulls, 1, 1, false),
        ("wide_mixed_nulls", PeerKeys::Nulls, 32, 1, false),
        (
            "independent_dictionaries",
            PeerKeys::Independent,
            1,
            1,
            false,
        ),
        (
            "partitioned_dictionaries",
            PeerKeys::Independent,
            1,
            32,
            false,
        ),
        ("composite", PeerKeys::Nulls, 1, 1, true),
    ] {
        let ctx = peer_context(
            keys,
            PEER_ROWS,
            PEER_BATCH_SIZE,
            width,
            partitions,
            composite,
        )
        .unwrap();
        let partition = if partitions == 1 {
            ""
        } else {
            "PARTITION BY p "
        };
        let order = if composite { "k, s" } else { "k" };
        let over = format!("{partition}ORDER BY {order}");
        for (function, sql) in [
            (
                "groups",
                format!(
                    "SELECT count(*) OVER ({over} GROUPS BETWEEN CURRENT ROW AND CURRENT ROW) FROM peers"
                ),
            ),
            (
                "rank",
                format!(
                    "SELECT rank() OVER ({over} ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), dense_rank() OVER ({over} ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM peers"
                ),
            ),
            (
                "range_control",
                format!(
                    "SELECT count(*) OVER ({over} RANGE BETWEEN CURRENT ROW AND CURRENT ROW) FROM peers"
                ),
            ),
        ] {
            // Multi-key RANGE frames do not support nested ORDER BY types.
            if composite && function == "range_control" {
                continue;
            }
            let df = rt.block_on(ctx.lock().sql(&sql)).unwrap();
            let plan = rt.block_on(df.create_physical_plan()).unwrap();
            let plan_text = displayable(plan.as_ref()).indent(false).to_string();
            assert!(plan_text.contains("BoundedWindowAggExec"));
            assert!(
                !plan_text.contains("SortExec"),
                "{name}/{function}: {plan_text}"
            );
            let output = rt
                .block_on(datafusion::physical_plan::collect(
                    plan,
                    ctx.lock().task_ctx(),
                ))
                .unwrap();
            assert_eq!(
                output.iter().map(RecordBatch::num_rows).sum::<usize>(),
                PEER_ROWS
            );
            let mut row = 0;
            for batch in &output {
                for index in 0..batch.num_rows() {
                    let (size, rank, dense_rank) = match keys {
                        PeerKeys::Primitive | PeerKeys::Repeated => {
                            (64, row / 64 * 64 + 1, row / 64 + 1)
                        }
                        PeerKeys::Distinct => (1, row + 1, row + 1),
                        _ if composite => (64, row / 64 * 64 + 1, row / 64 + 1),
                        _ => (PEER_ROWS / partitions, 1, 1),
                    };
                    if function == "rank" {
                        assert_eq!(
                            batch.column(0).as_primitive::<UInt64Type>().value(index),
                            rank as u64
                        );
                        assert_eq!(
                            batch.column(1).as_primitive::<UInt64Type>().value(index),
                            dense_rank as u64
                        );
                    } else {
                        assert_eq!(
                            batch.column(0).as_primitive::<Int64Type>().value(index),
                            size as i64
                        );
                    }
                    row += 1;
                }
            }
            group.bench_with_input(BenchmarkId::new(name, function), &sql, |b, sql| {
                b.iter(|| query(Arc::clone(&ctx), &rt, sql));
            });
        }
    }
    group.finish();
}

fn wrapped_window_peers(c: &mut Criterion) {
    const ROWS: usize = 4096;
    let rt = Runtime::new().unwrap();
    let mut group = c.benchmark_group("wrapped_window_peers");
    group.sample_size(10);
    group.throughput(Throughput::Elements(ROWS as u64));
    for batch_size in [128, 512, 2048, 4096] {
        for width in [1, 32] {
            let ctx = peer_context(PeerKeys::Wrapped, ROWS, batch_size, width, 1, false)
                .unwrap();
            for (function, expression) in [
                (
                    "groups",
                    "count(*) OVER (ORDER BY k GROUPS BETWEEN CURRENT ROW AND CURRENT ROW)",
                ),
                (
                    "rank",
                    "rank() OVER (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)",
                ),
                (
                    "dense_rank",
                    "dense_rank() OVER (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)",
                ),
            ] {
                let sql = format!("SELECT {expression} FROM peers");
                let plan = rt
                    .block_on(
                        rt.block_on(ctx.lock().sql(&sql))
                            .unwrap()
                            .create_physical_plan(),
                    )
                    .unwrap();
                let text = displayable(plan.as_ref()).indent(false).to_string();
                assert!(text.contains("BoundedWindowAggExec"), "{text}");
                assert!(!text.contains("SortExec"), "{text}");
                let output = rt
                    .block_on(datafusion::physical_plan::collect(
                        plan,
                        ctx.lock().task_ctx(),
                    ))
                    .unwrap();
                assert_eq!(
                    output.iter().map(RecordBatch::num_rows).sum::<usize>(),
                    ROWS
                );
                for batch in output {
                    for row in 0..batch.num_rows() {
                        if function == "groups" {
                            assert_eq!(
                                batch.column(0).as_primitive::<Int64Type>().value(row),
                                ROWS as i64
                            );
                        } else {
                            assert_eq!(
                                batch.column(0).as_primitive::<UInt64Type>().value(row),
                                1
                            );
                        }
                    }
                }
                group.bench_with_input(
                    BenchmarkId::new(format!("batch{batch_size}_width{width}"), function),
                    &sql,
                    |b, sql| b.iter(|| query(Arc::clone(&ctx), &rt, sql)),
                );
            }
        }
    }
    group.finish();
}

criterion_group!(
    benches,
    criterion_benchmark,
    nested_window_peers,
    wrapped_window_peers
);
criterion_main!(benches);
