// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Physical planning plus statistics for narrow queries on wide Parquet
//! tables.
//!
//! Each case plans `SELECT c0 FROM t WHERE c0 > 5` (and a 10% projection)
//! over a listing table of 8 files, then computes the plan statistics. It
//! runs with `collect_statistics` on (the Parquet footer gives statistics
//! for every column) and off (every column is unknown).

use std::hint::black_box;
use std::sync::Arc;

use arrow::array::{ArrayRef, Int64Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema};
use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use datafusion::execution::context::SessionContext;
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
use datafusion::prelude::{ParquetReadOptions, SessionConfig};
use parquet::arrow::ArrowWriter;
use tempfile::TempDir;
use tokio::runtime::Runtime;

const FILES: usize = 8;
const ROWS: i64 = 16;

fn write_table(dir: &TempDir, width: usize) {
    let schema = Arc::new(Schema::new(
        (0..width)
            .map(|i| Field::new(format!("c{i}"), DataType::Int64, true))
            .collect::<Vec<_>>(),
    ));
    for f in 0..FILES {
        let columns: Vec<ArrayRef> = (0..width)
            .map(|c| {
                let base = (f * width + c) as i64;
                Arc::new(Int64Array::from_iter_values(base..base + ROWS)) as ArrayRef
            })
            .collect();
        let batch = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
        let file =
            std::fs::File::create(dir.path().join(format!("{f}.parquet"))).unwrap();
        let mut writer = ArrowWriter::try_new(file, Arc::clone(&schema), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }
}

fn context(rt: &Runtime, dir: &TempDir, collect_statistics: bool) -> SessionContext {
    let config = SessionConfig::new().with_collect_statistics(collect_statistics);
    let ctx = SessionContext::new_with_config(config);
    rt.block_on(ctx.register_parquet(
        "t",
        dir.path().to_str().unwrap(),
        ParquetReadOptions::default(),
    ))
    .unwrap();
    ctx
}

fn plan_and_statistics(ctx: &SessionContext, rt: &Runtime, sql: &str) {
    rt.block_on(async {
        let plan = ctx
            .sql(sql)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        black_box(
            StatisticsContext::new()
                .compute(plan.as_ref(), &StatisticsArgs::new())
                .unwrap(),
        );
    });
}

fn bench(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    let mut group = c.benchmark_group("wide_table_statistics");
    group.sample_size(10);
    for width in [10, 1_000, 10_000] {
        let dir = TempDir::new().unwrap();
        write_table(&dir, width);
        let projected: Vec<String> =
            (0..(width / 10).max(1)).map(|i| format!("c{i}")).collect();
        let queries = [
            ("one_column", "SELECT c0 FROM t WHERE c0 > 5".to_string()),
            (
                "ten_percent",
                format!("SELECT {} FROM t WHERE c0 > 5", projected.join(", ")),
            ),
        ];
        for collect in [true, false] {
            let ctx = context(&rt, &dir, collect);
            let stats = if collect { "stats" } else { "no_stats" };
            for (name, sql) in &queries {
                // Warms the file statistics cache, as a repeated query would.
                plan_and_statistics(&ctx, &rt, sql);
                group.bench_with_input(
                    BenchmarkId::new(format!("{stats}/{name}"), width),
                    sql,
                    |b, sql| b.iter(|| plan_and_statistics(&ctx, &rt, sql)),
                );
            }
        }
    }
    group.finish();
}

criterion_group!(benches, bench);
criterion_main!(benches);
