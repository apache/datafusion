// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Measures how long a query takes to stop after it is cancelled.
//!
//! Queries in DataFusion should stop executing "quickly" after they are
//! cancelled (the output stream is dropped).
//!
//! The benchmark runs an anonymized real-world query over a synthetic,
//! anonymized version of a real-world dataset. Each iteration starts the
//! query, waits [`WAIT_TIME`], cancels it, and records the time from
//! `token.cancel()` until the Tokio runtime is fully dropped. Criterion
//! reports that latency, not the wall time of the iteration.
//!
//! The data lives in `$DATA_DIR/cancellation` (default `data/cancellation`,
//! relative to the `benchmarks` crate). The benchmark generates it on the
//! first run and reuses it afterwards.
//!
//! ```shell
//! cargo bench --bench cancellation
//! ```

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use arrow::array::Array;
use arrow::datatypes::DataType;
use arrow::record_batch::RecordBatch;
use criterion::{Criterion, SamplingMode, criterion_group, criterion_main};
use datafusion::common::{Result, ScalarValue};
use datafusion::datasource::file_format::FileFormat;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{ListingOptions, ListingTableUrl};
use datafusion::execution::TaskContext;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::prelude::*;
use datafusion_common::instant::Instant;
use futures::TryStreamExt;
use object_store::ObjectStore;
use object_store::buffered::BufWriter;
use parquet::arrow::AsyncArrowWriter;
use rand::Rng;
use rand::distr::Alphanumeric;
use rand::prelude::*;
use tokio::runtime::Runtime;
use tokio_util::sync::CancellationToken;

#[cfg(feature = "snmalloc")]
#[global_allocator]
static ALLOC: snmalloc_rs::SnMalloc = snmalloc_rs::SnMalloc;

// The default features enable `jemalloc` and `mimalloc`, and `--all-features`
// adds `snmalloc`. Prefer `snmalloc`, then `jemalloc` on Linux, then `mimalloc`.
#[cfg(all(not(feature = "snmalloc"), feature = "jemalloc", target_os = "linux"))]
#[global_allocator]
static ALLOC: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[cfg(all(
    not(feature = "snmalloc"),
    not(all(feature = "jemalloc", target_os = "linux")),
    feature = "mimalloc"
))]
#[global_allocator]
static ALLOC: mimalloc::MiMalloc = mimalloc::MiMalloc;

const NUM_FILES: usize = 7;
const NUM_ROWS_PER_FILE: usize = 5_000_000;
/// How long the query runs before the benchmark cancels it.
const WAIT_TIME: Duration = Duration::from_millis(100);

fn cancellation(c: &mut Criterion) {
    datafusion_benchmarks::util::configure_allocator();

    let data_dir = std::env::var("DATA_DIR").unwrap_or_else(|_| "data".to_string());
    let path = Path::new(&data_dir).join("cancellation");

    // An in-memory object store makes the benchmark depend on DataFusion
    // yielding often enough, not on whether the file reads happen to yield.
    let store = Arc::new(object_store::memory::InMemory::new()) as Arc<dyn ObjectStore>;
    Runtime::new()
        .unwrap()
        .block_on(async {
            let files_on_disk =
                find_or_generate_files(&path, NUM_FILES, NUM_ROWS_PER_FILE).await?;
            println!("Loading data into in-memory object store");
            load_data(Arc::clone(&store), &files_on_disk)
                .await
                .map_err(datafusion::error::DataFusionError::External)
        })
        .unwrap();

    let mut group = c.benchmark_group("cancellation");
    group.sampling_mode(SamplingMode::Flat);
    group.bench_function("query", |b| {
        b.iter_custom(|iters| {
            (0..iters)
                .map(|_| run_test(Arc::clone(&store)).unwrap())
                .sum()
        })
    });
    group.finish();
}

/// Starts the query on a fresh runtime, cancels it after [`WAIT_TIME`] and
/// returns the time from cancellation until the runtime is dropped.
fn run_test(store: Arc<dyn ObjectStore>) -> Result<Duration> {
    std::thread::spawn(move || {
        let token = CancellationToken::new();
        let captured_token = token.clone();

        let rt = Runtime::new()?;
        rt.spawn(async move {
            loop {
                let store = Arc::clone(&store);
                tokio::select! {
                    biased;
                    _ = async move {
                        datafusion(store).await.unwrap();
                    } => {},
                    _ = captured_token.cancelled() => return,
                }
            }
        });

        std::thread::sleep(WAIT_TIME);

        let start = Instant::now();
        token.cancel();
        drop(rt);
        Ok(start.elapsed())
    })
    .join()
    .unwrap()
}

async fn datafusion(store: Arc<dyn ObjectStore>) -> Result<()> {
    let query = "SELECT distinct \"A\", \"B\", \"C\", \"D\", \"E\" FROM \"test_table\"";

    let config = SessionConfig::new()
        .with_target_partitions(4)
        .set_bool("datafusion.execution.parquet.pushdown_filters", true);
    let ctx = SessionContext::new_with_config(config);
    let object_store_url = ObjectStoreUrl::parse("test:///").unwrap();
    ctx.register_object_store(object_store_url.as_ref(), Arc::clone(&store));

    let file_format = ParquetFormat::default().with_enable_pruning(true);
    let listing_options = ListingOptions::new(Arc::new(file_format))
        .with_file_extension(ParquetFormat::default().get_ext());

    let table_path = ListingTableUrl::parse("test:///data/")?;

    ctx.register_listing_table(
        "test_table",
        &table_path,
        listing_options.clone(),
        None,
        None,
    )
    .await?;

    let logical_plan = ctx.state().create_logical_plan(query).await?;

    let physical_plan = Arc::new(CoalescePartitionsExec::new(
        ctx.state().create_physical_plan(&logical_plan).await?,
    ));

    let partition = 0;
    let task_context = Arc::new(TaskContext::from(&ctx));
    let stream = physical_plan.execute(partition, task_context).unwrap();

    let _results: Vec<_> = stream.try_collect().await?;

    Ok(())
}

async fn find_or_generate_files(
    data_dir: impl AsRef<Path>,
    num_files: usize,
    num_rows_per_file: usize,
) -> Result<Vec<PathBuf>> {
    // Ignore errors if the directory already exists
    let _ = std::fs::create_dir_all(data_dir.as_ref());
    let files_on_disk = find_files_on_disk(data_dir.as_ref())?;

    if files_on_disk.is_empty() {
        println!("No data files found, generating (this will take a bit)");
        let mut rng = StdRng::seed_from_u64(0);
        generate_data(&mut rng, data_dir.as_ref(), num_files, num_rows_per_file).await?;
        println!("Done generating files");
        let files_on_disk = find_files_on_disk(data_dir)?;

        if files_on_disk.is_empty() {
            panic!("Tried to generate data files but there are still no files on disk");
        } else {
            println!("Using {} files now on disk", files_on_disk.len());
            Ok(files_on_disk)
        }
    } else {
        println!("Using {} files found on disk", files_on_disk.len());
        Ok(files_on_disk)
    }
}

fn find_files_on_disk(data_dir: impl AsRef<Path>) -> Result<Vec<PathBuf>> {
    Ok(std::fs::read_dir(&data_dir)?
        .filter_map(|file| {
            let path = file.unwrap().path();
            if path
                .extension()
                .map(|ext| ext == "parquet")
                .unwrap_or(false)
            {
                Some(path)
            } else {
                None
            }
        })
        .collect())
}

async fn load_data(
    store: Arc<dyn ObjectStore>,
    files_on_disk: &[PathBuf],
) -> Result<(), Box<dyn std::error::Error + Send + Sync + 'static>> {
    for file in files_on_disk {
        let bytes = std::fs::read(file)?;

        let path = object_store::path::Path::from_iter([
            "data",
            file.file_name().unwrap().to_str().unwrap(),
        ]);
        let payload = object_store::PutPayload::from_bytes(bytes.into());
        store
            .put_opts(&path, payload, object_store::PutOptions::default())
            .await?;
    }

    Ok(())
}

async fn generate_data(
    rng: &mut StdRng,
    data_dir: impl AsRef<Path>,
    num_files: usize,
    num_rows_per_file: usize,
) -> Result<(), Box<dyn std::error::Error + Send + Sync + 'static>> {
    let absolute = std::env::current_dir().unwrap().join(data_dir);
    let store = Arc::new(object_store::local::LocalFileSystem::new_with_prefix(
        absolute,
    )?);

    let columns = [
        ("A", DataType::Float64),
        ("B", DataType::Float64),
        ("C", DataType::Float64),
        ("D", DataType::Boolean),
        ("E", DataType::Utf8),
        ("F", DataType::Utf8),
        ("G", DataType::Utf8),
        ("H", DataType::Utf8),
        ("I", DataType::Utf8),
        ("J", DataType::Utf8),
        ("K", DataType::Utf8),
    ];

    for file_num in 1..=num_files {
        println!("Generating file {file_num} of {num_files}");
        let data = columns.iter().map(|(column_name, column_type)| {
            let column = random_data(rng, column_type, num_rows_per_file);
            (column_name, column)
        });
        let to_write = RecordBatch::try_from_iter(data).unwrap();
        let path = object_store::path::Path::from(format!("{file_num}.parquet").as_str());
        let object_store_writer = BufWriter::new(Arc::clone(&store) as _, path);

        let mut writer =
            AsyncArrowWriter::try_new(object_store_writer, to_write.schema(), None)?;
        writer.write(&to_write).await?;
        writer.close().await?;
    }

    Ok(())
}

fn random_data(rng: &mut StdRng, column_type: &DataType, rows: usize) -> Arc<dyn Array> {
    let values = (0..rows).map(|_| random_value(rng, column_type));
    ScalarValue::iter_to_array(values).unwrap()
}

fn random_value(rng: &mut StdRng, column_type: &DataType) -> ScalarValue {
    match column_type {
        DataType::Float64 => ScalarValue::Float64(Some(rng.random())),
        DataType::Boolean => ScalarValue::Boolean(Some(rng.random())),
        DataType::Utf8 => ScalarValue::Utf8(Some(
            rng.sample_iter(&Alphanumeric)
                .take(10)
                .map(char::from)
                .collect(),
        )),
        other => unimplemented!("No random value generation implemented for {other:?}"),
    }
}

// Each iteration costs at least `WAIT_TIME` of wall time, but `iter_custom`
// reports only the much shorter cancellation latency. Criterion sizes the
// iteration count from the reported time, so flat sampling and the tiny warm-up and measurement
// times keep it at about one iteration per sample.
criterion_group! {
    name = benches;
    config = Criterion::default()
        .sample_size(10)
        .warm_up_time(Duration::from_millis(1))
        .measurement_time(Duration::from_millis(1));
    targets = cancellation
}
criterion_main!(benches);
