// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! See `main.rs` for how to run it.

use std::collections::BTreeMap;
use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch};
use datafusion::common::Result;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{ListingOptions, PartitionedFile};
use datafusion::datasource::morsel::{MorselPlanner, Morselizer};
use datafusion::datasource::physical_plan::{
    FileScanConfig, FileSource, ParquetMorselizerFactory, ParquetSource,
};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::file::properties::WriterProperties;
use datafusion::physical_plan::collect;
use datafusion::physical_plan::metrics::MetricValue;
use datafusion::prelude::{SessionConfig, SessionContext};
use object_store::ObjectStore;
use tempfile::TempDir;

/// Reads Bloom filters only from files of at least `min_file_size` bytes.
///
/// Each Bloom filter costs a request to the object store. For a small file, that
/// can take as long as reading the data. DataFusion's own setting,
/// `datafusion.execution.parquet.bloom_filter_on_read`, applies to all files.
#[derive(Debug)]
struct BloomFiltersForLargeFiles {
    min_file_size: u64,
}

impl ParquetMorselizerFactory for BloomFiltersForLargeFiles {
    fn create_morselizer(
        &self,
        source: &ParquetSource,
        object_store: Arc<dyn ObjectStore>,
        base_config: &FileScanConfig,
        partition: usize,
    ) -> Result<Box<dyn Morselizer>> {
        // Both are DataFusion's own morselizer, so they apply the projection,
        // filters, limit and order that were pushed into the scan.
        let create = |source: ParquetSource| {
            source.create_morselizer(Arc::clone(&object_store), base_config, partition)
        };
        Ok(Box::new(PerFileMorselizer {
            min_file_size: self.min_file_size,
            large: create(source.clone())?,
            small: create(source.clone().with_bloom_filter_on_read(false))?,
        }))
    }
}

#[derive(Debug)]
struct PerFileMorselizer {
    min_file_size: u64,
    large: Box<dyn Morselizer>,
    small: Box<dyn Morselizer>,
}

impl Morselizer for PerFileMorselizer {
    fn plan_file(&self, file: PartitionedFile) -> Result<Box<dyn MorselPlanner>> {
        if file.object_meta.size >= self.min_file_size {
            self.large.plan_file(file)
        } else {
            self.small.plan_file(file)
        }
    }
}

/// Customize how each Parquet file of a scan is read, without replacing
/// DataFusion's Parquet reader.
pub async fn parquet_morselizer() -> Result<()> {
    let dir = TempDir::new()?;
    write_even_numbers(&dir.path().join("large.parquet"), 100_000)?;
    write_even_numbers(&dir.path().join("small.parquet"), 100)?;

    let ctx =
        SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    let default_format = ParquetFormat::new();
    let custom_format = ParquetFormat::new().with_morselizer_factory(Arc::new(
        BloomFiltersForLargeFiles {
            min_file_size: 100 * 1024,
        },
    ));

    // Statistics cannot rule out 51, because it is between the smallest and the
    // largest value of both files. Bloom filters can, because it is odd.
    let default_pruned = pruned_by_bloom_filters(&ctx, &dir, default_format).await?;
    println!("Row groups pruned by Bloom filters, default: {default_pruned:?}");
    assert_eq!(default_pruned["large.parquet"], 1);
    assert_eq!(default_pruned["small.parquet"], 1);

    let custom_pruned = pruned_by_bloom_filters(&ctx, &dir, custom_format).await?;
    println!("Row groups pruned by Bloom filters, custom:  {custom_pruned:?}");
    assert_eq!(custom_pruned["large.parquet"], 1);
    assert_eq!(custom_pruned["small.parquet"], 0);

    Ok(())
}

/// Write `num_rows` even numbers, starting at 0, with a Bloom filter.
fn write_even_numbers(path: &Path, num_rows: i64) -> Result<()> {
    let ids: ArrayRef =
        Arc::new(Int64Array::from_iter_values((0..num_rows).map(|i| i * 2)));
    let batch = RecordBatch::try_from_iter([("id", ids)])?;
    let props = WriterProperties::builder()
        .set_bloom_filter_enabled(true)
        .build();
    let mut writer =
        ArrowWriter::try_new(File::create(path)?, batch.schema(), Some(props))?;
    writer.write(&batch)?;
    writer.close()?;
    Ok(())
}

/// Look for a missing `id` in the files of `dir`, and return how many row groups
/// the Bloom filters of each file ruled out.
async fn pruned_by_bloom_filters(
    ctx: &SessionContext,
    dir: &TempDir,
    format: ParquetFormat,
) -> Result<BTreeMap<String, usize>> {
    let path = dir.path().to_str().expect("temporary path is UTF-8");
    let options = ListingOptions::new(Arc::new(format));
    ctx.deregister_table("numbers")?;
    ctx.register_listing_table("numbers", path, options, None, None)
        .await?;

    let df = ctx.sql("SELECT * FROM numbers WHERE id = 51").await?;
    let plan = df.create_physical_plan().await?;
    let batches = collect(Arc::clone(&plan), ctx.task_ctx()).await?;
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 0);

    let mut scan = plan;
    while let Some(child) = scan.children().first().map(|c| Arc::clone(c)) {
        scan = child;
    }
    let mut pruned = BTreeMap::new();
    for metric in scan.metrics().expect("the scan has run").iter() {
        if let MetricValue::PruningMetrics {
            name,
            pruning_metrics,
        } = metric.value()
            && name == "row_groups_pruned_bloom_filter"
            && let Some(file) = metric.labels().iter().find(|l| l.name() == "filename")
        {
            let name = file.value().rsplit('/').next().unwrap_or_default();
            *pruned.entry(name.to_string()).or_default() += pruning_metrics.pruned();
        }
    }
    Ok(pruned)
}
