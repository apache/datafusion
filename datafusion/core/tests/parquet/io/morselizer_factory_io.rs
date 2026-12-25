// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Tests that a [`ParquetMorselizerFactory`] set on a [`ParquetFormat`] controls
//! what a listing table scan reads, using the file and the default reads of
//! [`bloom_filter_io`](super::bloom_filter_io).

use std::sync::{Arc, Mutex};

use datafusion::common::Result;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::ListingOptions;
use datafusion::datasource::morsel::Morselizer;
use datafusion::datasource::physical_plan::{
    FileScanConfig, FileSource, ParquetMorselizerFactory, ParquetSource,
};
use insta::assert_snapshot;
use object_store::ObjectStore;

use super::ParquetIoTest;
use super::bloom_filter_io::bloom_filter_test;

/// What a factory can see of the scan it opens
#[derive(Debug, Clone, PartialEq)]
struct Seen {
    predicate: Option<String>,
    limit: Option<usize>,
}

/// Uses DataFusion's own morselizer, with or without Bloom filters.
#[derive(Debug)]
struct TestFactory {
    bloom_filters: bool,
    seen: Mutex<Vec<Seen>>,
}

impl TestFactory {
    fn new(bloom_filters: bool) -> Arc<Self> {
        Arc::new(Self {
            bloom_filters,
            seen: Mutex::default(),
        })
    }
}

impl ParquetMorselizerFactory for TestFactory {
    fn create_morselizer(
        &self,
        source: &ParquetSource,
        object_store: Arc<dyn ObjectStore>,
        base_config: &FileScanConfig,
        partition: usize,
    ) -> Result<Box<dyn Morselizer>> {
        self.seen.lock().unwrap().push(Seen {
            predicate: source.filter().map(|p| p.to_string()),
            limit: base_config.limit,
        });
        source
            .clone()
            .with_bloom_filter_on_read(self.bloom_filters)
            .create_morselizer(object_store, base_config, partition)
    }
}

/// Registers the file of `test` as table `custom`, read through `factory`.
async fn register_custom(test: &ParquetIoTest, factory: Arc<TestFactory>) {
    let options = test.ctx.state().default_table_options().parquet;
    let format = ParquetFormat::new()
        .with_options(options)
        .with_morselizer_factory(factory);
    test.ctx
        .register_listing_table(
            "custom",
            "mem:///table.parquet",
            ListingOptions::new(Arc::new(format)),
            None,
            None,
        )
        .await
        .unwrap();
}

/// The row group has no `a = 999`. Without its Bloom filters, that is only found
/// out by reading the data.
#[tokio::test]
async fn test_morselizer_factory_skips_bloom_filters_no_match() {
    let test = bloom_filter_test().await;
    register_custom(&test, TestFactory::new(false)).await;
    assert_snapshot!(test.query("SELECT * FROM custom WHERE a = 999 AND b = 100").await, @r"
    --- Query: SELECT * FROM custom WHERE a = 999 AND b = 100 (0 rows) ---
    Request 1
        Head (object size and metadata)
    Request 2
        Read Parquet footer (offsets 213..676)
    Request 3
        Read OffsetIndex for columns 'a', 'b' (rg 0) (offsets 192..213)
    Request 4
        Read dictionary page and data page 0 for column 'a' (rg 0) (offsets 4..51)
        Read dictionary page and data page 0 for column 'b' (rg 0) (offsets 51..98)
    ");
}

/// Same rows as with Bloom filters, with two fewer requests.
#[tokio::test]
async fn test_morselizer_factory_skips_bloom_filters_match() {
    let test = bloom_filter_test().await;
    register_custom(&test, TestFactory::new(false)).await;
    assert_snapshot!(test.query("SELECT * FROM custom WHERE a = 10 AND b = 100").await, @r"
    --- Query: SELECT * FROM custom WHERE a = 10 AND b = 100 (1 rows) ---
    Request 1
        Head (object size and metadata)
    Request 2
        Read Parquet footer (offsets 213..676)
    Request 3
        Read OffsetIndex for columns 'a', 'b' (rg 0) (offsets 192..213)
    Request 4
        Read dictionary page and data page 0 for column 'a' (rg 0) (offsets 4..51)
        Read dictionary page and data page 0 for column 'b' (rg 0) (offsets 51..98)
    Produce batch (1 rows)
    ");
}

/// A factory that changes nothing gives the same rows and the same reads.
#[tokio::test]
async fn test_morselizer_factory_default_io() {
    let test = bloom_filter_test().await;
    let factory = TestFactory::new(true);
    register_custom(&test, Arc::clone(&factory)).await;
    let sqls = [
        "SELECT * FROM t",
        "SELECT b FROM t WHERE a = 10",
        "SELECT b + 1 AS c FROM t WHERE a = 999 AND b = 100",
        "SELECT a FROM t ORDER BY b DESC LIMIT 2",
        "SELECT count(*) AS n, sum(a) AS s FROM t WHERE b > 100",
    ];
    for sql in sqls {
        let custom = sql.replace("FROM t", "FROM custom");
        let (default_io, default_rows) = test.query_with_batches(sql).await;
        let (custom_io, custom_rows) = test.query_with_batches(&custom).await;
        assert_eq!(default_io, custom_io.replace("FROM custom", "FROM t"));
        assert_eq!(default_rows, custom_rows, "{sql}");
    }
    assert_eq!(factory.seen.lock().unwrap().len(), sqls.len());
}

/// The factory gets the source after pushdown.
#[tokio::test]
async fn test_morselizer_factory_sees_pushdown() {
    let test = bloom_filter_test().await;
    let factory = TestFactory::new(true);
    register_custom(&test, Arc::clone(&factory)).await;

    test.query("SELECT a FROM custom WHERE a = 10").await;
    test.query("SELECT a FROM custom LIMIT 1").await;
    let seen = factory.seen.lock().unwrap().clone();
    assert_eq!(seen[0].predicate.as_deref(), Some("a@0 = 10"));
    assert_eq!(seen[1].limit, Some(1));
}
