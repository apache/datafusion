// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::sync::Arc;

use crate::catalog::DynamicObjectStoreCatalog;
use crate::exec;
use crate::functions::{
    ListFilesCacheFunc, MetadataCacheFunc, ParquetFileMetadataFunc, ParquetMetadataFunc,
    ParquetPageIndexFunc, StatisticsCacheFunc,
};
use crate::object_storage::instrumented::InstrumentedObjectStoreRegistry;
use crate::object_storage::{is_stdin_location, stdin::StdinReservation};
use crate::print_format::PrintFormat;
use crate::print_options::{MaxRows, PrintOptions, TargetWidth};
use datafusion::error::{DataFusionError, Result};
use datafusion::prelude::SessionContext;

/// SQL input and output settings for a [`CliSession`].
#[non_exhaustive]
pub struct CliSessionOptions {
    /// SQL commands to run after the SQL files.
    pub commands: Vec<String>,
    /// SQL files to run. With no files or commands, the CLI enters the REPL.
    pub files: Vec<String>,
    /// REPL startup files. `None` uses the default startup file.
    pub rc: Option<Vec<String>>,
    /// Output settings. To enable object-store profiling, use the same
    /// instrumented registry as the session runtime.
    pub print_options: PrintOptions,
}

impl Default for CliSessionOptions {
    fn default() -> Self {
        Self {
            commands: Vec::new(),
            files: Vec::new(),
            rc: None,
            print_options: PrintOptions {
                format: PrintFormat::Automatic,
                quiet: false,
                maxrows: MaxRows::Limited(40),
                target_width: TargetWidth::Auto,
                color: false,
                instrumented_registry: Arc::new(InstrumentedObjectStoreRegistry::new()),
            },
        }
    }
}

impl CliSessionOptions {
    fn repl_mode(&self) -> bool {
        self.files.is_empty() && self.commands.is_empty()
    }

    fn reads_sql_from_stdin(&self) -> bool {
        self.repl_mode() || self.files.iter().any(|file| is_stdin_location(file))
    }
}

/// A configured DataFusion CLI session.
///
/// Register extensions on the session before calling [`Self::run`]. Setup can
/// await external resources before the CLI refreshes catalogs and runs SQL.
///
/// ```no_run
/// use clap::Parser;
/// use std::sync::Arc;
/// use datafusion::arrow::array::{ArrayRef, Int64Array};
/// use datafusion::arrow::record_batch::RecordBatch;
/// use datafusion::error::Result;
/// use datafusion::prelude::SessionContext;
/// use datafusion_cli::{CliArgs, CliSession};
///
/// fn register_tables(ctx: &mut SessionContext) -> Result<()> {
///     let ids: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
///     ctx.register_batch("my_table", RecordBatch::try_from_iter([("id", ids)])?)?;
///     Ok(())
/// }
///
/// #[tokio::main]
/// async fn main() -> Result<()> {
///     let mut cli = CliArgs::parse().into_session()?;
///     register_tables(cli.session_context_mut())?;
///     cli.run().await
/// }
/// ```
#[non_exhaustive]
pub struct CliSession {
    pub ctx: SessionContext,
    pub options: CliSessionOptions,
}

impl CliSession {
    /// Uses an existing context with programmatically supplied CLI options.
    ///
    /// Configure the context and its runtime before calling this method. To
    /// enable queries against file paths, call [`SessionContext::enable_url_table`].
    pub fn new(ctx: SessionContext, options: CliSessionOptions) -> Self {
        Self { ctx, options }
    }

    /// Borrows the context for extension registration before [`Self::run`].
    ///
    /// Register extensions in place to retain the CLI runtime and URL-table support.
    pub fn session_context_mut(&mut self) -> &mut SessionContext {
        &mut self.ctx
    }

    /// Refreshes catalogs and dispatches SQL from files, commands, or the terminal.
    pub async fn run(self) -> Result<()> {
        let _reservation = self
            .options
            .reads_sql_from_stdin()
            .then(StdinReservation::try_acquire)
            .transpose()?;
        let Self { ctx, options } = self;
        let mut state = ctx.state();
        if let Some(catalog) = state
            .catalog_list()
            .downcast_ref::<DynamicObjectStoreCatalog>()
        {
            // Refresh the underlying catalog without changing the shared context.
            state.register_catalog_list(Arc::clone(catalog.inner()));
        }
        SessionContext::new_with_state(state)
            .refresh_catalogs()
            .await?;
        {
            let state_ref = ctx.state_ref();
            let mut state = state_ref.write();
            if !state.catalog_list().is::<DynamicObjectStoreCatalog>() {
                let catalog = DynamicObjectStoreCatalog::new(
                    Arc::clone(state.catalog_list()),
                    ctx.state_weak_ref(),
                );
                state.register_catalog_list(Arc::new(catalog));
            }
        }
        // register `parquet_metadata` table function to get metadata from parquet files
        ctx.register_udtf("parquet_metadata", Arc::new(ParquetMetadataFunc {}));

        // register `parquet_file_metadata` table function to get file level metadata from parquet files
        ctx.register_udtf(
            "parquet_file_metadata",
            Arc::new(ParquetFileMetadataFunc {}),
        );

        // register `parquet_page_index` table function to get the page index of parquet files
        ctx.register_udtf("parquet_page_index", Arc::new(ParquetPageIndexFunc {}));

        // register `metadata_cache` table function to get the contents of the file metadata cache
        ctx.register_udtf(
            "metadata_cache",
            Arc::new(MetadataCacheFunc::new(
                ctx.task_ctx().runtime_env().cache_manager.clone(),
            )),
        );

        // register `statistics_cache` table function to get the contents of the file statistics cache
        ctx.register_udtf(
            "statistics_cache",
            Arc::new(StatisticsCacheFunc::new(
                ctx.task_ctx().runtime_env().cache_manager.clone(),
            )),
        );

        ctx.register_udtf(
            "list_files_cache",
            Arc::new(ListFilesCacheFunc::new(
                ctx.task_ctx().runtime_env().cache_manager.clone(),
            )),
        );

        let repl_mode = options.repl_mode();
        let CliSessionOptions {
            commands,
            files,
            rc,
            mut print_options,
        } = options;
        let rc = match rc {
            Some(file) => file,
            None => {
                let mut files = Vec::new();
                let home = dirs::home_dir();
                if let Some(p) = home {
                    let home_rc = p.join(".datafusionrc");
                    if home_rc.exists() {
                        files.push(home_rc.into_os_string().into_string().unwrap());
                    }
                }
                files
            }
        };

        if repl_mode {
            if !rc.is_empty() {
                exec::exec_from_files(&ctx, rc, &print_options).await?;
            }
            // TODO maybe we can have thiserror for cli but for now let's keep it simple
            return exec::exec_from_repl(&ctx, &mut print_options)
                .await
                .map_err(|e| DataFusionError::External(Box::new(e)));
        }

        if !files.is_empty() {
            exec::exec_from_files(&ctx, files, &print_options).await?;
        }

        if !commands.is_empty() {
            exec::exec_from_commands(&ctx, commands, &print_options).await?;
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::CliArgs;
    use clap::Parser;
    use datafusion::catalog::Session;
    use datafusion::common::GetExt;
    use datafusion::config::CsvOptions;
    use datafusion::datasource::file_format::csv::CsvFormatFactory;
    use datafusion::datasource::file_format::{FileFormat, FileFormatFactory};
    use datafusion::datasource::provider::DefaultTableFactory;
    use datafusion::execution::cache::default_cache::DefaultCache;
    use datafusion::execution::context::SessionConfig;
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::{
        common::test_util::batches_to_string,
        execution::cache::cache_manager::CacheManagerConfig,
        prelude::{ParquetReadOptions, col, lit, split_part},
    };
    use insta::assert_snapshot;
    use object_store::memory::InMemory;
    use std::collections::HashMap;
    use url::Url;

    #[derive(Debug)]
    struct TestCsvFactory(CsvFormatFactory);

    impl GetExt for TestCsvFactory {
        fn get_ext(&self) -> String {
            "testcsv".to_string()
        }
    }

    impl FileFormatFactory for TestCsvFactory {
        fn create(
            &self,
            state: &dyn Session,
            options: &HashMap<String, String>,
        ) -> Result<Arc<dyn FileFormat>> {
            self.0.create(state, options)
        }

        fn default(&self) -> Arc<dyn FileFormat> {
            self.0.default()
        }
    }

    #[tokio::test]
    async fn cli_session_setup_registers_custom_format() -> Result<()> {
        #[derive(Parser)]
        struct CustomArgs {
            #[command(flatten)]
            cli: CliArgs,
            #[arg(long)]
            test_csv: bool,
        }

        let args = CustomArgs::parse_from([
            "custom-cli",
            "--test-csv",
            "--quiet",
            "--batch-size",
            "2",
            "-c",
            "COPY (SELECT 42 AS n) TO 'mem://cli-test/output.testcsv' STORED AS TESTCSV;",
            "CREATE EXTERNAL TABLE imported STORED AS TESTCSV LOCATION 'mem://cli-test/output.testcsv';",
            "CREATE TABLE checked AS SELECT n FROM imported;",
        ]);

        let mut cli = args.cli.into_session()?;
        let session = cli.session_context_mut().clone();
        if args.test_csv {
            let ctx = cli.session_context_mut();
            assert_eq!(ctx.state().config().batch_size(), 2);
            ctx.register_object_store(
                &Url::parse("mem://cli-test").unwrap(),
                Arc::new(InMemory::new()),
            );

            let state = ctx.state_ref();
            let mut state = state.write();
            state.register_file_format(
                Arc::new(TestCsvFactory(CsvFormatFactory::new_with_options(
                    CsvOptions::default().with_has_header(true),
                ))),
                false,
            )?;
            state
                .table_factories_mut()
                .insert("TESTCSV".to_string(), Arc::new(DefaultTableFactory::new()));
        }
        assert!(!session.table_exist("checked")?);
        cli.run().await?;

        let batches = session.table("checked").await?.collect().await?;
        datafusion::assert_batches_eq!(
            ["+----+", "| n  |", "+----+", "| 42 |", "+----+"],
            &batches
        );
        Ok(())
    }

    #[tokio::test]
    async fn cli_session_setup_refreshes_listing_schema() -> Result<()> {
        use datafusion::catalog::listing_schema::ListingSchemaProvider;
        use object_store::ObjectStoreExt;
        use object_store::path::Path;

        let store = Arc::new(InMemory::new());

        let args = CliArgs::parse_from([
            "datafusion-cli",
            "--quiet",
            "-c",
            "CREATE TABLE checked AS SELECT n FROM discovery.inventory;",
        ]);
        let mut cli = args.into_session()?;
        let ctx = cli.session_context_mut();
        store
            .put(&Path::from("tables/inventory.csv"), "n\n42\n".into())
            .await?;

        let session = ctx.clone();
        ctx.register_object_store(&Url::parse("mem://cli-test").unwrap(), store.clone());
        ctx.catalog("datafusion").unwrap().register_schema(
            "discovery",
            Arc::new(ListingSchemaProvider::new(
                "mem://cli-test".to_string(),
                Path::from("tables"),
                Arc::new(DefaultTableFactory::new()),
                store.clone(),
                "CSV".to_string(),
            )),
        )?;
        cli.run().await?;

        let batches = session.table("checked").await?.collect().await?;
        datafusion::assert_batches_eq!(
            ["+----+", "| n  |", "+----+", "| 42 |", "+----+"],
            &batches
        );
        let first_catalog = Arc::clone(session.state().catalog_list());
        store
            .put(&Path::from("tables/second.csv"), "n\n43\n".into())
            .await?;
        let mut options = CliSessionOptions {
            commands: vec![
                "CREATE TABLE checked_second AS SELECT n FROM discovery.second".into(),
            ],
            ..Default::default()
        };
        options.print_options.quiet = true;
        CliSession::new(session.clone(), options).run().await?;
        let batches = session.table("checked_second").await?.collect().await?;
        datafusion::assert_batches_eq!(
            ["+----+", "| n  |", "+----+", "| 43 |", "+----+"],
            &batches
        );
        assert!(Arc::ptr_eq(&first_catalog, session.state().catalog_list()));
        Ok(())
    }

    #[test]
    fn cli_session_construction_preserves_stdin_reservation() {
        use crate::object_storage::StdinCarriesCommands;
        let ctx = SessionContext::new();
        drop(CliSession::new(ctx.clone(), CliSessionOptions::default()));
        assert!(
            ctx.state()
                .config()
                .get_extension::<StdinCarriesCommands>()
                .is_none()
        );

        let marker = Arc::new(StdinCarriesCommands);
        ctx.state_ref()
            .write()
            .config_mut()
            .set_extension(Arc::clone(&marker));
        drop(CliSession::new(ctx.clone(), CliSessionOptions::default()));
        assert!(Arc::ptr_eq(
            &marker,
            &ctx.state()
                .config()
                .get_extension::<StdinCarriesCommands>()
                .unwrap(),
        ));
    }

    #[tokio::test]
    async fn cli_session_accepts_a_caller_context() -> Result<()> {
        let ctx = SessionContext::new();
        ctx.sql("CREATE TABLE input AS SELECT 42 AS value").await?;
        let mut options = CliSessionOptions {
            commands: vec!["CREATE TABLE checked AS SELECT value FROM input".into()],
            ..Default::default()
        };
        options.print_options.quiet = true;

        CliSession::new(ctx.clone(), options).run().await?;

        let batches = ctx.table("checked").await?.collect().await?;
        datafusion::assert_batches_eq!(
            [
                "+-------+",
                "| value |",
                "+-------+",
                "| 42    |",
                "+-------+"
            ],
            &batches
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_parquet_metadata_works() -> Result<(), DataFusionError> {
        let ctx = SessionContext::new();
        ctx.register_udtf("parquet_metadata", Arc::new(ParquetMetadataFunc {}));

        // input with single quote
        let sql = "SELECT * FROM parquet_metadata('../datafusion/core/tests/data/fixed_size_list_array.parquet')";
        let df = ctx.sql(sql).await?;
        let rbs = df.collect().await?;

        assert_snapshot!(batches_to_string(&rbs), @r#"
        +-------------------------------------------------------------+--------------+--------------------+-----------------------+-----------------+-----------+-------------+------------+----------------+-------+-----------+-----------+------------------+----------------------+-----------------+-----------------+-------------+------------------------------+-------------------+------------------------+------------------+-----------------------+-------------------------+
        | filename                                                    | row_group_id | row_group_num_rows | row_group_num_columns | row_group_bytes | column_id | file_offset | num_values | path_in_schema | type  | stats_min | stats_max | stats_null_count | stats_distinct_count | stats_min_value | stats_max_value | compression | encodings                    | index_page_offset | dictionary_page_offset | data_page_offset | total_compressed_size | total_uncompressed_size |
        +-------------------------------------------------------------+--------------+--------------------+-----------------------+-----------------+-----------+-------------+------------+----------------+-------+-----------+-----------+------------------+----------------------+-----------------+-----------------+-------------+------------------------------+-------------------+------------------------+------------------+-----------------------+-------------------------+
        | ../datafusion/core/tests/data/fixed_size_list_array.parquet | 0            | 2                  | 1                     | 123             | 0         | 125         | 4          | "f0.list.item" | INT64 | 1         | 4         | 0                |                      | 1               | 4               | SNAPPY      | [PLAIN, RLE, RLE_DICTIONARY] |                   | 4                      | 46               | 121                   | 123                     |
        +-------------------------------------------------------------+--------------+--------------------+-----------------------+-----------------+-----------+-------------+------------+----------------+-------+-----------+-----------+------------------+----------------------+-----------------+-----------------+-------------+------------------------------+-------------------+------------------------+------------------+-----------------------+-------------------------+
        "#);

        // input with double quote
        let sql = "SELECT * FROM parquet_metadata(\"../datafusion/core/tests/data/fixed_size_list_array.parquet\")";
        let df = ctx.sql(sql).await?;
        let rbs = df.collect().await?;
        assert_snapshot!(batches_to_string(&rbs), @r#"
        +-------------------------------------------------------------+--------------+--------------------+-----------------------+-----------------+-----------+-------------+------------+----------------+-------+-----------+-----------+------------------+----------------------+-----------------+-----------------+-------------+------------------------------+-------------------+------------------------+------------------+-----------------------+-------------------------+
        | filename                                                    | row_group_id | row_group_num_rows | row_group_num_columns | row_group_bytes | column_id | file_offset | num_values | path_in_schema | type  | stats_min | stats_max | stats_null_count | stats_distinct_count | stats_min_value | stats_max_value | compression | encodings                    | index_page_offset | dictionary_page_offset | data_page_offset | total_compressed_size | total_uncompressed_size |
        +-------------------------------------------------------------+--------------+--------------------+-----------------------+-----------------+-----------+-------------+------------+----------------+-------+-----------+-----------+------------------+----------------------+-----------------+-----------------+-------------+------------------------------+-------------------+------------------------+------------------+-----------------------+-------------------------+
        | ../datafusion/core/tests/data/fixed_size_list_array.parquet | 0            | 2                  | 1                     | 123             | 0         | 125         | 4          | "f0.list.item" | INT64 | 1         | 4         | 0                |                      | 1               | 4               | SNAPPY      | [PLAIN, RLE, RLE_DICTIONARY] |                   | 4                      | 46               | 121                   | 123                     |
        +-------------------------------------------------------------+--------------+--------------------+-----------------------+-----------------+-----------+-------------+------------+----------------+-------+-----------+-----------+------------------+----------------------+-----------------+-----------------+-------------+------------------------------+-------------------+------------------------+------------------+-----------------------+-------------------------+
        "#);

        Ok(())
    }

    #[tokio::test]
    async fn test_parquet_metadata_works_with_strings() -> Result<(), DataFusionError> {
        let ctx = SessionContext::new();
        ctx.register_udtf("parquet_metadata", Arc::new(ParquetMetadataFunc {}));

        // input with string columns
        let sql = "SELECT * FROM parquet_metadata('../parquet-testing/data/data_index_bloom_encoding_stats.parquet')";
        let df = ctx.sql(sql).await?;
        let rbs = df.collect().await?;

        assert_snapshot!(batches_to_string(&rbs),@r#"
        +-----------------------------------------------------------------+--------------+--------------------+-----------------------+-----------------+-----------+-------------+------------+----------------+------------+-----------+-----------+------------------+----------------------+-----------------+-----------------+--------------------+--------------------------+-------------------+------------------------+------------------+-----------------------+-------------------------+
        | filename                                                        | row_group_id | row_group_num_rows | row_group_num_columns | row_group_bytes | column_id | file_offset | num_values | path_in_schema | type       | stats_min | stats_max | stats_null_count | stats_distinct_count | stats_min_value | stats_max_value | compression        | encodings                | index_page_offset | dictionary_page_offset | data_page_offset | total_compressed_size | total_uncompressed_size |
        +-----------------------------------------------------------------+--------------+--------------------+-----------------------+-----------------+-----------+-------------+------------+----------------+------------+-----------+-----------+------------------+----------------------+-----------------+-----------------+--------------------+--------------------------+-------------------+------------------------+------------------+-----------------------+-------------------------+
        | ../parquet-testing/data/data_index_bloom_encoding_stats.parquet | 0            | 14                 | 1                     | 163             | 0         | 4           | 14         | "String"       | BYTE_ARRAY | Hello     | today     | 0                |                      | Hello           | today           | GZIP(GzipLevel(6)) | [PLAIN, RLE, BIT_PACKED] |                   |                        | 4                | 152                   | 163                     |
        +-----------------------------------------------------------------+--------------+--------------------+-----------------------+-----------------+-----------+-------------+------------+----------------+------------+-----------+-----------+------------------+----------------------+-----------------+-----------------+--------------------+--------------------------+-------------------+------------------------+------------------+-----------------------+-------------------------+
        "#);

        Ok(())
    }

    #[tokio::test]
    async fn test_parquet_file_metadata_works() -> Result<(), DataFusionError> {
        let ctx = SessionContext::new();
        ctx.register_udtf(
            "parquet_file_metadata",
            Arc::new(ParquetFileMetadataFunc {}),
        );

        let sql = "SELECT * FROM parquet_file_metadata('../parquet-testing/data/int32_with_null_pages.parquet')";
        let df = ctx.sql(sql).await?;
        let rbs = df.collect().await?;

        assert_snapshot!(batches_to_string(&rbs), @r"
        +-------------------------------------------------------+-------------------------------------------------------------------------------------+---------+----------+----------------+------------------------------+---------------+
        | filename                                              | created_by                                                                          | version | num_rows | num_row_groups | key_value_metadata           | footer_length |
        +-------------------------------------------------------+-------------------------------------------------------------------------------------+---------+----------+----------------+------------------------------+---------------+
        | ../parquet-testing/data/int32_with_null_pages.parquet | parquet-mr version 1.13.0-SNAPSHOT (build 433de8df33fcf31927f7b51456be9f53e64d48b9) | 1       | 1000     | 1              | {writer.model.name: example} | 273           |
        +-------------------------------------------------------+-------------------------------------------------------------------------------------+---------+----------+----------------+------------------------------+---------------+
        ");

        Ok(())
    }

    #[tokio::test]
    async fn test_parquet_page_index_works() -> Result<(), DataFusionError> {
        let ctx = SessionContext::new();
        ctx.register_udtf("parquet_page_index", Arc::new(ParquetPageIndexFunc {}));

        // page 2 only holds nulls, so it has no min or max
        let sql = "SELECT * FROM parquet_page_index('../parquet-testing/data/int32_with_null_pages.parquet')";
        let df = ctx.sql(sql).await?;
        let rbs = df.collect().await?;

        assert_snapshot!(batches_to_string(&rbs), @r"
        +-------------------------------------------------------+--------------+-----------+--------------+-----------------+--------+----------------------+-------------+------------+------------+
        | filename                                              | row_group_id | column_id | page_ordinal | first_row_index | offset | compressed_page_size | min_value   | max_value  | null_count |
        +-------------------------------------------------------+--------------+-----------+--------------+-----------------+--------+----------------------+-------------+------------+------------+
        | ../parquet-testing/data/int32_with_null_pages.parquet | 0            | 0         | 0            | 0               | 4      | 415                  | -2135807632 | 2144701119 | 8          |
        | ../parquet-testing/data/int32_with_null_pages.parquet | 0            | 0         | 1            | 100             | 419    | 220                  | -2104090659 | 1745329571 | 55         |
        | ../parquet-testing/data/int32_with_null_pages.parquet | 0            | 0         | 2            | 200             | 639    | 31                   |             |            | 100        |
        | ../parquet-testing/data/int32_with_null_pages.parquet | 0            | 0         | 3            | 300             | 670    | 228                  | -2116849709 | 2077105757 | 52         |
        | ../parquet-testing/data/int32_with_null_pages.parquet | 0            | 0         | 4            | 400             | 898    | 382                  | -2048691758 | 2143189382 | 16         |
        | ../parquet-testing/data/int32_with_null_pages.parquet | 0            | 0         | 5            | 500             | 1280   | 402                  | -2017923401 | 2087827129 | 12         |
        | ../parquet-testing/data/int32_with_null_pages.parquet | 0            | 0         | 6            | 600             | 1682   | 422                  | -2136906554 | 2125689411 | 5          |
        | ../parquet-testing/data/int32_with_null_pages.parquet | 0            | 0         | 7            | 700             | 2104   | 411                  | -2113313110 | 2145722375 | 7          |
        | ../parquet-testing/data/int32_with_null_pages.parquet | 0            | 0         | 8            | 800             | 2515   | 417                  | -2046900272 | 2087168549 | 8          |
        | ../parquet-testing/data/int32_with_null_pages.parquet | 0            | 0         | 9            | 900             | 2932   | 400                  | -1941944785 | 2078586537 | 12         |
        +-------------------------------------------------------+--------------+-----------+--------------+-----------------+--------+----------------------+-------------+------------+------------+
        ");

        // min and max of UTF8 columns are shown as strings
        let sql = "SELECT * FROM parquet_page_index('../parquet-testing/data/data_index_bloom_encoding_stats.parquet')";
        let df = ctx.sql(sql).await?;
        let rbs = df.collect().await?;

        assert_snapshot!(batches_to_string(&rbs), @r"
        +-----------------------------------------------------------------+--------------+-----------+--------------+-----------------+--------+----------------------+-----------+-----------+------------+
        | filename                                                        | row_group_id | column_id | page_ordinal | first_row_index | offset | compressed_page_size | min_value | max_value | null_count |
        +-----------------------------------------------------------------+--------------+-----------+--------------+-----------------+--------+----------------------+-----------+-----------+------------+
        | ../parquet-testing/data/data_index_bloom_encoding_stats.parquet | 0            | 0         | 0            | 0               | 4      | 152                  | Hello     | today     | 0          |
        +-----------------------------------------------------------------+--------------+-----------+--------------+-----------------+--------+----------------------+-----------+-----------+------------+
        ");

        Ok(())
    }

    #[tokio::test]
    async fn test_metadata_cache() -> Result<(), DataFusionError> {
        let ctx = SessionContext::new();
        ctx.register_udtf(
            "metadata_cache",
            Arc::new(MetadataCacheFunc::new(
                ctx.task_ctx().runtime_env().cache_manager.clone(),
            )),
        );

        ctx.register_parquet(
            "alltypes_plain",
            "../parquet-testing/data/alltypes_plain.parquet",
            ParquetReadOptions::new(),
        )
        .await?;

        ctx.register_parquet(
            "alltypes_tiny_pages",
            "../parquet-testing/data/alltypes_tiny_pages.parquet",
            ParquetReadOptions::new(),
        )
        .await?;

        ctx.register_parquet(
            "lz4_raw_compressed_larger",
            "../parquet-testing/data/lz4_raw_compressed_larger.parquet",
            ParquetReadOptions::new(),
        )
        .await?;

        ctx.sql("select * from alltypes_plain")
            .await?
            .collect()
            .await?;
        ctx.sql("select * from alltypes_tiny_pages")
            .await?
            .collect()
            .await?;
        ctx.sql("select * from lz4_raw_compressed_larger")
            .await?
            .collect()
            .await?;

        // initial state
        let sql = "SELECT split_part(path, '/', -1) as filename, file_size_bytes, metadata_size_bytes, hits, extra from metadata_cache() order by filename";
        let df = ctx.sql(sql).await?;
        let rbs = df.collect().await?;

        assert_snapshot!(batches_to_string(&rbs),@r"
        +-----------------------------------+-----------------+---------------------+------+------------------+
        | filename                          | file_size_bytes | metadata_size_bytes | hits | extra            |
        +-----------------------------------+-----------------+---------------------+------+------------------+
        | alltypes_plain.parquet            | 1851            | 8970                | 1    | page_index=false |
        | alltypes_tiny_pages.parquet       | 454233          | 268794              | 2    | page_index=true  |
        | lz4_raw_compressed_larger.parquet | 380836          | 1347                | 1    | page_index=false |
        +-----------------------------------+-----------------+---------------------+------+------------------+
        ");

        let sql = "select distinct object_store_url from metadata_cache()";
        let df = ctx.sql(sql).await?;
        let rbs = df.collect().await?;

        assert_snapshot!(batches_to_string(&rbs),@r"
        +------------------+
        | object_store_url |
        +------------------+
        | file:///         |
        +------------------+
        ");

        // increase the number of hits
        ctx.sql("select * from alltypes_plain")
            .await?
            .collect()
            .await?;
        ctx.sql("select * from alltypes_plain")
            .await?
            .collect()
            .await?;
        ctx.sql("select * from alltypes_plain")
            .await?
            .collect()
            .await?;
        ctx.sql("select * from lz4_raw_compressed_larger")
            .await?
            .collect()
            .await?;
        let sql = "select split_part(path, '/', -1) as filename, file_size_bytes, metadata_size_bytes, hits, extra from metadata_cache() order by filename";
        let df = ctx.sql(sql).await?;
        let rbs = df.collect().await?;

        assert_snapshot!(batches_to_string(&rbs),@r"
        +-----------------------------------+-----------------+---------------------+------+------------------+
        | filename                          | file_size_bytes | metadata_size_bytes | hits | extra            |
        +-----------------------------------+-----------------+---------------------+------+------------------+
        | alltypes_plain.parquet            | 1851            | 8970                | 4    | page_index=false |
        | alltypes_tiny_pages.parquet       | 454233          | 268794              | 2    | page_index=true  |
        | lz4_raw_compressed_larger.parquet | 380836          | 1347                | 2    | page_index=false |
        +-----------------------------------+-----------------+---------------------+------+------------------+
        ");

        Ok(())
    }

    #[tokio::test]
    async fn test_statistics_cache_default() -> Result<(), DataFusionError> {
        let ctx = SessionContext::new();

        ctx.register_udtf(
            "statistics_cache",
            Arc::new(StatisticsCacheFunc::new(
                ctx.task_ctx().runtime_env().cache_manager.clone(),
            )),
        );

        for filename in [
            "alltypes_plain",
            "alltypes_tiny_pages",
            "lz4_raw_compressed_larger",
        ] {
            ctx.sql(
                format!(
                    "create external table {filename}
                    stored as parquet
                    location '../parquet-testing/data/{filename}.parquet'",
                )
                .as_str(),
            )
            .await?
            .collect()
            .await?;
        }

        let sql = "SELECT split_part(path, '/', -1) as filename, table, file_size_bytes, num_rows, num_columns, hits, table_size_bytes from statistics_cache() order by filename";
        let df = ctx.sql(sql).await?;
        let rbs = df.collect().await?;
        assert_snapshot!(batches_to_string(&rbs),@"
        +-----------------------------------+---------------------------+-----------------+--------------+-------------+------+------------------+
        | filename                          | table                     | file_size_bytes | num_rows     | num_columns | hits | table_size_bytes |
        +-----------------------------------+---------------------------+-----------------+--------------+-------------+------+------------------+
        | alltypes_plain.parquet            | alltypes_plain            | 1851            | Exact(8)     | 11          | 0    | Absent           |
        | alltypes_tiny_pages.parquet       | alltypes_tiny_pages       | 454233          | Exact(7300)  | 13          | 0    | Absent           |
        | lz4_raw_compressed_larger.parquet | lz4_raw_compressed_larger | 380836          | Exact(10000) | 1           | 0    | Absent           |
        +-----------------------------------+---------------------------+-----------------+--------------+-------------+------+------------------+
        ");

        // increase the number of hits
        ctx.sql("select * from alltypes_plain")
            .await?
            .collect()
            .await?;
        ctx.sql("select * from alltypes_plain")
            .await?
            .collect()
            .await?;
        ctx.sql("select * from alltypes_plain")
            .await?
            .collect()
            .await?;
        ctx.sql("select * from lz4_raw_compressed_larger")
            .await?
            .collect()
            .await?;

        let sql = "SELECT split_part(path, '/', -1) as filename, table, file_size_bytes, num_rows, num_columns, hits, table_size_bytes from statistics_cache() order by filename";
        let df = ctx.sql(sql).await?;
        let rbs = df.collect().await?;
        assert_snapshot!(batches_to_string(&rbs),@"
        +-----------------------------------+---------------------------+-----------------+--------------+-------------+------+------------------+
        | filename                          | table                     | file_size_bytes | num_rows     | num_columns | hits | table_size_bytes |
        +-----------------------------------+---------------------------+-----------------+--------------+-------------+------+------------------+
        | alltypes_plain.parquet            | alltypes_plain            | 1851            | Exact(8)     | 11          | 3    | Absent           |
        | alltypes_tiny_pages.parquet       | alltypes_tiny_pages       | 454233          | Exact(7300)  | 13          | 0    | Absent           |
        | lz4_raw_compressed_larger.parquet | lz4_raw_compressed_larger | 380836          | Exact(10000) | 1           | 1    | Absent           |
        +-----------------------------------+---------------------------+-----------------+--------------+-------------+------+------------------+
        ");

        Ok(())
    }

    #[tokio::test]
    async fn test_list_files_cache() -> Result<(), DataFusionError> {
        let list_files_cache = Arc::new(DefaultCache::new_with_ttl(
            1024,
            Some(Duration::from_secs(1)),
        ));

        let rt = RuntimeEnvBuilder::new()
            .with_cache_manager(
                CacheManagerConfig::default()
                    .with_list_files_cache(Some(list_files_cache)),
            )
            .build_arc()
            .unwrap();

        // Pin `created_by` so the size of the written parquet files (checked
        // below) does not depend on the DataFusion version string
        let config = SessionConfig::default()
            .set_str("datafusion.execution.parquet.created_by", "datafusion");
        let ctx = SessionContext::new_with_config_rt(config, rt);

        ctx.register_object_store(
            &Url::parse("mem://test_table").unwrap(),
            Arc::new(InMemory::new()),
        );

        ctx.register_udtf(
            "list_files_cache",
            Arc::new(ListFilesCacheFunc::new(
                ctx.task_ctx().runtime_env().cache_manager.clone(),
            )),
        );

        ctx.sql(
            "CREATE EXTERNAL TABLE src_table
            STORED AS PARQUET
            LOCATION '../parquet-testing/data/alltypes_plain.parquet'",
        )
        .await?
        .collect()
        .await?;

        ctx.sql("COPY (SELECT * FROM src_table) TO 'mem://test_table/0.parquet' STORED AS PARQUET").await?.collect().await?;

        ctx.sql("COPY (SELECT * FROM src_table) TO 'mem://test_table/1.parquet' STORED AS PARQUET").await?.collect().await?;

        ctx.sql(
            "CREATE EXTERNAL TABLE test_table
            STORED AS PARQUET
            LOCATION 'mem://test_table/'
        ",
        )
        .await?
        .collect()
        .await?;

        let sql = "SELECT metadata_size_bytes, expires_in, metadata_list, hits FROM list_files_cache()";
        let df = ctx
            .sql(sql)
            .await?
            .unnest_columns(&["metadata_list"])?
            .with_column_renamed("metadata_list", "metadata")?
            .unnest_columns(&["metadata"])?;

        assert_eq!(
            2,
            df.clone()
                .filter(col("expires_in").is_not_null())?
                .count()
                .await?
        );

        let df = df
            .with_column_renamed(r#""metadata.file_size_bytes""#, "file_size_bytes")?
            .with_column_renamed(r#""metadata.e_tag""#, "etag")?
            .with_column(
                "filename",
                split_part(col(r#""metadata.file_path""#), lit("/"), lit(-1)),
            )?
            .select_columns(&[
                "metadata_size_bytes",
                "filename",
                "file_size_bytes",
                "etag",
                "hits",
            ])?
            .sort(vec![col("filename").sort(true, false)])?;
        let rbs = df.collect().await?;
        assert_snapshot!(batches_to_string(&rbs),@r#"
        +---------------------+-----------+-----------------+------+------+
        | metadata_size_bytes | filename  | file_size_bytes | etag | hits |
        +---------------------+-----------+-----------------+------+------+
        | 216                 | 0.parquet | 3605            | "0"  | 2    |
        | 216                 | 1.parquet | 3605            | "1"  | 2    |
        +---------------------+-----------+-----------------+------+------+
        "#);

        Ok(())
    }
}
