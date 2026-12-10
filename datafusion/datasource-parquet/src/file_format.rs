// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! [`ParquetFormat`]: Parquet [`FileFormat`] abstractions

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::fmt::Debug;
use std::ops::Range;
use std::sync::Arc;

// Re-export so the historical `file_format::*` paths still resolve.
#[expect(deprecated)]
pub use crate::schema_coercion::coerce_int96_to_resolution;
pub use crate::schema_coercion::{
    Int96Coercer, apply_file_schema_type_coercions, transform_binary_to_string,
    transform_schema_to_view,
};

pub use crate::sink::ParquetSink;

use arrow::datatypes::{DataType, FieldRef, Fields, Metadata, Schema, SchemaRef};
use arrow_schema::extension::{EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY};
use datafusion_datasource::file_compression_type::FileCompressionType;
use datafusion_datasource::file_sink_config::FileSinkConfig;
use datafusion_datasource::{FileRange, TableSchema};

use datafusion_datasource::file_format::{
    FileFormat, FileFormatFactory, ensure_unique_field_names,
};

use datafusion_common::config::{ConfigField, ConfigFileType, TableParquetOptions};
use datafusion_common::encryption::FileDecryptionProperties;
use datafusion_common::parquet_config::DFTimeUnit;
use datafusion_common::parsers::CompressionTypeVariant;
use datafusion_common::stats::MIN_DICTIONARY_VALUE_BYTES_PER_ENCODED_BYTE;
use datafusion_common::{
    DEFAULT_PARQUET_EXTENSION, DataFusionError, GetExt, Result, TableReference,
    internal_datafusion_err, internal_err, not_impl_err,
};
use datafusion_common::{
    DictionaryDistinctCountSource, PhysicalFileStatistics, Statistics,
};
use datafusion_common_runtime::SpawnedTask;
use datafusion_datasource::file::FileSource;
use datafusion_datasource::file_scan_config::{FileScanConfig, FileScanConfigBuilder};
use datafusion_datasource::sink::DataSinkExec;
use datafusion_datasource::write::get_writer_schema;
use datafusion_execution::cache::cache_manager::{
    FileMetadataCache, FileStatisticsCacheRef, SchemaFingerprint, TableScopedPath,
    put_file_statistics_cache_entry,
};
use datafusion_expr::dml::InsertOp;
use datafusion_expr::statistics::StatisticsRequest;
use datafusion_physical_expr_common::sort_expr::{LexOrdering, LexRequirement};
use datafusion_physical_plan::ExecutionPlan;
use datafusion_session::Session;

use crate::metadata::{
    DFParquetMetadata, DictionaryPageHeaderBudget, DictionaryPageNdvCandidate,
    MAX_DICTIONARY_PAGE_HEADER_REQUESTS_PER_SCAN, lex_ordering_to_sorting_columns,
};
use crate::reader::CachedParquetFileReaderFactory;
use crate::schema_coercion::{demote_dictionary_columns, dictionary_reads_enabled};
use crate::source::ParquetSource;
use async_trait::async_trait;
use bytes::Bytes;
use datafusion_datasource::source::DataSourceExec;
use futures::future::BoxFuture;
use futures::{FutureExt, StreamExt, TryStreamExt};
use log::debug;
use object_store::path::Path;
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt};
use parquet::arrow::async_reader::MetadataFetch;
use parquet::errors::ParquetError;

#[derive(Default)]
/// Factory struct used to create [ParquetFormat]
pub struct ParquetFormatFactory {
    /// inner options for parquet
    pub options: Option<TableParquetOptions>,
}

impl ParquetFormatFactory {
    /// Creates an instance of [ParquetFormatFactory]
    pub fn new() -> Self {
        Self { options: None }
    }

    /// Creates an instance of [ParquetFormatFactory] with customized default options
    pub fn new_with_options(options: TableParquetOptions) -> Self {
        Self {
            options: Some(options),
        }
    }
}

impl FileFormatFactory for ParquetFormatFactory {
    fn create(
        &self,
        state: &dyn Session,
        format_options: &HashMap<String, String>,
    ) -> Result<Arc<dyn FileFormat>> {
        let parquet_options = match &self.options {
            None => {
                let mut table_options = state.default_table_options();
                table_options.set_config_format(ConfigFileType::PARQUET);
                table_options.alter_with_string_hash_map(format_options)?;
                table_options.parquet
            }
            Some(parquet_options) => {
                let mut parquet_options = parquet_options.clone();
                for (k, v) in format_options {
                    parquet_options.set(k, v)?;
                }
                parquet_options
            }
        };

        Ok(Arc::new(
            ParquetFormat::default().with_options(parquet_options),
        ))
    }

    fn default(&self) -> Arc<dyn FileFormat> {
        Arc::new(ParquetFormat::default())
    }
}

impl GetExt for ParquetFormatFactory {
    fn get_ext(&self) -> String {
        // Removes the dot, i.e. ".parquet" -> "parquet"
        DEFAULT_PARQUET_EXTENSION[1..].to_string()
    }
}

impl Debug for ParquetFormatFactory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ParquetFormatFactory")
            .field("ParquetFormatFactory", &self.options)
            .finish()
    }
}
/// The Apache Parquet `FileFormat` implementation
#[derive(Debug, Default)]
pub struct ParquetFormat {
    options: TableParquetOptions,
}

impl ParquetFormat {
    /// Construct a new Format with no local overrides
    pub fn new() -> Self {
        Self::default()
    }

    /// Set [`pruning`]
    ///
    /// [`pruning`]: datafusion_common::config::ParquetOptions::pruning
    pub fn with_enable_pruning(mut self, enable: bool) -> Self {
        self.options.global.pruning = enable;
        self
    }

    /// Get [`pruning`]
    ///
    /// [`pruning`]: datafusion_common::config::ParquetOptions::pruning
    pub fn enable_pruning(&self) -> bool {
        self.options.global.pruning
    }

    /// Set [`metadata_size_hint`]
    ///
    /// [`metadata_size_hint`]: datafusion_common::config::ParquetOptions::metadata_size_hint
    pub fn with_metadata_size_hint(mut self, size_hint: Option<usize>) -> Self {
        self.options.global.metadata_size_hint = size_hint;
        self
    }

    /// Get [`metadata_size_hint`]
    ///
    /// [`metadata_size_hint`]: datafusion_common::config::ParquetOptions::metadata_size_hint
    pub fn metadata_size_hint(&self) -> Option<usize> {
        self.options.global.metadata_size_hint
    }

    /// Set [`skip_metadata`]
    ///
    /// [`skip_metadata`]: datafusion_common::config::ParquetOptions::skip_metadata
    pub fn with_skip_metadata(mut self, skip_metadata: bool) -> Self {
        self.options.global.skip_metadata = skip_metadata;
        self
    }

    /// Get [`skip_metadata`]
    ///
    /// [`skip_metadata`]: datafusion_common::config::ParquetOptions::skip_metadata
    pub fn skip_metadata(&self) -> bool {
        self.options.global.skip_metadata
    }

    /// Set Parquet options for the ParquetFormat
    pub fn with_options(mut self, options: TableParquetOptions) -> Self {
        self.options = options;
        self
    }

    /// Parquet options
    pub fn options(&self) -> &TableParquetOptions {
        &self.options
    }

    /// Get [`schema_force_view_types`]
    ///
    /// [`schema_force_view_types`]: datafusion_common::config::ParquetOptions::schema_force_view_types
    pub fn force_view_types(&self) -> bool {
        self.options.global.schema_force_view_types
    }

    /// Set [`schema_force_view_types`]
    ///
    /// [`schema_force_view_types`]: datafusion_common::config::ParquetOptions::schema_force_view_types
    pub fn with_force_view_types(mut self, use_views: bool) -> Self {
        self.options.global.schema_force_view_types = use_views;
        self
    }

    /// Get [`binary_as_string`]
    ///
    /// [`binary_as_string`]: datafusion_common::config::ParquetOptions::binary_as_string
    pub fn binary_as_string(&self) -> bool {
        self.options.global.binary_as_string
    }

    /// Set [`binary_as_string`]
    ///
    /// [`binary_as_string`]: datafusion_common::config::ParquetOptions::binary_as_string
    pub fn with_binary_as_string(mut self, binary_as_string: bool) -> Self {
        self.options.global.binary_as_string = binary_as_string;
        self
    }

    /// Get [`coerce_int96`]
    ///
    /// [`coerce_int96`]: datafusion_common::config::ParquetOptions::coerce_int96
    pub fn coerce_int96(&self) -> Option<DFTimeUnit> {
        self.options.global.coerce_int96
    }

    /// Set [`coerce_int96`]
    ///
    /// [`coerce_int96`]: datafusion_common::config::ParquetOptions::coerce_int96
    pub fn with_coerce_int96(mut self, time_unit: Option<DFTimeUnit>) -> Self {
        self.options.global.coerce_int96 = time_unit;
        self
    }
}

/// Clears all metadata (Schema level and field level) on an iterator
/// of Schemas, except for the extension type of the fields, which is part
/// of the type of a field.
fn clear_metadata(
    schemas: impl IntoIterator<Item = Schema>,
) -> impl Iterator<Item = Schema> {
    schemas.into_iter().map(|schema| {
        let fields = schema
            .fields()
            .iter()
            .map(|field| {
                let metadata = field
                    .metadata()
                    .iter()
                    .filter(|(key, _)| {
                        key.as_str() == EXTENSION_TYPE_NAME_KEY
                            || key.as_str() == EXTENSION_TYPE_METADATA_KEY
                    })
                    .map(|(key, value)| (key.clone(), value.clone()))
                    .collect::<Metadata>();
                field.as_ref().clone().with_metadata(metadata)
            })
            .collect::<Fields>();
        Schema::new(fields)
    })
}

/// Widen fields missing from some of their containing schemas. An absent parent
/// produces a null parent, not a null value for each required child, so children
/// are compared only across files in which their parent exists.
fn mark_partially_present_fields_nullable(schema: Schema, sources: &[Schema]) -> Schema {
    if sources.len() <= 1
        || sources[1..]
            .iter()
            .all(|source| source.fields() == sources[0].fields())
    {
        return schema;
    }
    let fields = widen_fields(
        schema.fields(),
        &sources.iter().map(Schema::fields).collect::<Vec<_>>(),
    );
    Schema::new_with_metadata(fields, schema.metadata().clone())
}

fn widen_fields(fields: &Fields, sources: &[&Fields]) -> Fields {
    if !sources.is_empty()
        && fields == sources[0]
        && sources[1..].iter().all(|source| *source == sources[0])
    {
        return fields.clone();
    }

    let mut present: HashMap<&str, Vec<&FieldRef>> = HashMap::new();
    for source in sources {
        for field in *source {
            present.entry(field.name()).or_default().push(field);
        }
    }
    fields
        .iter()
        .map(|field| {
            let occurrences = present
                .get(field.name().as_str())
                .map(Vec::as_slice)
                .unwrap_or_default();
            let missing = occurrences.is_empty() || occurrences.len() < sources.len();
            widen_field(field, occurrences, missing)
        })
        .collect()
}

fn widen_field(field: &FieldRef, sources: &[&FieldRef], missing: bool) -> FieldRef {
    let source_types = sources.iter().map(|f| f.data_type()).collect::<Vec<_>>();
    let data_type = widen_nested_type(field.data_type(), &source_types);
    let nullable = field.is_nullable() || missing;
    if &data_type == field.data_type() && nullable == field.is_nullable() {
        Arc::clone(field)
    } else {
        Arc::new(
            field
                .as_ref()
                .clone()
                .with_data_type(data_type)
                .with_nullable(nullable),
        )
    }
}

fn widen_nested_type(data_type: &DataType, sources: &[&DataType]) -> DataType {
    match data_type {
        DataType::Struct(fields) => {
            let sources = sources
                .iter()
                .filter_map(|t| match t {
                    DataType::Struct(fields) => Some(fields),
                    _ => None,
                })
                .collect::<Vec<_>>();
            DataType::Struct(widen_fields(fields, &sources))
        }
        DataType::List(field) | DataType::LargeList(field) => {
            let sources = sources
                .iter()
                .filter_map(|t| match t {
                    DataType::List(f) | DataType::LargeList(f) => Some(f),
                    _ => None,
                })
                .collect::<Vec<_>>();
            let field = widen_field(field, &sources, false);
            if matches!(data_type, DataType::List(_)) {
                DataType::List(field)
            } else {
                DataType::LargeList(field)
            }
        }
        // Parquet cannot represent unions. Arrow requires exact type equality
        // for ListView, LargeListView, FixedSizeList, Map, Dictionary, and
        // RunEndEncoded, so nested evolution in those types is rejected earlier.
        _ => data_type.clone(),
    }
}

#[cfg(feature = "parquet_encryption")]
async fn get_file_decryption_properties(
    state: &dyn Session,
    options: &TableParquetOptions,
    file_path: &Path,
) -> Result<Option<Arc<FileDecryptionProperties>>> {
    Ok(match &options.crypto.file_decryption {
        Some(cfd) => Some(Arc::new(FileDecryptionProperties::try_from(cfd.clone())?)),
        None => match &options.crypto.factory_id {
            Some(factory_id) => {
                let factory =
                    state.runtime_env().parquet_encryption_factory(factory_id)?;
                factory
                    .get_file_decryption_properties(
                        &options.crypto.factory_options,
                        file_path,
                    )
                    .await?
            }
            None => None,
        },
    })
}

#[cfg(not(feature = "parquet_encryption"))]
#[expect(clippy::unused_async)]
async fn get_file_decryption_properties(
    _state: &dyn Session,
    _options: &TableParquetOptions,
    _file_path: &Path,
) -> Result<Option<Arc<FileDecryptionProperties>>> {
    Ok(None)
}

/// Fetch the footer of `object` and compute its statistics and ordering for
/// [`ParquetFormat::infer_stats_and_ordering`].
async fn fetch_stats_and_ordering(
    store: &dyn ObjectStore,
    object: &ObjectMeta,
    metadata_size_hint: Option<usize>,
    file_decryption_properties: Option<Arc<FileDecryptionProperties>>,
    file_metadata_cache: Arc<FileMetadataCache>,
    table_schema: &SchemaRef,
    physical_column_indices: Option<&[usize]>,
) -> Result<datafusion_datasource::file_format::FileMeta> {
    let metadata_reader = DFParquetMetadata::new(store, object)
        .with_metadata_size_hint(metadata_size_hint)
        .with_decryption_properties(file_decryption_properties)
        .with_file_metadata_cache(Some(file_metadata_cache));
    let metadata = metadata_reader.fetch_metadata().await?;
    let native_file_schema =
        DFParquetMetadata::native_schema_from_parquet_metadata(&metadata)?;
    let (statistics, physical_statistics) = match physical_column_indices {
        Some(column_indices) => {
            let (statistics, physical_statistics) =
                DFParquetMetadata::statistics_and_physical_from_parquet_metadata_with_schema(
                    &metadata,
                    table_schema,
                    &native_file_schema,
                    column_indices,
                )?;
            (statistics, Some(physical_statistics))
        }
        None => (
            DFParquetMetadata::statistics_from_parquet_metadata_with_schema(
                &metadata,
                table_schema,
                &native_file_schema,
            )?,
            None,
        ),
    };
    let ordering =
        crate::metadata::ordering_from_parquet_metadata(&metadata, table_schema)?;
    let file_meta = datafusion_datasource::file_format::FileMeta::new(statistics)
        .with_ordering(ordering);
    Ok(match physical_statistics {
        Some(physical_statistics) => {
            file_meta.with_physical_statistics(physical_statistics)
        }
        None => file_meta,
    })
}

async fn infer_stats_and_ordering_impl(
    format: &ParquetFormat,
    state: &dyn Session,
    store: &Arc<dyn ObjectStore>,
    table_schema: SchemaRef,
    object: &ObjectMeta,
    physical_column_indices: Option<Vec<usize>>,
) -> Result<datafusion_datasource::file_format::FileMeta> {
    let file_decryption_properties =
        get_file_decryption_properties(state, &format.options, &object.location).await?;
    let file_metadata_cache = state.runtime_env().cache_manager.get_file_metadata_cache();
    let metadata_size_hint = format.metadata_size_hint();

    // Decoding the footer and converting its statistics is CPU bound and
    // grows with the number of columns. Callers such as `ListingTable` run
    // this for many files concurrently from a single planning task, so run
    // it in its own task to spread that work over the runtime's threads
    // instead of decoding every file on the thread polling the planner.
    // As in `spawn_buffered`, only spawn from a multi-thread tokio runtime.
    let store = Arc::clone(store);
    let object = object.clone();
    let fetch = async move {
        fetch_stats_and_ordering(
            store.as_ref(),
            &object,
            metadata_size_hint,
            file_decryption_properties,
            file_metadata_cache,
            &table_schema,
            physical_column_indices.as_deref(),
        )
        .await
    };
    match tokio::runtime::Handle::try_current() {
        Ok(handle)
            if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread =>
        {
            SpawnedTask::spawn(fetch)
                .join_unwind()
                .await
                .map_err(|e| DataFusionError::ExecutionJoin(Box::new(e)))?
        }
        // Otherwise do the work on this task, where the caller polls it
        // together with the other files (for example in `ListingTable`'s
        // `buffer_unordered`).
        _ => fetch.await,
    }
}

#[derive(Debug)]
struct FileDictionaryPagePlan {
    object_meta: ObjectMeta,
    cache_key: TableScopedPath,
    statistics_cache: Option<Arc<FileStatisticsCacheRef>>,
    base_statistics: Arc<PhysicalFileStatistics>,
}

#[derive(Debug)]
struct ScanDictionaryPageColumnPlan {
    table_index: usize,
    candidates: Vec<(Path, DictionaryPageNdvCandidate)>,
}

#[derive(Debug)]
struct ScanDictionaryPageFile {
    object_meta: ObjectMeta,
    table_reference: Option<TableReference>,
    statistics_cache: Option<Arc<FileStatisticsCacheRef>>,
    base_statistics: Arc<PhysicalFileStatistics>,
    ranges: Vec<FileRange>,
}

fn matching_statistics_cache(
    left: Option<&Arc<FileStatisticsCacheRef>>,
    right: Option<&Arc<FileStatisticsCacheRef>>,
) -> bool {
    match (left, right) {
        (Some(left), Some(right)) => Arc::ptr_eq(left, right),
        (None, None) => true,
        _ => false,
    }
}

impl ParquetFormat {
    /// Return true when dictionary-page refinement cannot add evidence for any
    /// requested column. This is intentionally a reject-only scan over borrowed
    /// metadata: the physical optimizer still validates file consistency and
    /// decides whether the existing bounds are profitable.
    fn dictionary_page_refinement_is_already_strict(
        conf: &FileScanConfig,
        requested_table_indices: &[usize],
    ) -> bool {
        let mut saw_file = false;
        for file in conf.file_groups.iter().flat_map(|group| group.iter()) {
            saw_file = true;
            let expected_extensions =
                1 + usize::from(file.extension::<FileStatisticsCacheRef>().is_some());
            if file.arrow_schema.is_some() || file.extensions.len() != expected_extensions
            {
                return false;
            }
            let Some(statistics) = file.extension::<PhysicalFileStatistics>() else {
                return false;
            };
            let Some(rows) = statistics.num_rows else {
                return false;
            };
            for &table_index in requested_table_indices {
                let Some(column) = statistics.column(table_index) else {
                    return false;
                };
                if column.native_dictionary_value_type != Some(DataType::Utf8) {
                    return false;
                }
                if rows != 0
                    && (!matches!(
                        column.dictionary_distinct_count_source,
                        Some(
                            DictionaryDistinctCountSource::Footer
                                | DictionaryDistinctCountSource::DictionaryPage
                        )
                    ) || column.dictionary_distinct_count_upper_bound.is_none())
                {
                    return false;
                }
            }
        }
        saw_file
    }

    /// Reject scans whose first physical file proves that no refinable column
    /// can fit the scan-wide dictionary-header budget. Cache misses and
    /// inconsistent metadata fail open; the full refinement path retains final
    /// authority.
    fn first_file_dictionary_page_budget_may_fit(
        conf: &FileScanConfig,
        requested_table_indices: &[usize],
        store: &dyn ObjectStore,
        file_metadata_cache: &Arc<FileMetadataCache>,
    ) -> bool {
        let Some(file) = conf
            .file_groups
            .iter()
            .flat_map(|group| group.iter())
            .next()
        else {
            return true;
        };
        let Some(statistics) = file.extension::<PhysicalFileStatistics>() else {
            return true;
        };
        let Some(expected_rows) = statistics.num_rows else {
            return true;
        };

        let mut has_refinable_column = false;
        for &table_index in requested_table_indices {
            let Some(column) = statistics.column(table_index) else {
                return true;
            };
            if column.native_dictionary_value_type != Some(DataType::Utf8)
                || column.dictionary_distinct_count_upper_bound.is_none()
            {
                return true;
            }
            match column.dictionary_distinct_count_source {
                Some(
                    DictionaryDistinctCountSource::RowCountFallback
                    | DictionaryDistinctCountSource::Mixed,
                ) => {
                    has_refinable_column = true;
                }
                Some(
                    DictionaryDistinctCountSource::Footer
                    | DictionaryDistinctCountSource::DictionaryPage,
                ) => {
                    // A column that is strict in the first file may still
                    // need a bounded refinement in a later file.
                    return true;
                }
                None => return true,
            }
        }
        if !has_refinable_column {
            return true;
        }

        let Some(metadata) = DFParquetMetadata::new(store, &file.object_meta)
            .with_file_metadata_cache(Some(Arc::clone(file_metadata_cache)))
            .cached_metadata()
        else {
            return true;
        };
        let mut metadata_rows = 0usize;
        let mut nonempty_row_groups = 0usize;
        for row_group in metadata.row_groups() {
            let Ok(rows) = usize::try_from(row_group.num_rows()) else {
                return true;
            };
            let Some(next_rows) = metadata_rows.checked_add(rows) else {
                return true;
            };
            metadata_rows = next_rows;
            nonempty_row_groups += usize::from(rows != 0);
        }
        if metadata_rows != expected_rows {
            return true;
        }
        nonempty_row_groups <= MAX_DICTIONARY_PAGE_HEADER_REQUESTS_PER_SCAN
    }

    fn unique_dictionary_page_files(
        conf: &FileScanConfig,
    ) -> Option<BTreeMap<Path, ScanDictionaryPageFile>> {
        let mut unique_files = BTreeMap::new();
        for file in conf.file_groups.iter().flat_map(|group| group.iter()) {
            let statistics_cache = file.extensions.get_arc::<FileStatisticsCacheRef>();
            let expected_extensions = 1 + usize::from(statistics_cache.is_some());
            if file.arrow_schema.is_some() || file.extensions.len() != expected_extensions
            {
                return None;
            }
            let base_statistics = file.extensions.get_arc::<PhysicalFileStatistics>()?;
            let file_size = i64::try_from(file.object_meta.size).ok()?;
            let range = file.range.clone().unwrap_or(FileRange {
                start: 0,
                end: file_size,
            });
            match unique_files.entry(file.object_meta.location.clone()) {
                std::collections::btree_map::Entry::Vacant(entry) => {
                    entry.insert(ScanDictionaryPageFile {
                        object_meta: file.object_meta.clone(),
                        table_reference: file.table_reference.clone(),
                        statistics_cache,
                        base_statistics,
                        ranges: vec![range],
                    });
                }
                std::collections::btree_map::Entry::Occupied(mut entry) => {
                    let existing = entry.get_mut();
                    if existing.object_meta != file.object_meta
                        || existing.table_reference != file.table_reference
                        || !matching_statistics_cache(
                            existing.statistics_cache.as_ref(),
                            statistics_cache.as_ref(),
                        )
                        || (!Arc::ptr_eq(&existing.base_statistics, &base_statistics)
                            && existing.base_statistics.as_ref()
                                != base_statistics.as_ref())
                    {
                        return None;
                    }
                    existing.ranges.push(range);
                }
            }
        }
        (!unique_files.is_empty()).then_some(unique_files)
    }

    async fn enrich_dictionary_page_ndv_for_scan(
        &self,
        state: &dyn Session,
        conf: &mut FileScanConfig,
        requests: &[StatisticsRequest],
    ) {
        let file_schema = Arc::clone(conf.file_schema());
        // Filter-only dictionary preservation requests ByteSize because it
        // needs footer byte/encoding evidence, not a refined NDV. Restrict
        // page-header reads to aggregate DistinctCount requests.
        let mut requested_table_indices = vec![];
        for request in requests {
            let StatisticsRequest::DistinctCount(column) = request else {
                continue;
            };
            let mut matches = file_schema
                .fields()
                .iter()
                .enumerate()
                .filter(|(_, field)| {
                    field.name() == &column.name
                        && field.data_type() == &DataType::Utf8View
                })
                .map(|(index, _)| index);
            let Some(table_index) = matches.next() else {
                return;
            };
            if matches.next().is_some() {
                return;
            }
            requested_table_indices.push(table_index);
        }
        requested_table_indices.sort_unstable();
        requested_table_indices.dedup();
        // At least one page-header read is required for every refined column.
        // Keep even cheap footer preflight bounded on very wide aggregates.
        if requested_table_indices.is_empty()
            || requested_table_indices.len()
                > MAX_DICTIONARY_PAGE_HEADER_REQUESTS_PER_SCAN
        {
            return;
        }

        // Match the physical rule's fail-closed scan gates before doing any
        // optional object-store work.
        if conf.limit.is_some()
            || conf.expr_adapter_factory.is_some()
            || conf.file_source.exact_filter().is_some()
        {
            return;
        }
        // Cached scans commonly reach this point with strict evidence already
        // populated for every requested key. Avoid rebuilding and cloning the
        // deduplicated file map on every replan when no page read can help.
        if Self::dictionary_page_refinement_is_already_strict(
            conf,
            &requested_table_indices,
        ) {
            return;
        }
        let store = match state.runtime_env().object_store(&conf.object_store_url) {
            Ok(store) => store,
            Err(error) => {
                debug!(
                    "Failed to resolve object store for optional dictionary statistics: {error}"
                );
                return;
            }
        };
        let file_metadata_cache =
            state.runtime_env().cache_manager.get_file_metadata_cache();
        if !Self::first_file_dictionary_page_budget_may_fit(
            conf,
            &requested_table_indices,
            store.as_ref(),
            &file_metadata_cache,
        ) {
            return;
        }
        let Some(unique_files) = Self::unique_dictionary_page_files(conf) else {
            return;
        };
        let mut file_plans = BTreeMap::new();
        for (path, mut file) in unique_files {
            let Ok(file_size) = i64::try_from(file.object_meta.size) else {
                return;
            };
            file.ranges.sort_unstable();
            let mut next_start = 0;
            for range in file.ranges {
                if range.start != next_start
                    || range.end <= range.start
                    || range.end > file_size
                {
                    return;
                }
                next_start = range.end;
            }
            if next_start != file_size {
                return;
            }

            let cache_key = TableScopedPath {
                table: file.table_reference,
                path: path.clone(),
            };
            file_plans.insert(
                path,
                FileDictionaryPagePlan {
                    object_meta: file.object_meta,
                    cache_key,
                    statistics_cache: file.statistics_cache,
                    base_statistics: file.base_statistics,
                },
            );
        }

        let mut budget = DictionaryPageHeaderBudget::new();
        let mut selected = vec![];
        'column: for table_index in requested_table_indices {
            let mut eligible = true;
            let mut fallback_paths = vec![];
            for (path, file) in &file_plans {
                let Some(statistics) = file.base_statistics.column(table_index) else {
                    eligible = false;
                    break;
                };
                if statistics.native_dictionary_value_type != Some(DataType::Utf8) {
                    eligible = false;
                    break;
                }
                let Some(rows) = file.base_statistics.num_rows else {
                    eligible = false;
                    break;
                };
                // Empty files neither add work nor cardinality. They must not
                // make a profitable nonempty file fail its byte/source gates.
                if rows == 0 {
                    continue;
                }
                if statistics.min_row_group_value_bytes_per_row.is_none() {
                    eligible = false;
                    break;
                }
                if statistics
                    .min_row_group_value_bytes_per_encoded_byte
                    .is_none_or(|ratio| {
                        ratio < MIN_DICTIONARY_VALUE_BYTES_PER_ENCODED_BYTE
                    })
                {
                    eligible = false;
                    break;
                }
                match statistics.dictionary_distinct_count_source {
                    Some(
                        DictionaryDistinctCountSource::Footer
                        | DictionaryDistinctCountSource::DictionaryPage,
                    ) => {
                        if statistics.dictionary_distinct_count_upper_bound.is_none() {
                            eligible = false;
                            break;
                        }
                    }
                    Some(
                        DictionaryDistinctCountSource::RowCountFallback
                        | DictionaryDistinctCountSource::Mixed,
                    ) => {
                        if statistics.dictionary_distinct_count_upper_bound.is_none() {
                            eligible = false;
                            break;
                        }
                        fallback_paths.push(path.clone());
                    }
                    None => {
                        eligible = false;
                        break;
                    }
                }
            }
            // A small source can feed a much larger joined aggregate. The
            // physical optimizer applies the query-aware work and cardinality
            // gates after refinement, so do not repeat them with scan rows.
            if !eligible {
                continue;
            }
            if fallback_paths.is_empty() {
                continue;
            }
            let mut candidates = vec![];
            let mut column_budget = budget.clone();
            for path in fallback_paths {
                let file = &file_plans[&path];
                let statistics = file
                    .base_statistics
                    .column(table_index)
                    .expect("preflight validated the requested column");
                let metadata_reader =
                    DFParquetMetadata::new(store.as_ref(), &file.object_meta)
                        .with_file_metadata_cache(Some(Arc::clone(&file_metadata_cache)));
                let Some(metadata) = metadata_reader.cached_metadata() else {
                    continue 'column;
                };
                let Some(candidate) = metadata_reader.dictionary_page_ndv_candidate(
                    &metadata,
                    file_schema.as_ref(),
                    table_index,
                    statistics,
                    &mut column_budget,
                ) else {
                    continue 'column;
                };
                candidates.push((path, candidate));
            }
            budget = column_budget;
            selected.push(ScanDictionaryPageColumnPlan {
                table_index,
                candidates,
            });
        }
        if selected.is_empty() {
            return;
        }

        let mut candidates_by_path: BTreeMap<_, Vec<_>> = BTreeMap::new();
        for plan in &selected {
            for (path, candidate) in &plan.candidates {
                candidates_by_path
                    .entry(path.clone())
                    .or_default()
                    .push(candidate.clone());
            }
        }
        for path in candidates_by_path.keys() {
            match get_file_decryption_properties(state, &self.options, path).await {
                Ok(None) => {}
                Ok(Some(_)) => return,
                Err(error) => {
                    debug!(
                        "Failed to configure optional dictionary statistics for {path}: {error}"
                    );
                    return;
                }
            }
        }
        let read_concurrency = state
            .config_options()
            .execution
            .meta_fetch_concurrency
            .get();
        let reads = futures::stream::iter(candidates_by_path.into_iter().map(
            |(path, candidates)| {
                let store = Arc::clone(&store);
                let object_meta = file_plans[&path].object_meta.clone();
                async move {
                    let reader = DFParquetMetadata::new(store.as_ref(), &object_meta);
                    let results = reader
                        .read_dictionary_page_ndv_candidates(&candidates)
                        .await;
                    (path, results)
                }
            },
        ))
        .buffer_unordered(read_concurrency)
        .collect::<Vec<_>>()
        .await;
        let bounds: HashMap<_, _> = reads
            .into_iter()
            .flat_map(|(path, results)| {
                results.into_iter().map(move |(table_index, upper_bound)| {
                    ((path.clone(), table_index), upper_bound)
                })
            })
            .collect();
        selected.retain(|plan| {
            plan.candidates
                .iter()
                .all(|(path, _)| bounds.contains_key(&(path.clone(), plan.table_index)))
        });
        if selected.is_empty() {
            return;
        }

        let mut updated: BTreeMap<_, Arc<PhysicalFileStatistics>> = BTreeMap::new();
        for plan in selected {
            for (path, _) in plan.candidates {
                let physical_statistics =
                    updated.entry(path.clone()).or_insert_with(|| {
                        Arc::new(file_plans[&path].base_statistics.as_ref().clone())
                    });
                let physical_statistics = Arc::make_mut(physical_statistics);
                let Some((_, statistics)) = physical_statistics
                    .column_statistics
                    .iter_mut()
                    .find(|(index, _)| *index == plan.table_index)
                else {
                    return;
                };
                statistics.dictionary_distinct_count_upper_bound =
                    bounds.get(&(path, plan.table_index)).copied();
                statistics.dictionary_distinct_count_source =
                    Some(DictionaryDistinctCountSource::DictionaryPage);
            }
        }
        if updated.is_empty() {
            return;
        }
        Self::cache_dictionary_page_statistics(
            file_schema.as_ref(),
            &file_plans,
            &updated,
        );
        for file in conf
            .file_groups
            .iter_mut()
            .flat_map(|group| group.iter_mut())
        {
            if let Some(statistics) = updated.get(&file.object_meta.location) {
                file.extensions.insert_arc(Arc::clone(statistics));
            }
        }
    }

    /// Persist successfully decoded scalar bounds in the existing statistics
    /// cache. Only the compact value is shared; dictionary-page byte ranges
    /// remain private to this scan.
    fn cache_dictionary_page_statistics(
        file_schema: &Schema,
        file_plans: &BTreeMap<Path, FileDictionaryPagePlan>,
        updated: &BTreeMap<Path, Arc<PhysicalFileStatistics>>,
    ) {
        let schema_fingerprint = Arc::new(SchemaFingerprint::from_schema(file_schema));
        for (path, scan_statistics) in updated {
            let file = &file_plans[path];
            let Some(cache) = &file.statistics_cache else {
                continue;
            };
            let cache = cache.cache();
            let Some(cached) = cache.get(&file.cache_key) else {
                continue;
            };
            if !cached.is_valid_for(&file.object_meta, &schema_fingerprint) {
                continue;
            }
            let Some(cached_statistics) = cached.physical_statistics() else {
                continue;
            };
            if cached_statistics.num_rows != file.base_statistics.num_rows {
                continue;
            }
            let mut merged = cached_statistics.as_ref().clone();
            let mut changed = false;
            for (index, refined) in &scan_statistics.column_statistics {
                if refined.dictionary_distinct_count_source
                    != Some(DictionaryDistinctCountSource::DictionaryPage)
                    || cached
                        .physical_statistics_coverage()
                        .binary_search(index)
                        .is_err()
                {
                    continue;
                }
                let Some((_, column)) = merged
                    .column_statistics
                    .iter_mut()
                    .find(|(cached_index, _)| cached_index == index)
                else {
                    continue;
                };
                column.dictionary_distinct_count_upper_bound =
                    refined.dictionary_distinct_count_upper_bound;
                column.dictionary_distinct_count_source =
                    refined.dictionary_distinct_count_source;
                changed = true;
            }
            if changed {
                let coverage = cached.physical_statistics_coverage().to_vec();
                put_file_statistics_cache_entry(
                    cache.as_ref(),
                    &file.cache_key,
                    cached
                        .with_shared_physical_statistics(Arc::new(merged))
                        .with_physical_statistics_coverage(coverage),
                );
            }
        }
    }
}

#[async_trait]
impl FileFormat for ParquetFormat {
    fn supports_physical_statistics(&self) -> bool {
        true
    }

    fn get_ext(&self) -> String {
        ParquetFormatFactory::new().get_ext()
    }

    fn get_ext_with_compression(
        &self,
        file_compression_type: &FileCompressionType,
    ) -> Result<String> {
        let ext = self.get_ext();
        match file_compression_type.get_variant() {
            CompressionTypeVariant::UNCOMPRESSED => Ok(ext),
            _ => internal_err!("Parquet FileFormat does not support compression."),
        }
    }

    fn compression_type(&self) -> Option<FileCompressionType> {
        None
    }

    async fn infer_schema(
        &self,
        state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        objects: &[ObjectMeta],
    ) -> Result<SchemaRef> {
        let coerce_int96 = self.coerce_int96().map(arrow::datatypes::TimeUnit::from);
        let coerce_int96_tz = self
            .options
            .global
            .coerce_int96_tz
            .as_ref()
            .map(|tz| Arc::<str>::from(tz.as_str()));
        let dictionary_read_max_distinct_values =
            self.options.global.dictionary_read_max_distinct_values;
        let dictionary_reads_are_enabled = dictionary_reads_enabled(
            self.options.global.enable_rle_to_dictionary,
            dictionary_read_max_distinct_values,
        );

        let file_metadata_cache =
            state.runtime_env().cache_manager.get_file_metadata_cache();

        let mut schemas: Vec<_> = futures::stream::iter(objects)
            .map(|object| async {
                let file_decryption_properties = get_file_decryption_properties(
                    state,
                    &self.options,
                    &object.location,
                )
                .await?;
                let meta = DFParquetMetadata::new(store.as_ref(), object)
                    .with_metadata_size_hint(self.metadata_size_hint())
                    .with_decryption_properties(file_decryption_properties)
                    .with_file_metadata_cache(Some(Arc::clone(&file_metadata_cache)))
                    .with_coerce_int96(coerce_int96)
                    .with_coerce_int96_tz(coerce_int96_tz.clone())
                    .with_enable_rle_to_dictionary(
                        self.options.global.enable_rle_to_dictionary,
                    )
                    .with_dictionary_read_max_distinct_values(
                        dictionary_read_max_distinct_values,
                    );
                let result = meta.fetch_schema_with_location().await?;
                Ok::<_, DataFusionError>(result)
            })
            .boxed() // Workaround https://github.com/rust-lang/rust/issues/64552
            // fetch schemas concurrently, if requested
            .buffer_unordered(
                state
                    .config_options()
                    .execution
                    .meta_fetch_concurrency
                    .get(),
            )
            .try_collect()
            .await?;

        // Schema inference adds fields based the order they are seen
        // which depends on the order the files are processed. For some
        // object stores (like local file systems) the order returned from list
        // is not deterministic. Thus, to ensure deterministic schema inference
        // sort the files first.
        // https://github.com/apache/datafusion/pull/6629
        schemas
            .sort_unstable_by(|(location1, _), (location2, _)| location1.cmp(location2));

        let mut seen = HashSet::new();
        for (location, schema) in &schemas {
            ensure_unique_field_names(schema, &mut seen).map_err(|err| {
                DataFusionError::Context(
                    format!("Error when processing Parquet file {location}"),
                    Box::new(err),
                )
            })?;
        }
        drop(seen);

        // Normalize dict-promoted schemas before merging so mixed dict/plain files merge cleanly.
        let mut schemas: Vec<Schema> =
            schemas.into_iter().map(|(_, schema)| schema).collect();
        if dictionary_reads_are_enabled {
            if dictionary_read_max_distinct_values.is_some() {
                let (dictionary_columns, plain_columns) = schemas
                    .iter()
                    .flat_map(|schema| schema.fields())
                    .fold((HashSet::new(), HashSet::new()), |mut columns, field| {
                        match field.data_type() {
                            DataType::Dictionary(_, _) => &mut columns.0,
                            _ => &mut columns.1,
                        }
                        .insert(field.name().clone());
                        columns
                    });
                let mixed: HashSet<String> = dictionary_columns
                    .intersection(&plain_columns)
                    .cloned()
                    .collect();
                schemas = schemas
                    .into_iter()
                    .map(|schema| {
                        demote_dictionary_columns(&schema, &mixed).unwrap_or(schema)
                    })
                    .collect();
            }
            schemas = crate::schema_coercion::uniform_dict_schemas(schemas);
        }

        let source_schemas = schemas.clone();
        let schema = if self.skip_metadata() {
            Schema::try_merge(clear_metadata(schemas))
        } else {
            Schema::try_merge(schemas)
        }?;

        let schema = mark_partially_present_fields_nullable(schema, &source_schemas);

        let schema = if self.binary_as_string() {
            transform_binary_to_string(&schema)
        } else {
            schema
        };

        let schema = if self.force_view_types() {
            transform_schema_to_view(&schema)
        } else {
            schema
        };

        Ok(Arc::new(schema))
    }

    async fn infer_stats(
        &self,
        state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        table_schema: SchemaRef,
        object: &ObjectMeta,
    ) -> Result<Statistics> {
        let file_decryption_properties =
            get_file_decryption_properties(state, &self.options, &object.location)
                .await?;
        let file_metadata_cache =
            state.runtime_env().cache_manager.get_file_metadata_cache();
        DFParquetMetadata::new(store, object)
            .with_metadata_size_hint(self.metadata_size_hint())
            .with_decryption_properties(file_decryption_properties)
            .with_file_metadata_cache(Some(file_metadata_cache))
            .fetch_statistics(&table_schema)
            .await
    }

    async fn infer_ordering(
        &self,
        state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        table_schema: SchemaRef,
        object: &ObjectMeta,
    ) -> Result<Option<LexOrdering>> {
        let file_decryption_properties =
            get_file_decryption_properties(state, &self.options, &object.location)
                .await?;
        let file_metadata_cache =
            state.runtime_env().cache_manager.get_file_metadata_cache();
        let metadata = DFParquetMetadata::new(store, object)
            .with_metadata_size_hint(self.metadata_size_hint())
            .with_decryption_properties(file_decryption_properties)
            .with_file_metadata_cache(Some(file_metadata_cache))
            .fetch_metadata()
            .await?;
        crate::metadata::ordering_from_parquet_metadata(&metadata, &table_schema)
    }

    async fn infer_stats_and_ordering(
        &self,
        state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        table_schema: SchemaRef,
        object: &ObjectMeta,
    ) -> Result<datafusion_datasource::file_format::FileMeta> {
        infer_stats_and_ordering_impl(self, state, store, table_schema, object, None)
            .await
    }

    async fn infer_stats_and_ordering_with_physical_statistics(
        &self,
        state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        table_schema: SchemaRef,
        object: &ObjectMeta,
        physical_column_indices: &[usize],
    ) -> Result<datafusion_datasource::file_format::FileMeta> {
        infer_stats_and_ordering_impl(
            self,
            state,
            store,
            table_schema,
            object,
            Some(physical_column_indices.to_vec()),
        )
        .await
    }

    async fn create_physical_plan_with_statistics_requests(
        &self,
        state: &dyn Session,
        mut conf: FileScanConfig,
        statistics_requests: &[StatisticsRequest],
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let has_physical_statistics = conf
            .file_groups
            .iter()
            .flat_map(|group| group.iter())
            .next()
            .and_then(|file| file.extension::<PhysicalFileStatistics>())
            .is_some();
        if has_physical_statistics
            && statistics_requests
                .iter()
                .any(|request| matches!(request, StatisticsRequest::DistinctCount(_)))
        {
            self.enrich_dictionary_page_ndv_for_scan(
                state,
                &mut conf,
                statistics_requests,
            )
            .await;
        }
        self.create_physical_plan(state, conf).await
    }

    async fn create_physical_plan(
        &self,
        state: &dyn Session,
        conf: FileScanConfig,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let mut metadata_size_hint = None;

        if let Some(metadata) = self.metadata_size_hint() {
            metadata_size_hint = Some(metadata);
        }

        let mut source = conf
            .file_source()
            .downcast_ref::<ParquetSource>()
            .cloned()
            .ok_or_else(|| internal_datafusion_err!("Expected ParquetSource"))?;
        source = source.with_table_parquet_options(self.options.clone());

        // Use the CachedParquetFileReaderFactory
        let metadata_cache = state.runtime_env().cache_manager.get_file_metadata_cache();
        let store = state
            .runtime_env()
            .object_store(conf.object_store_url.clone())?;
        let cached_parquet_read_factory =
            Arc::new(CachedParquetFileReaderFactory::new(store, metadata_cache));
        source = source.with_parquet_file_reader_factory(cached_parquet_read_factory);

        if let Some(metadata_size_hint) = metadata_size_hint {
            source = source.with_metadata_size_hint(metadata_size_hint);
        }

        source = self.set_source_encryption_factory(source, state)?;

        let conf = FileScanConfigBuilder::from(conf)
            .with_source(Arc::new(source))
            .build();
        Ok(DataSourceExec::from_data_source(conf))
    }

    async fn create_writer_physical_plan(
        &self,
        input: Arc<dyn ExecutionPlan>,
        _state: &dyn Session,
        conf: FileSinkConfig,
        order_requirements: Option<LexRequirement>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if conf.insert_op != InsertOp::Append {
            return not_impl_err!("Overwrites are not implemented yet for Parquet");
        }

        // Convert ordering requirements to Parquet SortingColumns for file metadata
        let sorting_columns = if let Some(ref requirements) = order_requirements {
            let ordering: LexOrdering = requirements.clone().into();
            let writer_schema = get_writer_schema(&conf);
            // In cases like `COPY (... ORDER BY ...) TO ...` the ORDER BY clause
            // may not be compatible with Parquet sorting columns (e.g. ordering on `random()`).
            // So if we cannot create a Parquet sorting column from the ordering requirement,
            // we skip setting sorting columns on the Parquet sink.
            lex_ordering_to_sorting_columns(
                &ordering,
                conf.output_schema(),
                &writer_schema,
            )
            .ok()
            .filter(|columns| !columns.is_empty())
        } else {
            None
        };

        let sink = Arc::new(
            ParquetSink::new(conf, self.options.clone())
                .with_sorting_columns(sorting_columns)
                // Nothing on this path reads `ParquetSink::written`, and keeping
                // every file's metadata would grow memory with the number of
                // files a statement writes.
                .with_retain_written_metadata(false),
        );

        Ok(Arc::new(DataSinkExec::new(input, sink, order_requirements)) as _)
    }

    fn file_source(&self, table_schema: TableSchema) -> Arc<dyn FileSource> {
        Arc::new(
            ParquetSource::new(table_schema)
                .with_table_parquet_options(self.options.clone()),
        )
    }
}

#[cfg(feature = "parquet_encryption")]
impl ParquetFormat {
    fn set_source_encryption_factory(
        &self,
        source: ParquetSource,
        state: &dyn Session,
    ) -> Result<ParquetSource> {
        if let Some(encryption_factory_id) = &self.options.crypto.factory_id {
            Ok(source.with_encryption_factory(
                state
                    .runtime_env()
                    .parquet_encryption_factory(encryption_factory_id)?,
            ))
        } else {
            Ok(source)
        }
    }
}

#[cfg(not(feature = "parquet_encryption"))]
impl ParquetFormat {
    fn set_source_encryption_factory(
        &self,
        source: ParquetSource,
        _state: &dyn Session,
    ) -> Result<ParquetSource> {
        if let Some(encryption_factory_id) = &self.options.crypto.factory_id {
            Err(DataFusionError::Configuration(format!(
                "Parquet encryption factory id is set to '{encryption_factory_id}' but the parquet_encryption feature is disabled"
            )))
        } else {
            Ok(source)
        }
    }
}

/// [`MetadataFetch`] adapter for reading bytes from an [`ObjectStore`]
pub struct ObjectStoreFetch<'a> {
    store: &'a dyn ObjectStore,
    meta: &'a ObjectMeta,
}

impl<'a> ObjectStoreFetch<'a> {
    pub fn new(store: &'a dyn ObjectStore, meta: &'a ObjectMeta) -> Self {
        Self { store, meta }
    }
}

impl MetadataFetch for ObjectStoreFetch<'_> {
    fn fetch(&mut self, range: Range<u64>) -> BoxFuture<'_, Result<Bytes, ParquetError>> {
        async {
            self.store
                .get_range(&self.meta.location, range)
                .await
                .map_err(ParquetError::from)
        }
        .boxed()
    }
}

#[cfg(feature = "proto")]
use datafusion_proto_models::protobuf::{self, parquet_column_options, parquet_options};

/// Encode a [`ParquetFormatFactory`]'s options as their protobuf form.
///
/// The reverse direction is `TryFrom<&protobuf::TableParquetOptions> for
/// TableParquetOptions` in `datafusion-proto-models`: `TableParquetOptions` is
/// a `datafusion-common` type, so that half cannot live here.
#[cfg(feature = "proto")]
impl From<&ParquetFormatFactory> for protobuf::TableParquetOptions {
    fn from(factory: &ParquetFormatFactory) -> Self {
        let global_options = if let Some(ref options) = factory.options {
            options.clone()
        } else {
            return protobuf::TableParquetOptions::default();
        };

        let column_specific_options = global_options.column_specific_options;
        protobuf::TableParquetOptions {
        global: Some(protobuf::ParquetOptions {
            enable_page_index: global_options.global.enable_page_index,
            pruning: global_options.global.pruning,
            skip_metadata: global_options.global.skip_metadata,
            metadata_size_hint_opt: global_options.global.metadata_size_hint.map(|size| {
                parquet_options::MetadataSizeHintOpt::MetadataSizeHint(size as u64)
            }),
            pushdown_filters: global_options.global.pushdown_filters,
            reorder_filters: global_options.global.reorder_filters,
            force_filter_selections: global_options.global.force_filter_selections,
            enable_exact_reverse_scan: global_options.global.enable_exact_reverse_scan,
            data_pagesize_limit: global_options.global.data_pagesize_limit as u64,
            write_batch_size: global_options.global.write_batch_size as u64,
            writer_version: global_options.global.writer_version.to_string(),
            compression_opt: global_options.global.compression.map(|compression| {
                parquet_options::CompressionOpt::Compression(compression.to_string())
            }),
            enable_rle_to_dictionary: global_options.global.enable_rle_to_dictionary,
            dictionary_read_max_distinct_values: global_options
                .global
                .dictionary_read_max_distinct_values
                .map(|max_distinct_values| max_distinct_values as u64),
            dictionary_enabled_opt: global_options.global.dictionary_enabled.map(|enabled| {
                parquet_options::DictionaryEnabledOpt::DictionaryEnabled(enabled)
            }),
            dictionary_page_size_limit: global_options.global.dictionary_page_size_limit as u64,
            statistics_enabled_opt: global_options.global.statistics_enabled.map(|enabled| {
                parquet_options::StatisticsEnabledOpt::StatisticsEnabled(enabled.to_string())
            }),
            max_row_group_size: global_options.global.max_row_group_size as u64,
            max_in_list_size: global_options.global.max_in_list_size as u64,
            row_group_range_assignment: global_options.global.row_group_range_assignment.to_string(),
            created_by: global_options.global.created_by.clone(),
            column_index_truncate_length_opt: global_options.global.column_index_truncate_length.map(|length| {
                parquet_options::ColumnIndexTruncateLengthOpt::ColumnIndexTruncateLength(length as u64)
            }),
            statistics_truncate_length_opt: global_options.global.statistics_truncate_length.map(|length| {
                parquet_options::StatisticsTruncateLengthOpt::StatisticsTruncateLength(length as u64)
            }),
            data_page_row_count_limit: global_options.global.data_page_row_count_limit as u64,
            encoding_opt: global_options.global.encoding.map(|encoding| {
                parquet_options::EncodingOpt::Encoding(encoding.to_string())
            }),
            bloom_filter_on_read: global_options.global.bloom_filter_on_read,
            bloom_filter_on_write: global_options.global.bloom_filter_on_write,
            bloom_filter_fpp_opt: global_options.global.bloom_filter_fpp.map(|fpp| {
                parquet_options::BloomFilterFppOpt::BloomFilterFpp(fpp)
            }),
            bloom_filter_ndv_opt: global_options.global.bloom_filter_ndv.map(|ndv| {
                parquet_options::BloomFilterNdvOpt::BloomFilterNdv(ndv)
            }),
            allow_single_file_parallelism: global_options.global.allow_single_file_parallelism,
            maximum_parallel_row_group_writers: global_options.global.maximum_parallel_row_group_writers as u64,
            maximum_buffered_record_batches_per_stream: global_options.global.maximum_buffered_record_batches_per_stream as u64,
            schema_force_view_types: global_options.global.schema_force_view_types,
            binary_as_string: global_options.global.binary_as_string,
            skip_arrow_metadata: global_options.global.skip_arrow_metadata,
            write_row_group_number_distinct_values: global_options
                .global
                .write_row_group_number_distinct_values,
            coerce_int96_opt: global_options.global.coerce_int96.map(|time_unit| {
                parquet_options::CoerceInt96Opt::CoerceInt96(time_unit.to_string())
            }),
            coerce_int96_tz_opt: global_options.global.coerce_int96_tz.map(|tz| {
                parquet_options::CoerceInt96TzOpt::CoerceInt96Tz(tz.to_string())
            }),
            max_predicate_cache_size_opt: global_options.global.max_predicate_cache_size.map(|size| {
                parquet_options::MaxPredicateCacheSizeOpt::MaxPredicateCacheSize(size as u64)
            }),
            max_row_group_bytes_opt: global_options.global.max_row_group_bytes.map(|size| {
                parquet_options::MaxRowGroupBytesOpt::MaxRowGroupBytes(size.get() as u64)
            }),
            content_defined_chunking: Some(protobuf::ParquetCdcOptions {
                enabled: global_options.global.content_defined_chunking.enabled,
                min_chunk_size: global_options.global.content_defined_chunking.min_chunk_size as u64,
                max_chunk_size: global_options.global.content_defined_chunking.max_chunk_size as u64,
                norm_level: global_options.global.content_defined_chunking.norm_level,
            }),
        }),
        column_specific_options: column_specific_options.into_iter().map(|(column_name, options)| {
            protobuf::ParquetColumnSpecificOptions {
                column_name,
                options: Some(protobuf::ParquetColumnOptions {
                    bloom_filter_enabled_opt: options.bloom_filter_enabled.map(|enabled| {
                        parquet_column_options::BloomFilterEnabledOpt::BloomFilterEnabled(enabled)
                    }),
                    encoding_opt: options.encoding.map(|encoding| {
                        parquet_column_options::EncodingOpt::Encoding(encoding)
                    }),
                    dictionary_enabled_opt: options.dictionary_enabled.map(|enabled| {
                        parquet_column_options::DictionaryEnabledOpt::DictionaryEnabled(enabled)
                    }),
                    compression_opt: options.compression.map(|compression| {
                        parquet_column_options::CompressionOpt::Compression(compression)
                    }),
                    statistics_enabled_opt: options.statistics_enabled.map(|enabled| {
                        parquet_column_options::StatisticsEnabledOpt::StatisticsEnabled(enabled)
                    }),
                    bloom_filter_fpp_opt: options.bloom_filter_fpp.map(|fpp| {
                        parquet_column_options::BloomFilterFppOpt::BloomFilterFpp(fpp)
                    }),
                    bloom_filter_ndv_opt: options.bloom_filter_ndv.map(|ndv| {
                        parquet_column_options::BloomFilterNdvOpt::BloomFilterNdv(ndv)
                    }),
                })
            }
        }).collect(),
        key_value_metadata: global_options.key_value_metadata
            .iter()
            .filter_map(|(key, value)| {
                value.as_ref().map(|v| (key.clone(), v.clone()))
            })
            .collect(),
    }
    }
}

#[cfg(test)]
mod dictionary_page_planning_tests {
    use super::*;

    use std::any::Any;
    use std::fmt::{self, Display, Formatter};
    use std::ops::Range;
    use std::sync::Mutex;

    use arrow::array::{ArrayRef, StringArray};
    use arrow::datatypes::Field;
    use arrow::record_batch::RecordBatch;
    use async_trait::async_trait;
    use datafusion_common::config::TableOptions;
    use datafusion_common::stats::{
        MIN_DICTIONARY_AGGREGATE_VALUE_BYTES, Precision, UTF8_VIEW_SLOT_BYTES,
    };
    use datafusion_common::{Column, DFSchema, PhysicalColumnStatistics};
    use datafusion_datasource::PartitionedFile;
    use datafusion_datasource::file_groups::FileGroup;
    use datafusion_execution::TaskContext;
    use datafusion_execution::config::SessionConfig;
    use datafusion_execution::object_store::ObjectStoreUrl;
    use datafusion_execution::runtime_env::RuntimeEnv;
    use datafusion_expr::execution_props::ExecutionProps;
    use datafusion_expr::registry::ExtensionTypeRegistryRef;
    use datafusion_expr::{
        AggregateUDF, Expr, HigherOrderUDF, LogicalPlan, ScalarUDF, WindowUDF,
    };
    use datafusion_physical_expr::PhysicalExpr;
    use datafusion_session::{CatalogProviderList, EmptyCatalogProviderList, Session};
    use futures::stream::BoxStream;
    use object_store::memory::InMemory;
    use object_store::{
        CopyOptions, GetOptions, GetRange, GetResult, ListResult, MultipartUpload,
        ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult,
    };
    use parquet::arrow::ArrowWriter;
    use parquet::file::properties::WriterProperties;

    #[derive(Debug)]
    struct RecordingStore {
        inner: InMemory,
        ranges: Mutex<Vec<(Path, Range<u64>)>>,
    }

    impl RecordingStore {
        fn new() -> Self {
            Self {
                inner: InMemory::new(),
                ranges: Mutex::new(vec![]),
            }
        }

        fn take_ranges(&self) -> Vec<(Path, Range<u64>)> {
            std::mem::take(&mut *self.ranges.lock().unwrap())
        }
    }

    impl Display for RecordingStore {
        fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
            write!(f, "RecordingStore")
        }
    }

    #[async_trait]
    impl ObjectStore for RecordingStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            if let Some(GetRange::Bounded(range)) = &options.range {
                self.ranges
                    .lock()
                    .unwrap()
                    .push((location.clone(), range.clone()));
            }
            self.inner.get_opts(location, options).await
        }

        async fn get_ranges(
            &self,
            location: &Path,
            ranges: &[Range<u64>],
        ) -> object_store::Result<Vec<Bytes>> {
            self.ranges.lock().unwrap().extend(
                ranges
                    .iter()
                    .cloned()
                    .map(|range| (location.clone(), range)),
            );
            self.inner.get_ranges(location, ranges).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<Path>>,
        ) -> BoxStream<'static, object_store::Result<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    struct MockSession {
        config: SessionConfig,
        runtime_env: Arc<RuntimeEnv>,
    }

    #[async_trait]
    impl Session for MockSession {
        fn session_id(&self) -> &str {
            "dictionary-page-planning-test"
        }

        fn config(&self) -> &SessionConfig {
            &self.config
        }

        fn catalog_list(&self) -> Arc<dyn CatalogProviderList> {
            Arc::new(EmptyCatalogProviderList)
        }

        async fn create_physical_plan(
            &self,
            _logical_plan: &LogicalPlan,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            unimplemented!()
        }

        fn create_physical_expr(
            &self,
            _expr: Expr,
            _df_schema: &DFSchema,
        ) -> Result<Arc<dyn PhysicalExpr>> {
            unimplemented!()
        }

        fn scalar_functions(&self) -> &HashMap<String, Arc<ScalarUDF>> {
            unimplemented!()
        }

        fn higher_order_functions(&self) -> &HashMap<String, Arc<HigherOrderUDF>> {
            unimplemented!()
        }

        fn aggregate_functions(&self) -> &HashMap<String, Arc<AggregateUDF>> {
            unimplemented!()
        }

        fn window_functions(&self) -> &HashMap<String, Arc<WindowUDF>> {
            unimplemented!()
        }

        fn extension_type_registry(&self) -> &ExtensionTypeRegistryRef {
            unimplemented!()
        }

        fn runtime_env(&self) -> &Arc<RuntimeEnv> {
            &self.runtime_env
        }

        fn execution_props(&self) -> &ExecutionProps {
            unimplemented!()
        }

        fn as_any(&self) -> &dyn Any {
            self
        }

        fn table_options(&self) -> &TableOptions {
            unimplemented!()
        }

        fn table_options_mut(&mut self) -> &mut TableOptions {
            unimplemented!()
        }

        fn task_ctx(&self) -> Arc<TaskContext> {
            unimplemented!()
        }
    }

    fn schema(column_count: usize) -> SchemaRef {
        Arc::new(Schema::new(
            (0..column_count)
                .map(|index| Field::new(format!("c{index}"), DataType::Utf8View, false))
                .collect::<Vec<_>>(),
        ))
    }

    fn fallback_statistics(
        column_count: usize,
        rows: usize,
    ) -> Arc<PhysicalFileStatistics> {
        Arc::new(PhysicalFileStatistics {
            num_rows: Some(rows),
            column_statistics: (0..column_count)
                .map(|index| {
                    (
                        index,
                        PhysicalColumnStatistics {
                            dictionary_distinct_count_upper_bound: Some(rows),
                            dictionary_distinct_count_source: Some(
                                DictionaryDistinctCountSource::RowCountFallback,
                            ),
                            native_dictionary_value_type: Some(DataType::Utf8),
                            min_row_group_value_bytes_per_row: Some(16),
                            min_row_group_value_bytes_per_encoded_byte: Some(
                                MIN_DICTIONARY_VALUE_BYTES_PER_ENCODED_BYTE,
                            ),
                        },
                    )
                })
                .collect(),
        })
    }

    fn config(
        store_url: ObjectStoreUrl,
        file_schema: SchemaRef,
        files: Vec<PartitionedFile>,
    ) -> FileScanConfig {
        let source = Arc::new(ParquetSource::new(file_schema));
        FileScanConfigBuilder::new(store_url, source)
            .with_file_group(FileGroup::new(files))
            .build()
    }

    fn config_with_scan_rows(
        store_url: ObjectStoreUrl,
        file_schema: SchemaRef,
        files: Vec<PartitionedFile>,
        num_rows: Precision<usize>,
    ) -> FileScanConfig {
        let statistics =
            Statistics::new_unknown(file_schema.as_ref()).with_num_rows(num_rows);
        let source = Arc::new(ParquetSource::new(file_schema));
        FileScanConfigBuilder::new(store_url, source)
            .with_file_group(FileGroup::new(files))
            .with_statistics(statistics)
            .build()
    }

    fn statistics_with_dictionary_bound(
        rows: usize,
        upper_bound: usize,
        source: DictionaryDistinctCountSource,
    ) -> Arc<PhysicalFileStatistics> {
        let mut statistics = fallback_statistics(1, rows);
        let column = &mut Arc::make_mut(&mut statistics).column_statistics[0].1;
        column.dictionary_distinct_count_upper_bound = Some(upper_bound);
        column.dictionary_distinct_count_source = Some(source);
        statistics
    }

    fn file_with_statistics(
        path: &str,
        statistics: Arc<PhysicalFileStatistics>,
    ) -> PartitionedFile {
        let mut file = PartitionedFile::new(path, 100);
        file.extensions.insert_arc(statistics);
        file
    }

    fn requests(
        kind: fn(Arc<Column>) -> StatisticsRequest,
        count: usize,
    ) -> Vec<StatisticsRequest> {
        (0..count)
            .map(|index| kind(Arc::new(Column::new_unqualified(format!("c{index}")))))
            .collect()
    }

    fn dictionary_file(column_count: usize) -> Bytes {
        let native_schema = Arc::new(Schema::new(
            (0..column_count)
                .map(|index| Field::new(format!("c{index}"), DataType::Utf8, false))
                .collect::<Vec<_>>(),
        ));
        let columns: Vec<ArrayRef> = (0..column_count)
            .map(|index| {
                Arc::new(StringArray::from(vec![
                    format!("value-{index}-a"),
                    format!("value-{index}-b"),
                    format!("value-{index}-a"),
                ])) as ArrayRef
            })
            .collect();
        let batch = RecordBatch::try_new(Arc::clone(&native_schema), columns).unwrap();
        let mut data = vec![];
        let mut writer = ArrowWriter::try_new(
            &mut data,
            native_schema,
            Some(
                WriterProperties::builder()
                    .set_dictionary_enabled(true)
                    .build(),
            ),
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        Bytes::from(data)
    }

    fn dictionary_file_with_row_groups(
        column_count: usize,
        row_group_count: usize,
    ) -> Bytes {
        let native_schema = Arc::new(Schema::new(
            (0..column_count)
                .map(|index| Field::new(format!("c{index}"), DataType::Utf8, false))
                .collect::<Vec<_>>(),
        ));
        let columns: Vec<ArrayRef> = (0..column_count)
            .map(|index| {
                Arc::new(StringArray::from_iter_values(
                    (0..row_group_count * 3)
                        .map(|row| format!("value-{index}-{}", row % 2)),
                )) as ArrayRef
            })
            .collect();
        let batch = RecordBatch::try_new(Arc::clone(&native_schema), columns).unwrap();
        let mut data = vec![];
        let mut writer = ArrowWriter::try_new(
            &mut data,
            native_schema,
            Some(
                WriterProperties::builder()
                    .set_dictionary_enabled(true)
                    .set_max_row_group_row_count(Some(3))
                    .build(),
            ),
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        Bytes::from(data)
    }

    fn session(store_url: &ObjectStoreUrl, store: Arc<RecordingStore>) -> MockSession {
        let runtime_env = Arc::new(RuntimeEnv::default());
        runtime_env.register_object_store(store_url.as_ref(), store);
        MockSession {
            config: SessionConfig::new(),
            runtime_env,
        }
    }

    #[test]
    fn dictionary_refinement_strict_fast_path_is_reject_only() {
        const ROWS: usize = 10_000_000;
        let store_url =
            ObjectStoreUrl::parse("memory://dictionary-strict-fast-path").unwrap();
        let conf = |files| {
            config_with_scan_rows(
                store_url.clone(),
                schema(1),
                files,
                Precision::Exact(ROWS),
            )
        };
        let strict = |path: &str, source, bound| {
            file_with_statistics(
                path,
                statistics_with_dictionary_bound(ROWS, bound, source),
            )
        };

        assert!(ParquetFormat::dictionary_page_refinement_is_already_strict(
            &conf(vec![strict(
                "footer.parquet",
                DictionaryDistinctCountSource::Footer,
                1_000,
            )]),
            &[0],
        ));
        assert!(ParquetFormat::dictionary_page_refinement_is_already_strict(
            &conf(vec![
                strict(
                    "split.parquet",
                    DictionaryDistinctCountSource::DictionaryPage,
                    1_000,
                ),
                strict(
                    "split.parquet",
                    DictionaryDistinctCountSource::Footer,
                    2_000,
                ),
            ]),
            &[0],
        ));
        assert!(
            !ParquetFormat::dictionary_page_refinement_is_already_strict(
                &conf(vec![file_with_statistics(
                    "fallback.parquet",
                    fallback_statistics(1, ROWS),
                )]),
                &[0],
            )
        );

        let mut missing_bound = statistics_with_dictionary_bound(
            ROWS,
            1_000,
            DictionaryDistinctCountSource::Footer,
        );
        Arc::make_mut(&mut missing_bound).column_statistics[0]
            .1
            .dictionary_distinct_count_upper_bound = None;
        assert!(
            !ParquetFormat::dictionary_page_refinement_is_already_strict(
                &conf(vec![file_with_statistics(
                    "missing-bound.parquet",
                    missing_bound,
                )]),
                &[0],
            )
        );

        let mut missing_rows = statistics_with_dictionary_bound(
            ROWS,
            1_000,
            DictionaryDistinctCountSource::Footer,
        );
        Arc::make_mut(&mut missing_rows).num_rows = None;
        assert!(
            !ParquetFormat::dictionary_page_refinement_is_already_strict(
                &conf(vec![file_with_statistics(
                    "missing-rows.parquet",
                    missing_rows,
                )]),
                &[0],
            )
        );
    }

    #[tokio::test]
    async fn byte_size_request_skips_dictionary_header_io() {
        let store_url = ObjectStoreUrl::parse("memory://dictionary-byte-size").unwrap();
        let store = Arc::new(RecordingStore::new());
        let session = session(&store_url, Arc::clone(&store));
        let rows = MIN_DICTIONARY_AGGREGATE_VALUE_BYTES / UTF8_VIEW_SLOT_BYTES;
        let mut file = PartitionedFile::new("missing.parquet", 100);
        file.extensions.insert_arc(fallback_statistics(1, rows));
        let mut conf = config(store_url, schema(1), vec![file]);

        ParquetFormat::default()
            .enrich_dictionary_page_ndv_for_scan(
                &session,
                &mut conf,
                &requests(StatisticsRequest::ByteSize, 1),
            )
            .await;

        assert!(store.take_ranges().is_empty());
    }

    #[tokio::test]
    async fn sub_threshold_scan_refines_requested_dictionary_header() {
        let store_url =
            ObjectStoreUrl::parse("memory://dictionary-sub-threshold").unwrap();
        let store = Arc::new(RecordingStore::new());
        let session = session(&store_url, Arc::clone(&store));
        let path = Path::from("data.parquet");
        store
            .put(&path, PutPayload::from(dictionary_file(1)))
            .await
            .unwrap();
        let object_meta = store.head(&path).await.unwrap();
        let cache = session
            .runtime_env()
            .cache_manager
            .get_file_metadata_cache();
        DFParquetMetadata::new(store.as_ref(), &object_meta)
            .with_file_metadata_cache(Some(cache))
            .fetch_metadata()
            .await
            .unwrap();
        store.take_ranges();

        let mut file = PartitionedFile::new_from_meta(object_meta);
        file.extensions.insert_arc(fallback_statistics(1, 3));
        let mut conf = config(store_url, schema(1), vec![file]);

        ParquetFormat::default()
            .enrich_dictionary_page_ndv_for_scan(
                &session,
                &mut conf,
                &requests(StatisticsRequest::DistinctCount, 1),
            )
            .await;

        assert_eq!(store.take_ranges().len(), 1);
        let statistics = conf.file_groups[0][0]
            .extension::<PhysicalFileStatistics>()
            .unwrap()
            .column(0)
            .unwrap();
        assert_eq!(
            statistics.dictionary_distinct_count_source,
            Some(DictionaryDistinctCountSource::DictionaryPage)
        );
        assert_eq!(statistics.dictionary_distinct_count_upper_bound, Some(2));
    }

    #[tokio::test]
    async fn strict_footer_bound_does_not_block_fallback_refinement() {
        let store_url = ObjectStoreUrl::parse("memory://dictionary-known-bound").unwrap();
        let store = Arc::new(RecordingStore::new());
        let session = session(&store_url, Arc::clone(&store));
        let cache = session
            .runtime_env()
            .cache_manager
            .get_file_metadata_cache();
        let bytes = dictionary_file(1);
        let mut files = vec![];
        for (name, source) in [
            ("footer.parquet", DictionaryDistinctCountSource::Footer),
            (
                "fallback.parquet",
                DictionaryDistinctCountSource::RowCountFallback,
            ),
        ] {
            let path = Path::from(name);
            store
                .put(&path, PutPayload::from(bytes.clone()))
                .await
                .unwrap();
            let object_meta = store.head(&path).await.unwrap();
            DFParquetMetadata::new(store.as_ref(), &object_meta)
                .with_file_metadata_cache(Some(Arc::clone(&cache)))
                .fetch_metadata()
                .await
                .unwrap();

            let mut statistics = fallback_statistics(1, 3);
            let column = &mut Arc::make_mut(&mut statistics).column_statistics[0].1;
            column.dictionary_distinct_count_upper_bound = Some(2);
            column.dictionary_distinct_count_source = Some(source);
            let mut file = PartitionedFile::new_from_meta(object_meta);
            file.extensions.insert_arc(statistics);
            files.push(file);
        }
        store.take_ranges();
        let mut conf = config(store_url, schema(1), files);

        ParquetFormat::default()
            .enrich_dictionary_page_ndv_for_scan(
                &session,
                &mut conf,
                &requests(StatisticsRequest::DistinctCount, 1),
            )
            .await;

        let ranges = store.take_ranges();
        assert_eq!(ranges.len(), 1);
        assert_eq!(ranges[0].0, Path::from("fallback.parquet"));
        let mut files = conf.file_groups.iter().flat_map(|group| group.iter());
        assert_eq!(
            files
                .next()
                .unwrap()
                .extension::<PhysicalFileStatistics>()
                .unwrap()
                .column(0)
                .unwrap()
                .dictionary_distinct_count_source,
            Some(DictionaryDistinctCountSource::Footer)
        );
        assert_eq!(
            files
                .next()
                .unwrap()
                .extension::<PhysicalFileStatistics>()
                .unwrap()
                .column(0)
                .unwrap()
                .dictionary_distinct_count_source,
            Some(DictionaryDistinctCountSource::DictionaryPage)
        );
    }

    #[tokio::test]
    async fn empty_file_is_neutral_for_header_refinement() {
        let store_url = ObjectStoreUrl::parse("memory://dictionary-empty-file").unwrap();
        let store = Arc::new(RecordingStore::new());
        let session = session(&store_url, Arc::clone(&store));
        let bytes = dictionary_file(1);
        let path = Path::from("nonempty.parquet");
        store.put(&path, PutPayload::from(bytes)).await.unwrap();
        let object_meta = store.head(&path).await.unwrap();
        let cache = session
            .runtime_env()
            .cache_manager
            .get_file_metadata_cache();
        DFParquetMetadata::new(store.as_ref(), &object_meta)
            .with_file_metadata_cache(Some(cache))
            .fetch_metadata()
            .await
            .unwrap();
        store.take_ranges();

        let mut empty = PartitionedFile::new("empty.parquet", 100);
        empty
            .extensions
            .insert_arc(Arc::new(PhysicalFileStatistics {
                num_rows: Some(0),
                column_statistics: vec![(
                    0,
                    PhysicalColumnStatistics {
                        native_dictionary_value_type: Some(DataType::Utf8),
                        ..Default::default()
                    },
                )],
            }));
        let rows = MIN_DICTIONARY_AGGREGATE_VALUE_BYTES / UTF8_VIEW_SLOT_BYTES;
        let mut nonempty = PartitionedFile::new_from_meta(object_meta);
        nonempty.extensions.insert_arc(fallback_statistics(1, rows));
        let mut conf = config(store_url, schema(1), vec![empty, nonempty]);

        ParquetFormat::default()
            .enrich_dictionary_page_ndv_for_scan(
                &session,
                &mut conf,
                &requests(StatisticsRequest::DistinctCount, 1),
            )
            .await;

        assert_eq!(store.take_ranges().len(), 1);
        let mut files = conf.file_groups.iter().flat_map(|group| group.iter());
        assert_eq!(
            files
                .next()
                .unwrap()
                .extension::<PhysicalFileStatistics>()
                .unwrap()
                .num_rows,
            Some(0)
        );
        assert_eq!(
            files
                .next()
                .unwrap()
                .extension::<PhysicalFileStatistics>()
                .unwrap()
                .column(0)
                .unwrap()
                .dictionary_distinct_count_source,
            Some(DictionaryDistinctCountSource::DictionaryPage)
        );
    }

    #[tokio::test]
    async fn multi_key_header_refinement_skips_ineligible_key() {
        let store_url = ObjectStoreUrl::parse("memory://dictionary-atomic").unwrap();
        let store = Arc::new(RecordingStore::new());
        let session = session(&store_url, Arc::clone(&store));
        let bytes = dictionary_file(2);
        let path = Path::from("data.parquet");
        store.put(&path, PutPayload::from(bytes)).await.unwrap();
        let object_meta = store.head(&path).await.unwrap();
        let cache = session
            .runtime_env()
            .cache_manager
            .get_file_metadata_cache();
        DFParquetMetadata::new(store.as_ref(), &object_meta)
            .with_file_metadata_cache(Some(cache))
            .fetch_metadata()
            .await
            .unwrap();
        store.take_ranges();

        let rows = MIN_DICTIONARY_AGGREGATE_VALUE_BYTES / UTF8_VIEW_SLOT_BYTES;
        let mut statistics = fallback_statistics(2, rows);
        Arc::make_mut(&mut statistics).column_statistics[1]
            .1
            .min_row_group_value_bytes_per_encoded_byte =
            Some(MIN_DICTIONARY_VALUE_BYTES_PER_ENCODED_BYTE.saturating_sub(1));
        let mut file = PartitionedFile::new_from_meta(object_meta);
        file.extensions.insert_arc(Arc::clone(&statistics));
        let mut conf = config(store_url, schema(2), vec![file]);

        ParquetFormat::default()
            .enrich_dictionary_page_ndv_for_scan(
                &session,
                &mut conf,
                &requests(StatisticsRequest::DistinctCount, 2),
            )
            .await;

        assert_eq!(store.take_ranges().len(), 1);
        let actual = conf.file_groups[0]
            .iter()
            .next()
            .unwrap()
            .extension::<PhysicalFileStatistics>()
            .unwrap();
        assert_eq!(
            actual.column(0).unwrap().dictionary_distinct_count_source,
            Some(DictionaryDistinctCountSource::DictionaryPage)
        );
        assert_eq!(
            actual.column(1).unwrap().dictionary_distinct_count_source,
            Some(DictionaryDistinctCountSource::RowCountFallback)
        );
    }

    #[tokio::test]
    async fn multi_key_header_refinement_updates_every_key() {
        let store_url =
            ObjectStoreUrl::parse("memory://dictionary-atomic-success").unwrap();
        let store = Arc::new(RecordingStore::new());
        let session = session(&store_url, Arc::clone(&store));
        let bytes = dictionary_file(2);
        let path = Path::from("data.parquet");
        store.put(&path, PutPayload::from(bytes)).await.unwrap();
        let object_meta = store.head(&path).await.unwrap();
        let cache = session
            .runtime_env()
            .cache_manager
            .get_file_metadata_cache();
        DFParquetMetadata::new(store.as_ref(), &object_meta)
            .with_file_metadata_cache(Some(cache))
            .fetch_metadata()
            .await
            .unwrap();
        store.take_ranges();

        let rows = MIN_DICTIONARY_AGGREGATE_VALUE_BYTES / UTF8_VIEW_SLOT_BYTES;
        let mut file = PartitionedFile::new_from_meta(object_meta);
        file.extensions.insert_arc(fallback_statistics(2, rows));
        let mut conf = config(store_url, schema(2), vec![file]);

        ParquetFormat::default()
            .enrich_dictionary_page_ndv_for_scan(
                &session,
                &mut conf,
                &requests(StatisticsRequest::DistinctCount, 2),
            )
            .await;

        assert_eq!(store.take_ranges().len(), 2);
        let statistics = conf.file_groups[0]
            .iter()
            .next()
            .unwrap()
            .extension::<PhysicalFileStatistics>()
            .unwrap();
        for index in 0..2 {
            assert_eq!(
                statistics
                    .column(index)
                    .unwrap()
                    .dictionary_distinct_count_source,
                Some(DictionaryDistinctCountSource::DictionaryPage)
            );
        }
    }

    #[tokio::test]
    async fn fixed_key_after_exhausted_budget_preserves_atomic_refinement() {
        const FILE_COUNT: usize = MAX_DICTIONARY_PAGE_HEADER_REQUESTS_PER_SCAN;

        for fixed_index in 0..2 {
            let store_url = ObjectStoreUrl::parse(format!(
                "memory://dictionary-fixed-order-{fixed_index}"
            ))
            .unwrap();
            let store = Arc::new(RecordingStore::new());
            let session = session(&store_url, Arc::clone(&store));
            let bytes = dictionary_file(2);
            let cache = session
                .runtime_env()
                .cache_manager
                .get_file_metadata_cache();
            let rows_per_file = MIN_DICTIONARY_AGGREGATE_VALUE_BYTES
                .div_ceil(UTF8_VIEW_SLOT_BYTES * FILE_COUNT);
            let mut statistics = fallback_statistics(2, rows_per_file);
            let fixed =
                &mut Arc::make_mut(&mut statistics).column_statistics[fixed_index].1;
            fixed.dictionary_distinct_count_upper_bound = Some(1);
            fixed.dictionary_distinct_count_source =
                Some(DictionaryDistinctCountSource::Footer);

            let mut files = vec![];
            for file_index in 0..FILE_COUNT {
                let path = Path::from(format!("file-{file_index}.parquet"));
                store
                    .put(&path, PutPayload::from(bytes.clone()))
                    .await
                    .unwrap();
                let object_meta = store.head(&path).await.unwrap();
                DFParquetMetadata::new(store.as_ref(), &object_meta)
                    .with_file_metadata_cache(Some(Arc::clone(&cache)))
                    .fetch_metadata()
                    .await
                    .unwrap();
                let mut file = PartitionedFile::new_from_meta(object_meta);
                file.extensions.insert_arc(Arc::clone(&statistics));
                files.push(file);
            }
            store.take_ranges();
            let mut conf = config(store_url, schema(2), files);

            ParquetFormat::default()
                .enrich_dictionary_page_ndv_for_scan(
                    &session,
                    &mut conf,
                    &requests(StatisticsRequest::DistinctCount, 2),
                )
                .await;

            assert_eq!(store.take_ranges().len(), FILE_COUNT);
            for file in conf.file_groups.iter().flat_map(|group| group.iter()) {
                let actual = file.extension::<PhysicalFileStatistics>().unwrap();
                assert_eq!(
                    actual
                        .column(fixed_index)
                        .unwrap()
                        .dictionary_distinct_count_source,
                    Some(DictionaryDistinctCountSource::Footer)
                );
                assert_eq!(
                    actual
                        .column(1 - fixed_index)
                        .unwrap()
                        .dictionary_distinct_count_source,
                    Some(DictionaryDistinctCountSource::DictionaryPage)
                );
            }
        }
    }

    #[tokio::test]
    async fn over_budget_multi_key_refinement_uses_complete_columns() {
        const FILE_COUNT: usize = 8;
        const COLUMN_COUNT: usize = 3;

        let store_url = ObjectStoreUrl::parse("memory://dictionary-budget").unwrap();
        let store = Arc::new(RecordingStore::new());
        let session = session(&store_url, Arc::clone(&store));
        let bytes = dictionary_file(COLUMN_COUNT);
        let cache = session
            .runtime_env()
            .cache_manager
            .get_file_metadata_cache();
        let rows = MIN_DICTIONARY_AGGREGATE_VALUE_BYTES / UTF8_VIEW_SLOT_BYTES;
        let base_statistics = fallback_statistics(COLUMN_COUNT, rows);
        let mut files = vec![];
        for index in 0..FILE_COUNT {
            let path = Path::from(format!("file-{index}.parquet"));
            store
                .put(&path, PutPayload::from(bytes.clone()))
                .await
                .unwrap();
            let object_meta = store.head(&path).await.unwrap();
            DFParquetMetadata::new(store.as_ref(), &object_meta)
                .with_file_metadata_cache(Some(Arc::clone(&cache)))
                .fetch_metadata()
                .await
                .unwrap();
            let mut file = PartitionedFile::new_from_meta(object_meta);
            file.extensions.insert_arc(Arc::clone(&base_statistics));
            files.push(file);
        }
        store.take_ranges();
        let mut conf = config(store_url, schema(COLUMN_COUNT), files);

        ParquetFormat::default()
            .enrich_dictionary_page_ndv_for_scan(
                &session,
                &mut conf,
                &requests(StatisticsRequest::DistinctCount, COLUMN_COUNT),
            )
            .await;

        assert_eq!(
            store.take_ranges().len(),
            MAX_DICTIONARY_PAGE_HEADER_REQUESTS_PER_SCAN
        );
        for file in conf.file_groups.iter().flat_map(|group| group.iter()) {
            let statistics = file.extension::<PhysicalFileStatistics>().unwrap();
            for index in 0..COLUMN_COUNT {
                assert_eq!(
                    statistics
                        .column(index)
                        .unwrap()
                        .dictionary_distinct_count_source,
                    Some(if index < 2 {
                        DictionaryDistinctCountSource::DictionaryPage
                    } else {
                        DictionaryDistinctCountSource::RowCountFallback
                    })
                );
            }
        }
        assert!(base_statistics.column_statistics.iter().all(|(_, column)| {
            column.dictionary_distinct_count_source
                == Some(DictionaryDistinctCountSource::RowCountFallback)
        }));
    }

    #[tokio::test]
    async fn failed_column_candidate_rolls_back_header_budget() {
        let store_url =
            ObjectStoreUrl::parse("memory://dictionary-budget-rollback").unwrap();
        let store = Arc::new(RecordingStore::new());
        let session = session(&store_url, Arc::clone(&store));
        let cache = session
            .runtime_env()
            .cache_manager
            .get_file_metadata_cache();
        let mut files = vec![];
        for (name, row_group_count) in [("a.parquet", 9), ("b.parquet", 8)] {
            let path = Path::from(name);
            store
                .put(
                    &path,
                    PutPayload::from(dictionary_file_with_row_groups(2, row_group_count)),
                )
                .await
                .unwrap();
            let object_meta = store.head(&path).await.unwrap();
            DFParquetMetadata::new(store.as_ref(), &object_meta)
                .with_file_metadata_cache(Some(Arc::clone(&cache)))
                .fetch_metadata()
                .await
                .unwrap();

            let mut statistics = fallback_statistics(2, row_group_count * 3);
            if name == "b.parquet" {
                let fixed = &mut Arc::make_mut(&mut statistics).column_statistics[1].1;
                fixed.dictionary_distinct_count_upper_bound = Some(2);
                fixed.dictionary_distinct_count_source =
                    Some(DictionaryDistinctCountSource::Footer);
            }
            let mut file = PartitionedFile::new_from_meta(object_meta);
            file.extensions.insert_arc(statistics);
            files.push(file);
        }
        store.take_ranges();
        let mut conf = config(store_url, schema(2), files);

        ParquetFormat::default()
            .enrich_dictionary_page_ndv_for_scan(
                &session,
                &mut conf,
                &requests(StatisticsRequest::DistinctCount, 2),
            )
            .await;

        let ranges = store.take_ranges();
        assert_eq!(ranges.len(), 9);
        assert!(ranges.iter().all(|(path, _)| path.as_ref() == "a.parquet"));
        let files = conf.file_groups.iter().flat_map(|group| group.iter());
        let sources = files
            .map(|file| {
                let statistics = file.extension::<PhysicalFileStatistics>().unwrap();
                [
                    statistics
                        .column(0)
                        .unwrap()
                        .dictionary_distinct_count_source,
                    statistics
                        .column(1)
                        .unwrap()
                        .dictionary_distinct_count_source,
                ]
            })
            .collect::<Vec<_>>();
        assert_eq!(
            sources,
            vec![
                [
                    Some(DictionaryDistinctCountSource::RowCountFallback),
                    Some(DictionaryDistinctCountSource::DictionaryPage),
                ],
                [
                    Some(DictionaryDistinctCountSource::RowCountFallback),
                    Some(DictionaryDistinctCountSource::Footer),
                ],
            ]
        );
    }

    #[tokio::test]
    async fn malformed_key_does_not_discard_complete_key() {
        let store_url =
            ObjectStoreUrl::parse("memory://dictionary-partial-parse").unwrap();
        let store = Arc::new(RecordingStore::new());
        let session = session(&store_url, Arc::clone(&store));
        let path = Path::from("data.parquet");
        let bytes = dictionary_file(2);
        store
            .put(&path, PutPayload::from(bytes.clone()))
            .await
            .unwrap();
        let object_meta = store.head(&path).await.unwrap();
        let cache = session
            .runtime_env()
            .cache_manager
            .get_file_metadata_cache();
        let metadata = DFParquetMetadata::new(store.as_ref(), &object_meta)
            .with_file_metadata_cache(Some(cache))
            .fetch_metadata()
            .await
            .unwrap();
        let malformed = metadata.row_group(0).column(1);
        let start = usize::try_from(malformed.dictionary_page_offset().unwrap()).unwrap();
        let end = usize::try_from(malformed.data_page_offset()).unwrap();
        let mut corrupted = bytes.to_vec();
        corrupted[start..end].fill(0);
        store
            .put(&path, PutPayload::from(Bytes::from(corrupted)))
            .await
            .unwrap();
        store.take_ranges();

        let mut file = PartitionedFile::new_from_meta(object_meta);
        file.extensions.insert_arc(fallback_statistics(2, 3));
        let mut conf = config(store_url, schema(2), vec![file]);

        ParquetFormat::default()
            .enrich_dictionary_page_ndv_for_scan(
                &session,
                &mut conf,
                &requests(StatisticsRequest::DistinctCount, 2),
            )
            .await;

        assert_eq!(store.take_ranges().len(), 2);
        let statistics = conf.file_groups[0][0]
            .extension::<PhysicalFileStatistics>()
            .unwrap();
        assert_eq!(
            statistics
                .column(0)
                .unwrap()
                .dictionary_distinct_count_source,
            Some(DictionaryDistinctCountSource::DictionaryPage)
        );
        assert_eq!(
            statistics
                .column(1)
                .unwrap()
                .dictionary_distinct_count_source,
            Some(DictionaryDistinctCountSource::RowCountFallback)
        );
    }

    #[tokio::test]
    async fn first_file_header_budget_allows_one_complete_column() {
        const ROW_GROUP_COUNT: usize = 10;
        const COLUMN_COUNT: usize = 2;

        let store_url =
            ObjectStoreUrl::parse("memory://dictionary-first-file-budget").unwrap();
        let store = Arc::new(RecordingStore::new());
        let session = session(&store_url, Arc::clone(&store));
        let path = Path::from("many-row-groups.parquet");
        store
            .put(
                &path,
                PutPayload::from(dictionary_file_with_row_groups(
                    COLUMN_COUNT,
                    ROW_GROUP_COUNT,
                )),
            )
            .await
            .unwrap();
        let object_meta = store.head(&path).await.unwrap();
        let cache = session
            .runtime_env()
            .cache_manager
            .get_file_metadata_cache();
        DFParquetMetadata::new(store.as_ref(), &object_meta)
            .with_file_metadata_cache(Some(Arc::clone(&cache)))
            .fetch_metadata()
            .await
            .unwrap();

        let rows = ROW_GROUP_COUNT * 3;
        let mut file = PartitionedFile::new_from_meta(object_meta);
        file.extensions
            .insert_arc(fallback_statistics(COLUMN_COUNT, rows));
        let conf = config(store_url.clone(), schema(COLUMN_COUNT), vec![file]);
        assert!(ParquetFormat::first_file_dictionary_page_budget_may_fit(
            &conf,
            &[0, 1],
            store.as_ref(),
            &cache,
        ));

        let path = Path::from("too-many-row-groups.parquet");
        let row_group_count = MAX_DICTIONARY_PAGE_HEADER_REQUESTS_PER_SCAN + 1;
        store
            .put(
                &path,
                PutPayload::from(dictionary_file_with_row_groups(1, row_group_count)),
            )
            .await
            .unwrap();
        let object_meta = store.head(&path).await.unwrap();
        DFParquetMetadata::new(store.as_ref(), &object_meta)
            .with_file_metadata_cache(Some(Arc::clone(&cache)))
            .fetch_metadata()
            .await
            .unwrap();
        let mut file = PartitionedFile::new_from_meta(object_meta);
        file.extensions
            .insert_arc(fallback_statistics(1, row_group_count * 3));
        let conf = config(store_url, schema(1), vec![file]);
        assert!(!ParquetFormat::first_file_dictionary_page_budget_may_fit(
            &conf,
            &[0],
            store.as_ref(),
            &cache,
        ));
    }

    #[tokio::test]
    async fn first_file_strict_column_allows_later_file_refinement() {
        const COLUMN_COUNT: usize = 2;

        let store_url =
            ObjectStoreUrl::parse("memory://dictionary-first-file-strict").unwrap();
        let store = Arc::new(RecordingStore::new());
        let session = session(&store_url, Arc::clone(&store));
        let cache = session
            .runtime_env()
            .cache_manager
            .get_file_metadata_cache();
        let mut files = vec![];
        for (name, row_group_count) in [
            (
                "first.parquet",
                MAX_DICTIONARY_PAGE_HEADER_REQUESTS_PER_SCAN + 1,
            ),
            ("second.parquet", 1),
        ] {
            let path = Path::from(name);
            store
                .put(
                    &path,
                    PutPayload::from(dictionary_file_with_row_groups(
                        COLUMN_COUNT,
                        row_group_count,
                    )),
                )
                .await
                .unwrap();
            let object_meta = store.head(&path).await.unwrap();
            DFParquetMetadata::new(store.as_ref(), &object_meta)
                .with_file_metadata_cache(Some(Arc::clone(&cache)))
                .fetch_metadata()
                .await
                .unwrap();

            let mut statistics = fallback_statistics(COLUMN_COUNT, row_group_count * 3);
            let strict_index = usize::from(name == "first.parquet");
            let strict =
                &mut Arc::make_mut(&mut statistics).column_statistics[strict_index].1;
            strict.dictionary_distinct_count_upper_bound = Some(2);
            strict.dictionary_distinct_count_source =
                Some(DictionaryDistinctCountSource::Footer);
            let mut file = PartitionedFile::new_from_meta(object_meta);
            file.extensions.insert_arc(statistics);
            files.push(file);
        }
        store.take_ranges();
        let mut conf = config(store_url, schema(COLUMN_COUNT), files);

        assert!(ParquetFormat::first_file_dictionary_page_budget_may_fit(
            &conf,
            &[0, 1],
            store.as_ref(),
            &cache,
        ));
        ParquetFormat::default()
            .enrich_dictionary_page_ndv_for_scan(
                &session,
                &mut conf,
                &requests(StatisticsRequest::DistinctCount, COLUMN_COUNT),
            )
            .await;

        let ranges = store.take_ranges();
        assert_eq!(ranges.len(), 1);
        assert_eq!(ranges[0].0.as_ref(), "second.parquet");
        let sources = conf
            .file_groups
            .iter()
            .flat_map(|group| group.iter())
            .map(|file| {
                let statistics = file.extension::<PhysicalFileStatistics>().unwrap();
                [
                    statistics
                        .column(0)
                        .unwrap()
                        .dictionary_distinct_count_source,
                    statistics
                        .column(1)
                        .unwrap()
                        .dictionary_distinct_count_source,
                ]
            })
            .collect::<Vec<_>>();
        assert_eq!(
            sources,
            vec![
                [
                    Some(DictionaryDistinctCountSource::RowCountFallback),
                    Some(DictionaryDistinctCountSource::Footer),
                ],
                [
                    Some(DictionaryDistinctCountSource::Footer),
                    Some(DictionaryDistinctCountSource::DictionaryPage),
                ],
            ]
        );
    }
}

#[cfg(test)]
mod schema_presence_tests {
    use super::*;
    use arrow::datatypes::Field;

    fn structure(include_y: bool) -> DataType {
        let mut fields = vec![Field::new("x", DataType::Int32, false)];
        if include_y {
            fields.push(
                Field::new("y", DataType::Int32, false)
                    .with_metadata(HashMap::from([("tag".into(), "retained".into())])),
            );
        }
        DataType::Struct(fields.into())
    }

    #[test]
    fn nested_presence_respects_parent_and_container_constraints() {
        for wrapper in ["struct", "list", "large_list"] {
            let make = |include_y| {
                let nested = structure(include_y);
                let item = Arc::new(Field::new("item", nested.clone(), false));
                let dt = match wrapper {
                    "struct" => nested,
                    "list" => DataType::List(item),
                    "large_list" => DataType::LargeList(item),
                    _ => unreachable!(),
                };
                Schema::new(vec![Field::new("s", dt, false)])
            };
            let sources = vec![make(true), make(false), Schema::empty()];
            let merged = Schema::try_merge(sources.clone())
                .unwrap()
                .with_metadata(HashMap::from([("schema".into(), "retained".into())]));
            let result = mark_partially_present_fields_nullable(merged, &sources);
            assert_eq!(result.metadata()["schema"], "retained");
            let parent = result.field(0);
            assert!(parent.is_nullable(), "{wrapper}");
            let nested = match parent.data_type() {
                DataType::Struct(_) => parent.data_type(),
                DataType::List(f) | DataType::LargeList(f) => {
                    assert!(!f.is_nullable());
                    f.data_type()
                }
                _ => panic!(),
            };
            let DataType::Struct(children) = nested else {
                panic!()
            };
            assert!(!children[0].is_nullable(), "{wrapper}");
            assert!(children[1].is_nullable(), "{wrapper}");
            assert_eq!(children[1].metadata()["tag"], "retained");
        }
    }

    #[test]
    fn nested_paths_are_independent() {
        let sources = [true, false].map(|include_y| {
            Schema::new(vec![
                Field::new(
                    "a",
                    DataType::Struct(
                        vec![Field::new("s", structure(include_y), false)].into(),
                    ),
                    false,
                ),
                Field::new("b", structure(true), false),
                Field::new("a.s.y", DataType::Int32, false),
            ])
        });
        let merged = Schema::try_merge(sources.clone()).unwrap();
        let result = mark_partially_present_fields_nullable(merged, &sources);
        let DataType::Struct(a) = result.field(0).data_type() else {
            panic!()
        };
        let DataType::Struct(children) = a[0].data_type() else {
            panic!()
        };
        assert!(children[1].is_nullable());
        let DataType::Struct(b) = result.field(1).data_type() else {
            panic!()
        };
        assert!(!b[1].is_nullable());
        assert!(!result.field(2).is_nullable());
    }

    #[test]
    fn absent_parent_does_not_widen_required_children() {
        let sources = vec![
            Schema::new(vec![Field::new("s", structure(true), false)]),
            Schema::empty(),
        ];
        let merged = Schema::try_merge(sources.clone()).unwrap();
        let result = mark_partially_present_fields_nullable(merged, &sources);
        assert!(result.field(0).is_nullable());
        let DataType::Struct(children) = result.field(0).data_type() else {
            panic!()
        };
        assert!(children.iter().all(|f| !f.is_nullable()));
    }

    #[test]
    fn missing_merged_field_is_defensively_nullable() {
        let fields = Fields::from(vec![Field::new("missing", DataType::Int32, false)]);
        let source = Fields::from(vec![Field::new("present", DataType::Int32, false)]);
        let result = widen_fields(&fields, &[&source]);

        assert!(result[0].is_nullable());
    }
}
