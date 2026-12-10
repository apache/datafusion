// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use crate::cache::default_cache::DefaultCache;
pub use crate::cache::{Cache, CacheValue, SchemaFingerprint, TableScopedPath};
use datafusion_common::HashMap;
use datafusion_common::heap_size::{DFHeapSize, DFHeapSizeCtx};
use datafusion_common::{
    DictionaryDistinctCountSource, PhysicalColumnStatistics, PhysicalFileStatistics,
    Result, Statistics,
};
use datafusion_physical_expr_common::sort_expr::LexOrdering;
use object_store::ObjectMeta;
use object_store::path::Path;
use std::any::Any;
use std::fmt::{Debug, Formatter};
use std::ops::Deref;
use std::sync::Arc;
use std::time::Duration;

pub const DEFAULT_LIST_FILES_CACHE_MEMORY_LIMIT: usize = 1024 * 1024; // 1MiB

pub const DEFAULT_LIST_FILES_CACHE_TTL: Option<Duration> = None; // Infinite

pub const DEFAULT_FILE_STATISTICS_MEMORY_LIMIT: usize = 20 * 1024 * 1024; // 20MiB

pub const DEFAULT_METADATA_CACHE_LIMIT: usize = 50 * 1024 * 1024; // 50M

/// A cache for file statistics and orderings.
///
/// This cache stores [`CachedFileMetadata`] which includes:
/// - File metadata for validation (size, last_modified)
/// - Statistics for the file
/// - Ordering information for the file
///
/// If enabled via [`CacheManagerConfig::with_file_statistics_cache`] this
/// cache avoids inferring the same file statistics repeatedly during the
/// session lifetime.
///
/// The typical usage pattern is:
/// 1. Call `get(path)` to check for cached value
/// 2. If `Some(cached)`, validate with
///    `cached.is_valid_for(&current_meta, &current_schema_fingerprint)`
/// 3. If invalid or missing, compute new value and call `put(path, new_value)`
///
/// See [`crate::runtime_env::RuntimeEnv`] for more details
pub type FileStatisticsCache = dyn Cache<TableScopedPath, CachedFileMetadata>;

/// The file-statistics cache that supplied a partitioned file's physical
/// statistics.
///
/// This travels with the file so format-specific planning can persist a
/// refined scalar value back to the same cache, including a cache configured
/// directly on a `ListingTable` rather than the session's runtime cache.
///
#[doc(hidden)]
#[derive(Clone)]
pub struct FileStatisticsCacheRef {
    cache: Arc<FileStatisticsCache>,
}

impl FileStatisticsCacheRef {
    pub fn new(cache: Arc<FileStatisticsCache>) -> Self {
        Self { cache }
    }

    pub fn cache(&self) -> &Arc<FileStatisticsCache> {
        &self.cache
    }
}

impl Debug for FileStatisticsCacheRef {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileStatisticsCacheRef")
            .field("name", &self.cache.name())
            .finish()
    }
}

/// A cache for storing the [`ObjectMeta`]s that result from listing a path.
///
/// Listing a path means doing an object store "list" operation or `ls`
/// command on the local filesystem. This operation can be expensive,
/// especially when done over remote object stores.
///
/// The cache key is always the table's base path, ensuring a stable cache key.
/// The cached value is a [`CachedFileList`] containing the files and a timestamp.
///
/// Partition filtering is done after retrieval using [`CachedFileList::files_matching_prefix`].
///
/// See [`crate::runtime_env::RuntimeEnv`] for more details.
pub type ListFilesCache = dyn Cache<TableScopedPath, CachedFileList>;

/// A cache for storing file-embedded metadata.
///
/// This cache stores per-file metadata in the form of [`CachedFileMetadataEntry`],
/// which includes the [`ObjectMeta`] for validation.
///
/// For example, the built in [`ListingTable`] uses this cache to avoid parsing
/// Parquet footers multiple times for the same file.
///
/// The typical usage pattern is:
/// 1. Call `get(path)` to check for cached value
/// 2. If `Some(cached)`, validate with `cached.is_valid_for(&current_meta)`
/// 3. If invalid or missing, compute new value and call `put(path, new_value)`
///
/// See [`crate::runtime_env::RuntimeEnv`] for more details.
///
/// [`ListingTable`]: https://docs.rs/datafusion/latest/datafusion/datasource/listing/struct.ListingTable.html
pub type FileMetadataCache = dyn Cache<Path, CachedFileMetadataEntry>;

/// Cached metadata for a file, including logical and physical statistics and
/// ordering.
///
/// This struct embeds the [`ObjectMeta`] used for cache validation,
/// the `file_schema` fingerprint, cached statistics, and ordering information.
#[derive(Debug, Clone)]
pub struct CachedFileMetadata {
    /// File metadata used for cache validation (size, last_modified).
    pub meta: ObjectMeta,
    /// Fingerprint of the `file_schema` used to compute `statistics`.
    pub schema_fingerprint: Arc<SchemaFingerprint>,
    /// Cached statistics for the file, if available.
    pub statistics: Arc<Statistics>,
    /// Cached ordering for the file.
    pub ordering: Option<LexOrdering>,
}

impl PartialEq for CachedFileMetadata {
    fn eq(&self, other: &Self) -> bool {
        self.meta == other.meta
            && self.schema_fingerprint == other.schema_fingerprint
            && self.statistics == other.statistics
            && self.ordering == other.ordering
            && self.physical_statistics() == other.physical_statistics()
            && self.physical_statistics_coverage() == other.physical_statistics_coverage()
    }
}

impl Eq for CachedFileMetadata {}

impl CachedFileMetadata {
    /// Create a new cached file metadata entry.
    pub fn new(
        meta: ObjectMeta,
        schema_fingerprint: Arc<SchemaFingerprint>,
        statistics: Arc<Statistics>,
        ordering: Option<LexOrdering>,
    ) -> Self {
        Self {
            meta,
            schema_fingerprint,
            statistics,
            ordering,
        }
    }

    /// Return cached physical per-column statistics for the file, if present.
    pub fn physical_statistics(&self) -> Option<&Arc<PhysicalFileStatistics>> {
        self.schema_fingerprint.physical_statistics()
    }

    /// Return column indices for which physical statistics were requested.
    ///
    /// This includes columns whose format returned no usable evidence, so a
    /// cache hit does not repeatedly decode the same footer.
    pub fn physical_statistics_coverage(&self) -> &[usize] {
        self.schema_fingerprint.physical_statistics_coverage()
    }

    /// Attach physical per-column statistics to this cache entry.
    pub fn with_physical_statistics(
        self,
        physical_statistics: PhysicalFileStatistics,
    ) -> Self {
        self.with_shared_physical_statistics(Arc::new(physical_statistics))
    }

    /// Attach shared physical per-column statistics to this cache entry.
    pub fn with_shared_physical_statistics(
        mut self,
        physical_statistics: Arc<PhysicalFileStatistics>,
    ) -> Self {
        Arc::make_mut(&mut self.schema_fingerprint)
            .set_physical_statistics(physical_statistics);
        self
    }

    /// Record columns for which physical statistics were requested.
    pub fn with_physical_statistics_coverage(
        mut self,
        column_indices: Vec<usize>,
    ) -> Self {
        if column_indices.is_empty()
            && self.physical_statistics().is_none()
            && self.physical_statistics_coverage().is_empty()
        {
            return self;
        }
        Arc::make_mut(&mut self.schema_fingerprint)
            .set_physical_statistics_coverage(column_indices);
        self
    }

    /// Check if this cached entry is still valid for the given metadata.
    ///
    /// Returns true if the file size, last modified time, and schema match.
    pub fn is_valid_for(
        &self,
        current_meta: &ObjectMeta,
        current_schema_fingerprint: &Arc<SchemaFingerprint>,
    ) -> bool {
        self.meta.size == current_meta.size
            && self.meta.last_modified == current_meta.last_modified
            && (Arc::ptr_eq(&self.schema_fingerprint, current_schema_fingerprint)
                || self.schema_fingerprint.as_ref()
                    == current_schema_fingerprint.as_ref())
    }

    /// Merge cache-only physical evidence from another entry for the exact
    /// same object and file schema. Returns whether `self` gained evidence.
    fn merge_physical_statistics_from(&mut self, other: &Self) -> bool {
        if self.meta != other.meta
            || self.schema_fingerprint.as_ref() != other.schema_fingerprint.as_ref()
        {
            return false;
        }

        let mut coverage = self.physical_statistics_coverage().to_vec();
        coverage.extend_from_slice(other.physical_statistics_coverage());
        coverage.sort_unstable();
        coverage.dedup();

        let physical_statistics =
            match (self.physical_statistics(), other.physical_statistics()) {
                (Some(current), Some(other)) => {
                    if current.num_rows != other.num_rows {
                        return false;
                    }
                    Some(Arc::new(merge_physical_file_statistics(current, other)))
                }
                (Some(current), None) => Some(Arc::clone(current)),
                (None, Some(other)) => Some(Arc::clone(other)),
                (None, None) => None,
            };

        let changed = self.physical_statistics() != physical_statistics.as_ref()
            || self.physical_statistics_coverage() != coverage;
        if !changed {
            return false;
        }

        if let Some(physical_statistics) = physical_statistics {
            Arc::make_mut(&mut self.schema_fingerprint)
                .set_physical_statistics(physical_statistics);
        }
        Arc::make_mut(&mut self.schema_fingerprint)
            .set_physical_statistics_coverage(coverage);
        true
    }
}

fn merge_physical_file_statistics(
    current: &PhysicalFileStatistics,
    other: &PhysicalFileStatistics,
) -> PhysicalFileStatistics {
    let mut column_statistics = current.column_statistics.clone();
    column_statistics.sort_unstable_by_key(|(index, _)| *index);
    column_statistics.dedup_by_key(|(index, _)| *index);
    for (index, other_column) in &other.column_statistics {
        match column_statistics.binary_search_by_key(index, |(index, _)| *index) {
            Ok(position) => {
                column_statistics[position].1 = merge_physical_column_statistics(
                    &column_statistics[position].1,
                    other_column,
                );
            }
            Err(position) => {
                column_statistics.insert(position, (*index, other_column.clone()));
            }
        }
    }
    PhysicalFileStatistics {
        num_rows: current.num_rows,
        column_statistics,
    }
}

fn merge_physical_column_statistics(
    current: &PhysicalColumnStatistics,
    other: &PhysicalColumnStatistics,
) -> PhysicalColumnStatistics {
    let (dictionary_distinct_count_upper_bound, dictionary_distinct_count_source) =
        preferred_dictionary_bound(current, other).unzip();
    PhysicalColumnStatistics {
        dictionary_distinct_count_upper_bound,
        dictionary_distinct_count_source,
        native_dictionary_value_type: match (
            &current.native_dictionary_value_type,
            &other.native_dictionary_value_type,
        ) {
            (Some(current), Some(other)) if current == other => Some(current.clone()),
            _ => None,
        },
        min_row_group_value_bytes_per_row: merge_lower_bound(
            current.min_row_group_value_bytes_per_row,
            other.min_row_group_value_bytes_per_row,
        ),
        min_row_group_value_bytes_per_encoded_byte: merge_lower_bound(
            current.min_row_group_value_bytes_per_encoded_byte,
            other.min_row_group_value_bytes_per_encoded_byte,
        ),
    }
}

fn preferred_dictionary_bound(
    current: &PhysicalColumnStatistics,
    other: &PhysicalColumnStatistics,
) -> Option<(usize, DictionaryDistinctCountSource)> {
    let current = current
        .dictionary_distinct_count_upper_bound
        .zip(current.dictionary_distinct_count_source);
    let other = other
        .dictionary_distinct_count_upper_bound
        .zip(other.dictionary_distinct_count_source);
    match (current, other) {
        (Some(current), Some(other)) => {
            let current_rank = dictionary_source_rank(current.1);
            let other_rank = dictionary_source_rank(other.1);
            if other_rank > current_rank
                || (other_rank == current_rank && other.0 < current.0)
            {
                Some(other)
            } else {
                Some(current)
            }
        }
        (Some(current), None) => Some(current),
        (None, Some(other)) => Some(other),
        (None, None) => None,
    }
}

fn dictionary_source_rank(source: DictionaryDistinctCountSource) -> u8 {
    match source {
        DictionaryDistinctCountSource::Footer => 3,
        DictionaryDistinctCountSource::DictionaryPage => 2,
        DictionaryDistinctCountSource::Mixed => 1,
        DictionaryDistinctCountSource::RowCountFallback => 0,
    }
}

fn merge_lower_bound(current: Option<usize>, other: Option<usize>) -> Option<usize> {
    match (current, other) {
        (Some(current), Some(other)) => Some(current.min(other)),
        (Some(current), None) => Some(current),
        (None, Some(other)) => Some(other),
        (None, None) => None,
    }
}

/// Store a file-statistics entry without losing physical-column coverage or a
/// previously decoded dictionary-page bound. The returned previous value from
/// each atomic `put` lets concurrent writers converge without requiring a new
/// cache API. Physical evidence forms a finite monotonic lattice for one file
/// schema, so finite concurrent writers converge.
#[doc(hidden)]
pub fn put_file_statistics_cache_entry(
    cache: &FileStatisticsCache,
    key: &TableScopedPath,
    mut value: CachedFileMetadata,
) -> CachedFileMetadata {
    loop {
        let Some(previous) = cache.put(key, value.clone()) else {
            return value;
        };
        if !value.merge_physical_statistics_from(&previous) {
            return value;
        }
    }
}

impl CacheValue for CachedFileMetadata {
    fn size(&self) -> usize {
        DFHeapSize::heap_size(self, &mut DFHeapSizeCtx::default())
    }
}

impl DFHeapSize for CachedFileMetadata {
    fn heap_size(&self, ctx: &mut DFHeapSizeCtx) -> usize {
        self.meta.size.heap_size(ctx)
            + self.meta.last_modified.heap_size(ctx)
            + self.meta.version.heap_size(ctx)
            + self.meta.e_tag.heap_size(ctx)
            + self.meta.location.as_ref().heap_size(ctx)
            + self.statistics.heap_size(ctx)
            + self
                .schema_fingerprint
                .physical_statistics_cache_heap_size(ctx)
        // Do not count shared schema columns: each ListingTable shares them
        // across all cached files. The detached sidecar shell is counted above.
        //TODO add ordering once LexOrdering/PhysicalExpr implements DFHeapSize
    }
}

/// Cached file listing.
///
/// TTL expiration is handled internally by the cache implementation.
#[derive(Debug, Clone, PartialEq)]
pub struct CachedFileList {
    /// The cached file list.
    pub files: Arc<Vec<ObjectMeta>>,
}

impl CachedFileList {
    /// Create a new cached file list.
    pub fn new(files: Vec<ObjectMeta>) -> Self {
        Self {
            files: Arc::new(files),
        }
    }

    /// Filter the files by prefix.
    fn filter_by_prefix(&self, prefix: Option<&Path>) -> Vec<ObjectMeta> {
        match prefix {
            Some(prefix) => self
                .files
                .iter()
                .filter(|meta| meta.location.as_ref().starts_with(prefix.as_ref()))
                .cloned()
                .collect(),
            None => self.files.as_ref().clone(),
        }
    }

    /// Returns files matching the given prefix.
    ///
    /// When prefix is `None`, returns a clone of the `Arc` (no data copy).
    /// When filtering is needed, returns a new `Arc` with filtered results (clones each matching [`ObjectMeta`]).
    pub fn files_matching_prefix(&self, prefix: &Option<Path>) -> Arc<Vec<ObjectMeta>> {
        match prefix {
            None => Arc::clone(&self.files),
            Some(p) => Arc::new(self.filter_by_prefix(Some(p))),
        }
    }
}

impl CacheValue for CachedFileList {
    fn size(&self) -> usize {
        self.files.capacity() * size_of::<ObjectMeta>()
            + self
                .files
                .iter()
                .map(meta_heap_bytes)
                .reduce(|acc, b| acc + b)
                .unwrap_or(0)
    }
}

/// Calculates the number of bytes an [`ObjectMeta`] occupies in the heap.
pub fn meta_heap_bytes(object_meta: &ObjectMeta) -> usize {
    let mut size = object_meta.location.as_ref().len();

    if let Some(e) = &object_meta.e_tag {
        size += e.len();
    }
    if let Some(v) = &object_meta.version {
        size += v.len();
    }

    size
}

impl Deref for CachedFileList {
    type Target = Arc<Vec<ObjectMeta>>;
    fn deref(&self) -> &Self::Target {
        &self.files
    }
}

impl From<Vec<ObjectMeta>> for CachedFileList {
    fn from(files: Vec<ObjectMeta>) -> Self {
        Self::new(files)
    }
}

/// Generic file-embedded metadata used with [`FileMetadataCache`].
///
/// For example, Parquet footers and page metadata can be represented
/// using this trait.
///
/// See [`crate::runtime_env::RuntimeEnv`] for more details
pub trait FileMetadata: Any + Send + Sync {
    /// Returns the file metadata as [`Any`] so that it can be downcast to a specific
    /// implementation.
    fn as_any(&self) -> &dyn Any;

    /// Returns the size of the metadata in bytes.
    fn memory_size(&self) -> usize;

    /// Returns extra information about this entry
    fn extra_info(&self) -> HashMap<String, String>;
}

/// Cached file metadata entry with validation information.
#[derive(Clone)]
pub struct CachedFileMetadataEntry {
    /// File metadata used for cache validation (size, last_modified).
    pub meta: ObjectMeta,
    /// The cached file metadata.
    pub file_metadata: Arc<dyn FileMetadata>,
}

impl CacheValue for CachedFileMetadataEntry {
    fn size(&self) -> usize {
        self.file_metadata.memory_size()
    }
}

impl CachedFileMetadataEntry {
    /// Create a new cached file metadata entry.
    pub fn new(meta: ObjectMeta, file_metadata: Arc<dyn FileMetadata>) -> Self {
        Self {
            meta,
            file_metadata,
        }
    }

    /// Check if this cached entry is still valid for the given metadata.
    pub fn is_valid_for(&self, current_meta: &ObjectMeta) -> bool {
        self.meta.size == current_meta.size
            && self.meta.last_modified == current_meta.last_modified
    }
}

impl Debug for CachedFileMetadataEntry {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CachedFileMetadataEntry")
            .field("meta", &self.meta)
            .field("memory_size", &self.file_metadata.memory_size())
            .finish()
    }
}

/// Manages various caches used in DataFusion.
///
/// Following DataFusion design principles, DataFusion provides default cache
/// implementations, while also allowing users to provide their own custom cache
/// implementations by implementing the relevant traits.
///
/// See [`CacheManagerConfig`] for configuration options.
#[derive(Debug)]
pub struct CacheManager {
    file_statistic_cache: Option<Arc<FileStatisticsCache>>,
    list_files_cache: Option<Arc<ListFilesCache>>,
    file_metadata_cache: Arc<FileMetadataCache>,
}

impl CacheManager {
    pub fn try_new(config: &CacheManagerConfig) -> Result<Arc<Self>> {
        let file_statistic_cache: Option<Arc<FileStatisticsCache>> =
            match &config.file_statistics_cache {
                Some(fsc) if config.file_statistics_cache_limit > 0 => {
                    fsc.update_cache_limit(config.file_statistics_cache_limit);
                    Some(Arc::clone(fsc))
                }
                None if config.file_statistics_cache_limit > 0 => Some(Arc::new(
                    DefaultCache::<TableScopedPath, CachedFileMetadata>::new(
                        config.file_statistics_cache_limit,
                    )
                    .with_name("DefaultFileStatisticsCache"),
                )),
                _ => None,
            };

        let list_files_cache: Option<Arc<ListFilesCache>> = match &config.list_files_cache
        {
            Some(lfc) if config.list_files_cache_limit > 0 => {
                // the cache memory limit or ttl might have changed, ensure they are updated
                lfc.update_cache_limit(config.list_files_cache_limit);
                // Only update TTL if explicitly set in config, otherwise preserve the cache's existing TTL
                if let Some(ttl) = config.list_files_cache_ttl {
                    lfc.update_cache_ttl(Some(ttl));
                }
                Some(Arc::clone(lfc))
            }
            None if config.list_files_cache_limit > 0 => Some(Arc::new(
                DefaultCache::<TableScopedPath, CachedFileList>::new_with_ttl(
                    config.list_files_cache_limit,
                    config.list_files_cache_ttl,
                )
                .with_name("DefaultListFilesCache"),
            )),
            _ => None,
        };

        let file_metadata_cache = config
            .file_metadata_cache
            .as_ref()
            .map(Arc::clone)
            .unwrap_or_else(|| {
                Arc::new(
                    DefaultCache::new(config.metadata_cache_limit)
                        .with_name("DefaultFileMetadataCache"),
                )
            });

        // the cache memory limit might have changed, ensure the limit is updated
        file_metadata_cache.update_cache_limit(config.metadata_cache_limit);

        Ok(Arc::new(CacheManager {
            file_statistic_cache,
            list_files_cache,
            file_metadata_cache,
        }))
    }

    /// Get the file statistics cache.
    pub fn get_file_statistic_cache(&self) -> Option<Arc<FileStatisticsCache>> {
        self.file_statistic_cache.clone()
    }

    /// Get the memory limit of the file statistics cache.
    pub fn get_file_statistic_cache_limit(&self) -> usize {
        self.file_statistic_cache
            .as_ref()
            .map_or(0, |c| c.cache_limit())
    }

    /// Get the cache for storing the result of listing [`ObjectMeta`]s under the same path.
    pub fn get_list_files_cache(&self) -> Option<Arc<ListFilesCache>> {
        self.list_files_cache.clone()
    }

    /// Get the memory limit of the list files cache.
    pub fn get_list_files_cache_limit(&self) -> usize {
        self.list_files_cache
            .as_ref()
            .map_or(0, |c| c.cache_limit())
    }

    /// Get the TTL (time-to-live) of the list files cache.
    pub fn get_list_files_cache_ttl(&self) -> Option<Duration> {
        self.list_files_cache.as_ref().and_then(|c| c.cache_ttl())
    }

    /// Get the file embedded metadata cache.
    pub fn get_file_metadata_cache(&self) -> Arc<FileMetadataCache> {
        Arc::clone(&self.file_metadata_cache)
    }

    /// Get the limit of the file embedded metadata cache.
    pub fn get_metadata_cache_limit(&self) -> usize {
        self.file_metadata_cache.cache_limit()
    }
}

#[derive(Clone)]
pub struct CacheManagerConfig {
    /// Enable caching of file statistics when listing files.
    /// Enabling the cache avoids repeatedly reading file statistics in a DataFusion session.
    /// Default is enabled. Currently only Parquet files are supported.
    pub file_statistics_cache: Option<Arc<FileStatisticsCache>>,
    /// Limit of the file statistics cache, in bytes. Default: 20MiB.
    pub file_statistics_cache_limit: usize,
    /// Enable caching of file metadata when listing files.
    /// Enabling the cache avoids repeat list and object metadata fetch operations, which may be
    /// expensive in certain situations (e.g. remote object storage), for objects under paths that
    /// are cached.
    /// Note that if this option is enabled, DataFusion will not see any updates to the underlying
    /// storage for at least `list_files_cache_ttl` duration.
    /// Default is enabled.
    pub list_files_cache: Option<Arc<ListFilesCache>>,
    /// Limit of the `list_files_cache`, in bytes. Default: 1MiB.
    pub list_files_cache_limit: usize,
    /// The duration the list files cache will consider an entry valid after insertion. Note that
    /// changes to the underlying storage system, such as adding or removing data, will not be
    /// visible until an entry expires. Default: None (infinite).
    pub list_files_cache_ttl: Option<Duration>,
    /// Cache of file-embedded metadata, used to avoid reading it multiple times when processing a
    /// data file (e.g., Parquet footer and page metadata).
    /// If not provided, the [`CacheManager`] will create it.
    pub file_metadata_cache: Option<Arc<FileMetadataCache>>,
    /// Limit of the file-embedded metadata cache, in bytes.
    pub metadata_cache_limit: usize,
}

impl Default for CacheManagerConfig {
    fn default() -> Self {
        Self {
            file_statistics_cache: Default::default(),
            file_statistics_cache_limit: DEFAULT_FILE_STATISTICS_MEMORY_LIMIT,
            list_files_cache: Default::default(),
            list_files_cache_limit: DEFAULT_LIST_FILES_CACHE_MEMORY_LIMIT,
            list_files_cache_ttl: DEFAULT_LIST_FILES_CACHE_TTL,
            file_metadata_cache: Default::default(),
            metadata_cache_limit: DEFAULT_METADATA_CACHE_LIMIT,
        }
    }
}

impl CacheManagerConfig {
    /// Set the cache for file statistics.
    pub fn with_file_statistics_cache(
        mut self,
        cache: Option<Arc<FileStatisticsCache>>,
    ) -> Self {
        self.file_statistics_cache = cache;
        self
    }

    /// Specifies the memory limit for the file statistics cache, in bytes.
    pub fn with_file_statistics_cache_limit(mut self, limit: usize) -> Self {
        self.file_statistics_cache_limit = limit;
        self
    }

    /// Set the cache for listing files.
    ///
    /// Default is `None` (disabled).
    pub fn with_list_files_cache(mut self, cache: Option<Arc<ListFilesCache>>) -> Self {
        self.list_files_cache = cache;
        self
    }

    /// Sets the limit of the list files cache, in bytes.
    ///
    /// Default: 1MiB (1,048,576 bytes).
    pub fn with_list_files_cache_limit(mut self, limit: usize) -> Self {
        self.list_files_cache_limit = limit;
        self
    }

    /// Sets the TTL (time-to-live) for entries in the list files cache.
    ///
    /// Default: None (infinite).
    pub fn with_list_files_cache_ttl(mut self, ttl: Option<Duration>) -> Self {
        self.list_files_cache_ttl = ttl;
        self
    }

    /// Sets the cache for file-embedded metadata.
    pub fn with_file_metadata_cache(
        mut self,
        cache: Option<Arc<FileMetadataCache>>,
    ) -> Self {
        self.file_metadata_cache = cache;
        self
    }

    /// Sets the limit of the file-embedded metadata cache, in bytes.
    pub fn with_metadata_cache_limit(mut self, limit: usize) -> Self {
        self.metadata_cache_limit = limit;
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::DateTime;
    use datafusion_common::PhysicalColumnStatistics;
    use datafusion_common::arrow::datatypes::{DataType, Field, Schema};
    use datafusion_common::stats::Precision;

    fn test_object_meta(path: &str) -> ObjectMeta {
        ObjectMeta {
            location: Path::from(path),
            last_modified: DateTime::parse_from_rfc3339("2026-12-03T12:00:00+00:00")
                .unwrap()
                .into(),
            size: 1024,
            e_tag: Some("stable".to_string()),
            version: None,
        }
    }

    fn test_cached_file_metadata(
        meta: &ObjectMeta,
        schema: &Schema,
        physical_statistics: PhysicalFileStatistics,
        coverage: Vec<usize>,
    ) -> CachedFileMetadata {
        CachedFileMetadata::new(
            meta.clone(),
            Arc::new(SchemaFingerprint::from_schema(schema)),
            Arc::new(Statistics {
                num_rows: Precision::Exact(100),
                ..Statistics::new_unknown(schema)
            }),
            None,
        )
        .with_physical_statistics(physical_statistics)
        .with_physical_statistics_coverage(coverage)
    }

    #[test]
    fn physical_statistics_cache_put_preserves_refined_columns() {
        let schema = Schema::new(vec![
            Field::new("a", DataType::Utf8View, true),
            Field::new("b", DataType::Utf8View, true),
        ]);
        let meta = test_object_meta("data.parquet");
        let key = TableScopedPath {
            table: None,
            path: meta.location.clone(),
        };
        let cache = DefaultCache::<TableScopedPath, CachedFileMetadata>::new(
            DEFAULT_FILE_STATISTICS_MEMORY_LIMIT,
        );
        let refined = test_cached_file_metadata(
            &meta,
            &schema,
            PhysicalFileStatistics {
                num_rows: Some(100),
                column_statistics: vec![(
                    0,
                    PhysicalColumnStatistics {
                        dictionary_distinct_count_upper_bound: Some(4),
                        dictionary_distinct_count_source: Some(
                            DictionaryDistinctCountSource::DictionaryPage,
                        ),
                        native_dictionary_value_type: Some(DataType::Utf8),
                        min_row_group_value_bytes_per_row: Some(16),
                        min_row_group_value_bytes_per_encoded_byte: Some(4),
                    },
                )],
            },
            vec![0],
        );
        cache.put(&key, refined);

        let refreshed = test_cached_file_metadata(
            &meta,
            &schema,
            PhysicalFileStatistics {
                num_rows: Some(100),
                column_statistics: vec![
                    (
                        0,
                        PhysicalColumnStatistics {
                            dictionary_distinct_count_upper_bound: Some(100),
                            dictionary_distinct_count_source: Some(
                                DictionaryDistinctCountSource::RowCountFallback,
                            ),
                            native_dictionary_value_type: Some(DataType::Utf8),
                            min_row_group_value_bytes_per_row: Some(16),
                            min_row_group_value_bytes_per_encoded_byte: Some(4),
                        },
                    ),
                    (
                        1,
                        PhysicalColumnStatistics {
                            dictionary_distinct_count_upper_bound: Some(3),
                            dictionary_distinct_count_source: Some(
                                DictionaryDistinctCountSource::Footer,
                            ),
                            native_dictionary_value_type: Some(DataType::Utf8),
                            min_row_group_value_bytes_per_row: Some(12),
                            min_row_group_value_bytes_per_encoded_byte: Some(4),
                        },
                    ),
                ],
            },
            vec![0, 1],
        );
        put_file_statistics_cache_entry(&cache, &key, refreshed);

        let cached = cache.get(&key).unwrap();
        assert_eq!(cached.physical_statistics_coverage(), &[0, 1]);
        let statistics = cached.physical_statistics().unwrap();
        assert_eq!(
            statistics
                .column(0)
                .unwrap()
                .dictionary_distinct_count_source,
            Some(DictionaryDistinctCountSource::DictionaryPage)
        );
        assert_eq!(
            statistics
                .column(0)
                .unwrap()
                .dictionary_distinct_count_upper_bound,
            Some(4)
        );
        assert_eq!(
            statistics
                .column(1)
                .unwrap()
                .dictionary_distinct_count_source,
            Some(DictionaryDistinctCountSource::Footer)
        );
    }

    /// Test to verify that TTL is preserved when not explicitly set in config.
    /// This fixes issue #19396 where TTL was being unset from DefaultListFilesCache
    /// when CacheManagerConfig::list_files_cache_ttl was not set explicitly.
    #[test]
    fn test_ttl_preserved_when_not_set_in_config() {
        // Create a cache with TTL = 1 second
        let list_file_cache =
            DefaultCache::new_with_ttl(1024, Some(Duration::from_secs(1)));

        // Verify the cache has TTL set initially
        assert_eq!(
            list_file_cache.cache_ttl(),
            Some(Duration::from_secs(1)),
            "Cache should have TTL = 1 second initially"
        );

        // Put cache in config WITHOUT setting list_files_cache_ttl
        let config = CacheManagerConfig::default()
            .with_list_files_cache(Some(Arc::new(list_file_cache)));

        // Create CacheManager from config
        let cache_manager = CacheManager::try_new(&config).unwrap();

        // Verify TTL is preserved (not unset)
        let cache_ttl = cache_manager.get_list_files_cache().unwrap().cache_ttl();

        assert!(
            cache_ttl.is_some(),
            "TTL should be preserved when not set in config. Expected Some(Duration::from_secs(1)), got {cache_ttl:?}"
        );

        // Verify it's the correct TTL value
        assert_eq!(
            cache_ttl,
            Some(Duration::from_secs(1)),
            "TTL should be exactly 1 second"
        );
    }

    /// Test to verify that TTL can still be overridden when explicitly set in config.
    #[test]
    fn test_ttl_overridden_when_set_in_config() {
        // Create a cache with TTL = 1 second
        let list_file_cache =
            DefaultCache::new_with_ttl(1024, Some(Duration::from_secs(1)));

        // Put cache in config WITH a different TTL set
        let config = CacheManagerConfig::default()
            .with_list_files_cache(Some(Arc::new(list_file_cache)))
            .with_list_files_cache_ttl(Some(Duration::from_mins(1)));

        // Create CacheManager from config
        let cache_manager = CacheManager::try_new(&config).unwrap();

        // Verify TTL is overridden to the config value
        let cache_ttl = cache_manager.get_list_files_cache().unwrap().cache_ttl();

        assert_eq!(
            cache_ttl,
            Some(Duration::from_mins(1)),
            "TTL should be overridden to 60 seconds when set in config"
        );
    }
}
