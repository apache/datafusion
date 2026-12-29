// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use super::{
    ExternalSorter, SortExec, get_reserved_bytes_for_next_record_batch,
    get_reserved_bytes_for_record_batch, get_reserved_bytes_for_record_batch_size,
    sort_batch, sort_batch_chunked, try_concat_batches_with_reservation,
};
use crate::ExecutionPlan;
use crate::metrics::ExecutionPlanMetricsSet;
use crate::spill::get_record_batch_memory_size;
use crate::spill::spill_manager::GetSlicedSize;
use crate::test::TestMemoryExec;
use arrow::array::{
    ArrayRef, Decimal128Array, DictionaryArray, FixedSizeBinaryArray, Int8Array,
    Int32Array, Int64Array, StringArray, StringViewArray, record_batch,
};
use arrow::compute::{SortOptions, cast, concat_batches};
use arrow::datatypes::{DataType, Field, Int8Type, Schema};
use arrow::record_batch::RecordBatch;
use datafusion_common::config::{ExecutionOptions, SpillCompression};
use datafusion_common::utils::memory::RecordBatchMemoryCounter;
use datafusion_common::{DataFusionError, Result};
use datafusion_execution::TaskContext;
use datafusion_execution::config::SessionConfig;
use datafusion_execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion_execution::memory_pool::{
    GreedyMemoryPool, MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation,
};
use datafusion_execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion_physical_expr::expressions::{CastExpr, Column};
use datafusion_physical_expr::{LexOrdering, PhysicalExpr, PhysicalSortExpr};
use futures::TryStreamExt;
use std::fmt::{Display, Formatter};
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Mutex};
use std::time::Duration;

const MERGE_BYTES: usize = 64 * 1024;
const BUFFERED_BATCHES: usize = 9;

#[derive(Debug, Default)]
struct AllocationState {
    used: usize,
    limit: usize,
    peak: usize,
    denied: usize,
    unchecked_over_limit: usize,
    /// Size of the last release that returned any bytes
    last_release: usize,
    /// See [`AdjustablePool::take_freed`]
    take_freed: bool,
}

/// Existing allocations survive a lower limit, but fresh allocations must fit.
/// The test changes the limit before insertion, independently of spill internals.
#[derive(Debug)]
struct AdjustablePool {
    capacity: usize,
    state: Mutex<AllocationState>,
}

impl AdjustablePool {
    fn new(capacity: usize) -> Arc<Self> {
        Arc::new(Self {
            capacity,
            state: Mutex::new(AllocationState {
                limit: capacity,
                ..Default::default()
            }),
        })
    }

    fn set_limit(&self, limit: usize) {
        assert!(limit <= self.capacity);
        self.state.lock().unwrap().limit = limit;
    }

    /// While `take` is true, another consumer holds all free memory and takes
    /// every byte a reservation releases, as another partition buffering its
    /// input can. An operator that releases memory and then reserves it again
    /// fails, while one that moves memory between its reservations does not.
    fn take_freed(&self, take: bool) {
        let mut state = self.state.lock().unwrap();
        state.take_freed = take;
        state.limit = if take { state.used } else { self.capacity };
    }
}

impl Display for AdjustablePool {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "AdjustablePool")
    }
}

impl MemoryPool for AdjustablePool {
    fn name(&self) -> &str {
        "AdjustablePool"
    }

    fn grow(&self, _: &MemoryReservation, additional: usize) {
        // Honor the infallible API, but detect attempts to evade try_grow.
        let mut state = self.state.lock().unwrap();
        state.used = state.used.checked_add(additional).unwrap();
        state.peak = state.peak.max(state.used);
        if additional > 0 && state.used > state.limit {
            state.unchecked_over_limit += 1;
        }
    }

    fn shrink(&self, _: &MemoryReservation, shrink: usize) {
        let mut state = self.state.lock().unwrap();
        state.used = state.used.checked_sub(shrink).unwrap();
        if shrink > 0 {
            state.last_release = shrink;
        }
        if state.take_freed {
            state.limit = state.limit.saturating_sub(shrink);
        }
    }

    fn try_grow(&self, _: &MemoryReservation, additional: usize) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        if additional == 0 {
            return Ok(());
        }
        let requested = state.used.checked_add(additional).unwrap();
        if requested > state.limit {
            state.denied += 1;
            return Err(DataFusionError::ResourcesExhausted(
                "allocation limit reached".into(),
            ));
        }
        state.used = requested;
        state.peak = state.peak.max(requested);
        Ok(())
    }

    fn transfer(&self, _: &MemoryReservation, _: &MemoryReservation, _: usize) {
        // Like the pools that track only a total, moving bytes keeps it, and
        // frees nothing for another consumer to take
    }

    fn reserved(&self) -> usize {
        self.state.lock().unwrap().used
    }
    fn memory_limit(&self) -> MemoryLimit {
        MemoryLimit::Finite(self.capacity)
    }
}

struct Fixture {
    parent: RecordBatch,
    batches: Vec<RecordBatch>,
    ordering: LexOrdering,
    capacity: usize,
}

fn fixture() -> Result<Fixture> {
    let rows = 1024;
    let count = 30;
    let total = rows * count;
    let schema = Arc::new(Schema::new(vec![
        Field::new("category", DataType::Utf8, true),
        Field::new("sales", DataType::Decimal128(28, 2), true),
        Field::new("payload", DataType::Utf8, false),
    ]));
    // Build each batch separately so it owns its buffers. Zero-copy slices of
    // one parent would share them, and the sort reserves shared buffers once.
    let batches = (0..count)
        .map(|batch| {
            let range = batch * rows..(batch + 1) * rows;
            let categories = StringArray::from_iter(
                range
                    .clone()
                    .map(|i| (i % 11 != 0).then(|| format!("category-{:04}", i % 100))),
            );
            // Every non-null sales value is distinct, so sorting has no ambiguous ties.
            let sales = Decimal128Array::from_iter(
                range
                    .clone()
                    .map(|i| (i != 1).then_some(((total - i) * 100) as i128)),
            )
            .with_precision_and_scale(28, 2)?;
            let payload = StringArray::from_iter_values(
                range.map(|i| format!("row-{i:08}-{}", "x".repeat(64))),
            );
            let columns: Vec<ArrayRef> =
                vec![Arc::new(categories), Arc::new(sales), Arc::new(payload)];
            Ok(RecordBatch::try_new(Arc::clone(&schema), columns)?)
        })
        .collect::<Result<Vec<_>>>()?;
    let parent = concat_batches(&schema, &batches)?;
    let ordering = [
        PhysicalSortExpr::new(
            Arc::new(Column::new("category", 0)),
            SortOptions {
                descending: false,
                nulls_first: false,
            },
        ),
        PhysicalSortExpr::new(
            Arc::new(Column::new("sales", 1)),
            SortOptions {
                descending: true,
                nulls_first: true,
            },
        ),
    ]
    .into();
    let buffered = batches[..BUFFERED_BATCHES]
        .iter()
        .map(get_reserved_bytes_for_record_batch)
        .collect::<Result<Vec<_>>>()?
        .into_iter()
        .sum::<usize>();
    let capacity = MERGE_BYTES
        + buffered
        + get_reserved_bytes_for_record_batch(&batches[BUFFERED_BATCHES])? / 2;
    Ok(Fixture {
        parent,
        batches,
        ordering,
        capacity,
    })
}

fn sorter(
    fixture: &Fixture,
    pool: Arc<AdjustablePool>,
) -> Result<(ExternalSorter, Arc<RuntimeEnv>)> {
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(pool)
        .build_arc()?;
    let sorter = ExternalSorter::new(
        0,
        fixture.parent.schema(),
        fixture.ordering.clone(),
        128,
        MERGE_BYTES,
        0, // Force per-batch sorting and merging, rather than concatenation.
        SpillCompression::Uncompressed,
        &ExecutionPlanMetricsSet::new(),
        Arc::clone(&runtime),
    )?;
    Ok((sorter, runtime))
}

async fn assert_released(pool: &AdjustablePool, runtime: &RuntimeEnv) {
    wait_until_released(pool, runtime).await;
    let state = pool.state.lock().unwrap();
    assert!(state.peak <= pool.capacity);
    assert_eq!(state.unchecked_over_limit, 0);
}

async fn wait_until_released(pool: &AdjustablePool, runtime: &RuntimeEnv) {
    // Buffered readers may finish dropping their state after the owning stream.
    tokio::time::timeout(Duration::from_secs(5), async {
        while pool.reserved() != 0
            || runtime.disk_manager.spilling_progress().active_files_count != 0
            || runtime.disk_manager.used_disk_space() != 0
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("sort reservations and spill files must be released");
    assert_eq!(runtime.disk_manager.used_disk_space(), 0);
}

async fn check_spill_preserves_merge_workspace_after_limit_decreases() -> Result<()> {
    let fixture = fixture()?;
    let pool = AdjustablePool::new(fixture.capacity);
    let (mut sorter, runtime) = sorter(&fixture, Arc::clone(&pool))?;
    for batch in &fixture.batches[..BUFFERED_BATCHES] {
        sorter.insert_batch(batch.clone()).await?;
    }
    assert!(!sorter.spilled_before());
    let reduced_limit = fixture.capacity * 3 / 4;
    assert!(pool.reserved() > reduced_limit);
    pool.set_limit(reduced_limit);
    // Unlike a hook on free(), this pressure transition still occurs when the
    // implementation preserves its merge reservation instead of releasing it.
    for batch in &fixture.batches[BUFFERED_BATCHES..] {
        sorter.insert_batch(batch.clone()).await?;
        assert!(
            runtime.disk_manager.spilling_progress().active_files_count
                <= fixture.batches.len()
        );
    }
    assert!(pool.state.lock().unwrap().denied > 0);
    assert!(sorter.spilled_before());
    let stream = sorter.sort().await?;
    drop(sorter); // The output stream must retain any transferred workspace.
    let batches: Vec<RecordBatch> = stream.try_collect().await?;
    assert!(batches.len() > 1);
    let actual = concat_batches(&fixture.parent.schema(), &batches)?;
    let expected = sort_batch(&fixture.parent, &fixture.ordering, None)?;
    assert_eq!(actual, expected);
    assert_released(&pool, &runtime).await;
    Ok(())
}

#[tokio::test]
async fn test_spill_preserves_merge_workspace_after_limit_decreases() -> Result<()> {
    check_spill_preserves_merge_workspace_after_limit_decreases().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_spill_preserves_merge_workspace_after_limit_decreases_multithreaded()
-> Result<()> {
    check_spill_preserves_merge_workspace_after_limit_decreases().await
}

#[tokio::test]
async fn test_spill_workspace_does_not_hide_insufficient_memory() -> Result<()> {
    let fixture = fixture()?;
    let capacity =
        MERGE_BYTES + get_reserved_bytes_for_record_batch(&fixture.batches[0])? - 1;
    let pool = AdjustablePool::new(capacity);
    let (mut sorter, runtime) = sorter(&fixture, Arc::clone(&pool))?;
    let error = sorter
        .insert_batch(fixture.batches[0].clone())
        .await
        .unwrap_err();
    assert!(matches!(
        error.find_root(),
        DataFusionError::ResourcesExhausted(_)
    ));
    drop(sorter);
    assert_released(&pool, &runtime).await;
    Ok(())
}

#[tokio::test]
async fn test_spill_workspace_cleanup_after_drop_or_error() -> Result<()> {
    for inject_error in [false, true] {
        let fixture = fixture()?;
        let pool = AdjustablePool::new(fixture.capacity);
        let (mut sorter, runtime) = sorter(&fixture, Arc::clone(&pool))?;
        for batch in &fixture.batches[..BUFFERED_BATCHES + 2] {
            sorter.insert_batch(batch.clone()).await?;
        }
        assert!(runtime.disk_manager.spilling_progress().active_files_count > 0);
        if inject_error {
            pool.set_limit(0);
            // No spill makes room for the whole input
            let error = sorter
                .insert_batch(fixture.parent.clone())
                .await
                .unwrap_err();
            assert!(matches!(
                error.find_root(),
                DataFusionError::ResourcesExhausted(_)
            ));
        }
        drop(sorter);
        assert_released(&pool, &runtime).await;
    }
    Ok(())
}

#[tokio::test]
async fn test_spill_workspace_cleanup_after_output_is_dropped() -> Result<()> {
    let fixture = fixture()?;
    let pool = AdjustablePool::new(fixture.capacity);
    let (mut sorter, runtime) = sorter(&fixture, Arc::clone(&pool))?;
    for batch in &fixture.batches[..BUFFERED_BATCHES + 2] {
        sorter.insert_batch(batch.clone()).await?;
    }
    assert!(runtime.disk_manager.spilling_progress().active_files_count > 0);
    let mut stream = sorter.sort().await?;
    drop(sorter);
    assert!(stream.try_next().await?.is_some());
    drop(stream);
    assert_released(&pool, &runtime).await;
    Ok(())
}

fn aliased_batches() -> Result<(Vec<RecordBatch>, LexOrdering)> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, false),
        Field::new("alias_of_a", DataType::Int64, false),
    ]));
    let batches = [0, 128]
        .into_iter()
        .map(|start| {
            let values: ArrayRef =
                Arc::new(Int64Array::from_iter_values((start..start + 128).rev()));
            RecordBatch::try_new(Arc::clone(&schema), vec![Arc::clone(&values), values])
                .map_err(Into::into)
        })
        .collect::<Result<Vec<_>>>()?;
    let ordering = [PhysicalSortExpr::new_default(Arc::new(Column::new("a", 0)))].into();
    Ok((batches, ordering))
}

#[tokio::test]
async fn test_concat_sort_releases_unused_merge_workspace() -> Result<()> {
    let (batches, ordering) = aliased_batches()?;
    let schema = batches[0].schema();
    let input_bytes = batches
        .iter()
        .map(get_reserved_bytes_for_record_batch)
        .collect::<Result<Vec<_>>>()?
        .into_iter()
        .sum::<usize>();
    let concatenated = concat_batches(&schema, &batches)?;
    let concat_bytes = get_reserved_bytes_for_record_batch(&concatenated)?;
    let expected = sort_batch(&concatenated, &ordering, None)?;
    let headroom = 4096;
    let pool_capacity = input_bytes + headroom;
    // Concatenation breaks the aliases and needs more space than its inputs.
    assert!(concat_bytes > input_bytes);
    assert!(concat_bytes <= pool_capacity);

    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(pool_capacity));
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(&pool))
        .build_arc()?;
    let mut sorter = ExternalSorter::new(
        0,
        Arc::clone(&schema),
        ordering,
        64,
        headroom,
        usize::MAX, // Force concatenation instead of a streaming merge.
        SpillCompression::Uncompressed,
        &ExecutionPlanMetricsSet::new(),
        runtime,
    )?;
    for batch in batches {
        sorter.insert_batch(batch).await?;
    }
    assert_eq!(pool.reserved(), pool_capacity);
    assert!(!sorter.spilled_before());
    let stream = sorter.sort().await?;
    assert_eq!(pool.reserved(), concat_bytes);
    drop(sorter);
    let output: Vec<RecordBatch> = stream.try_collect().await?;
    assert_eq!(concat_batches(&schema, &output)?, expected);
    assert_eq!(pool.reserved(), 0);
    Ok(())
}

#[tokio::test]
async fn test_small_batch_spill_preserves_merge_workspace_after_limit_decreases()
-> Result<()> {
    let batches = [
        record_batch!(("key", Int64, [4, 2]))?,
        record_batch!(("key", Int64, [3, 1]))?,
    ];
    let schema = batches[0].schema();
    let input_bytes = batches
        .iter()
        .map(get_reserved_bytes_for_record_batch)
        .sum::<Result<usize>>()?;
    let options = ExecutionOptions::default();
    assert!(input_bytes < options.sort_in_place_threshold_bytes);
    let pool = AdjustablePool::new(MERGE_BYTES + input_bytes);
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(&pool) as Arc<dyn MemoryPool>)
        .build_arc()?;
    let mut sorter = ExternalSorter::new(
        0,
        Arc::clone(&schema),
        [PhysicalSortExpr::new_default(Arc::new(Column::new(
            "key", 0,
        )))]
        .into(),
        options.batch_size.get(),
        MERGE_BYTES,
        options.sort_in_place_threshold_bytes,
        options.spill_compression,
        &ExecutionPlanMetricsSet::new(),
        Arc::clone(&runtime),
    )?;
    for batch in batches {
        sorter.insert_batch(batch).await?;
    }

    // Existing workspace remains usable while spilling, but cannot be reacquired
    // if `in_mem_sort_stream` were to call `merge_pool.release_unused()`.
    pool.set_limit(MERGE_BYTES - 1);
    sorter.sort_and_spill_in_mem_batches(0).await?;
    assert_eq!(pool.reserved(), MERGE_BYTES);

    let stream = sorter.sort().await?;
    drop(sorter);
    let output: Vec<RecordBatch> = stream.try_collect().await?;
    assert_eq!(
        concat_batches(&schema, &output)?,
        record_batch!(("key", Int64, [1, 2, 3, 4]))?
    );
    assert_released(&pool, &runtime).await;
    Ok(())
}

#[tokio::test]
async fn test_small_batch_spill_falls_back_when_concat_cannot_grow() -> Result<()> {
    let (batches, ordering) = aliased_batches()?;
    let schema = batches[0].schema();
    let input_bytes = batches
        .iter()
        .map(get_reserved_bytes_for_record_batch)
        .sum::<Result<usize>>()?;
    let concatenated = concat_batches(&schema, &batches)?;
    assert!(get_reserved_bytes_for_record_batch(&concatenated)? > input_bytes);
    let expected = sort_batch(&concatenated, &ordering, None)?;
    let pool = AdjustablePool::new(input_bytes + MERGE_BYTES);
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(&pool) as Arc<dyn MemoryPool>)
        .build_arc()?;
    let mut sorter = ExternalSorter::new(
        0,
        Arc::clone(&schema),
        ordering,
        256,
        MERGE_BYTES,
        usize::MAX, // Enter in-place concat branch and fall back to merge.
        SpillCompression::Uncompressed,
        &ExecutionPlanMetricsSet::new(),
        Arc::clone(&runtime),
    )?;
    for batch in batches {
        sorter.insert_batch(batch).await?;
    }

    assert_eq!(pool.reserved(), pool.capacity);
    sorter.sort_and_spill_in_mem_batches(0).await?;
    assert!(pool.state.lock().unwrap().denied > 0);
    assert_eq!(pool.reserved(), MERGE_BYTES);

    let stream = sorter.sort().await?;
    drop(sorter);
    let output: Vec<RecordBatch> = stream.try_collect().await?;
    assert_eq!(concat_batches(&schema, &output)?, expected);
    assert_released(&pool, &runtime).await;
    Ok(())
}

/// Zero-copy slices of one parent batch should estimate temporary concatenation
/// copy size from `get_sliced_size()`, not by multiplying the full parent buffer
/// capacity by the number of slices.
#[tokio::test]
async fn test_in_mem_sort_zero_copy_slices_concat_succeeds() -> Result<()> {
    let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
    let total_rows = 4096usize;
    let slice_count = 8usize;
    let slice_rows = total_rows / slice_count;
    let parent = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int32Array::from_iter_values(
            (0..total_rows as i32).rev(),
        ))],
    )?;
    let batches: Vec<RecordBatch> = (0..slice_count)
        .map(|i| parent.slice(i * slice_rows, slice_rows))
        .collect();
    let ordering: LexOrdering =
        [PhysicalSortExpr::new_default(Arc::new(Column::new("a", 0)))].into();
    let expected = sort_batch(&parent, &ordering, None)?;

    let mut counter = RecordBatchMemoryCounter::new();
    let buffered_bytes: usize = batches
        .iter()
        .map(|b| get_reserved_bytes_for_next_record_batch(b, Some(&mut counter)))
        .sum::<Result<usize>>()?;
    let sliced_sum: usize = batches
        .iter()
        .map(RecordBatch::get_sliced_size)
        .sum::<Result<usize>>()?;
    let parent_sum: usize = batches.iter().map(get_record_batch_memory_size).sum();
    let concat_bytes =
        get_reserved_bytes_for_record_batch(&concat_batches(&schema, &batches)?)?;
    // Pool fits `buffered_bytes + sliced_sum`, but is far smaller than
    // `buffered_bytes + parent_sum`.
    let pool_capacity = buffered_bytes + sliced_sum;
    assert!(pool_capacity < buffered_bytes + parent_sum);

    let pool = AdjustablePool::new(pool_capacity);
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(&pool) as Arc<dyn MemoryPool>)
        .build_arc()?;
    let mut sorter = ExternalSorter::new(
        0,
        Arc::clone(&schema),
        ordering,
        256,
        0,
        usize::MAX,
        SpillCompression::Uncompressed,
        &ExecutionPlanMetricsSet::new(),
        Arc::clone(&runtime),
    )?;
    for batch in batches {
        sorter.insert_batch(batch).await?;
    }

    let stream = sorter.sort().await?;
    assert_eq!(pool.state.lock().unwrap().denied, 0);
    assert_eq!(pool.reserved(), concat_bytes);
    drop(sorter);
    let output: Vec<RecordBatch> = stream.try_collect().await?;
    assert_eq!(concat_batches(&schema, &output)?, expected);
    assert_released(&pool, &runtime).await;
    Ok(())
}

/// Shared helper: 6 clones of a descending Int32 batch under a tight
/// `AdjustablePool` that rejects optional concatenation while permitting
/// multi-batch in-memory merge with zero spills and zero unchecked growth.
async fn run_shared_buffer_concat_oom_fallback_case(
    threshold_from_buffered: impl FnOnce(usize) -> usize,
) -> Result<()> {
    let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
    let rows_per_batch = 1024usize;
    let base = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int32Array::from_iter_values(
            (0..rows_per_batch as i32).rev(),
        ))],
    )?;
    let batches = vec![base; 6];
    let ordering: LexOrdering =
        [PhysicalSortExpr::new_default(Arc::new(Column::new("a", 0)))].into();
    let expected = sort_batch(&concat_batches(&schema, &batches)?, &ordering, None)?;

    let mut counter = RecordBatchMemoryCounter::new();
    let buffered_bytes: usize = batches
        .iter()
        .map(|b| get_reserved_bytes_for_next_record_batch(b, Some(&mut counter)))
        .sum::<Result<usize>>()?;
    let concat_bytes =
        get_reserved_bytes_for_record_batch(&concat_batches(&schema, &batches)?)?;
    let single_batch_bytes = get_record_batch_memory_size(&batches[0]);
    let pool_size = buffered_bytes + single_batch_bytes * 2;
    assert!(concat_bytes > pool_size);

    let pool = AdjustablePool::new(pool_size);
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(&pool) as Arc<dyn MemoryPool>)
        .build_arc()?;
    let mut sorter = ExternalSorter::new(
        0,
        Arc::clone(&schema),
        ordering,
        256,
        single_batch_bytes / 2,
        threshold_from_buffered(buffered_bytes),
        SpillCompression::Uncompressed,
        &ExecutionPlanMetricsSet::new(),
        Arc::clone(&runtime),
    )?;
    for batch in batches {
        sorter.insert_batch(batch).await?;
    }

    let stream = sorter.sort().await?;
    assert_eq!(sorter.spill_count(), 0);
    assert!(pool.state.lock().unwrap().denied > 0);
    drop(sorter);
    let output: Vec<RecordBatch> = stream.try_collect().await?;
    assert_eq!(concat_batches(&schema, &output)?, expected);
    assert_released(&pool, &runtime).await;
    Ok(())
}

#[tokio::test]
async fn test_in_mem_sort_in_place_concat_oom_falls_back() -> Result<()> {
    run_shared_buffer_concat_oom_fallback_case(|buffered| buffered * 2).await
}

#[tokio::test]
async fn test_in_mem_sort_coalesce_runs_oom_falls_back() -> Result<()> {
    run_shared_buffer_concat_oom_fallback_case(|buffered| buffered / 2).await
}

/// Optional concatenation must reuse the buffered sorted-copy budget rather
/// than double-reserving it; otherwise a two-key sort that fits in 32 KiB
/// falsely falls back to row-format merge and fails with `ResourcesExhausted`.
#[tokio::test]
async fn test_in_mem_sort_concat_reuses_copy_budget_on_two_keys() -> Result<()> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int32, false),
        Field::new("b", DataType::Int32, false),
    ]));
    let batch = |offset: i32| -> Result<RecordBatch> {
        Ok(RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from_iter_values((offset..offset + 1024).rev())),
                Arc::new(Int32Array::from_iter_values(offset..offset + 1024)),
            ],
        )?)
    };
    let batches = [batch(0)?, batch(1024)?];
    let ordering: LexOrdering = [
        PhysicalSortExpr::new_default(Arc::new(Column::new("a", 0))),
        PhysicalSortExpr::new_default(Arc::new(Column::new("b", 1))),
    ]
    .into();
    let expected = sort_batch(&concat_batches(&schema, &batches)?, &ordering, None)?;
    let pool = AdjustablePool::new(32 * 1024);
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(&pool) as Arc<dyn MemoryPool>)
        .build_arc()?;
    let mut sorter = ExternalSorter::new(
        0,
        Arc::clone(&schema),
        ordering,
        1024,
        0,
        64 * 1024,
        SpillCompression::Uncompressed,
        &ExecutionPlanMetricsSet::new(),
        Arc::clone(&runtime),
    )?;
    for batch in batches {
        sorter.insert_batch(batch).await?;
    }

    let output: Vec<RecordBatch> = sorter.sort().await?.try_collect().await?;
    assert_eq!(pool.state.lock().unwrap().denied, 0);
    assert_eq!(concat_batches(&schema, &output)?, expected);
    drop(sorter);
    assert_released(&pool, &runtime).await;
    Ok(())
}

/// Dropping a coalesced group must release its non-shared reservation
/// immediately so subsequent groups still fit in a tight pool, while keeping
/// shared parent buffers reserved until the last referencing group drops.
#[tokio::test]
async fn test_coalesce_runs_releases_dropped_group_reservation_across_groups()
-> Result<()> {
    let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
    let ordering: LexOrdering =
        [PhysicalSortExpr::new_default(Arc::new(Column::new("a", 0)))].into();

    // Case 1: 4 independent groups of 2 batches each; pool only has headroom
    // for one group's temporary copy at a time.
    let batches: Vec<RecordBatch> = (0..8)
        .map(|g| {
            let start = g * 1024;
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int32Array::from_iter_values(
                    (start..start + 1024).rev(),
                ))],
            )
            .map_err(Into::into)
        })
        .collect::<Result<_>>()?;
    let single_reserved = get_reserved_bytes_for_record_batch(&batches[0])?;
    let single_sliced = batches[0].get_sliced_size()?;
    let group_reserved = single_reserved * 2;
    let group_copy = single_sliced * 2;
    let total_buffered = single_reserved * batches.len();
    let pool = AdjustablePool::new(total_buffered + group_copy);
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(&pool) as Arc<dyn MemoryPool>)
        .build_arc()?;
    let mut sorter = ExternalSorter::new(
        0,
        Arc::clone(&schema),
        ordering.clone(),
        256,
        0,
        group_reserved,
        SpillCompression::Uncompressed,
        &ExecutionPlanMetricsSet::new(),
        Arc::clone(&runtime),
    )?;
    for batch in batches {
        sorter.insert_batch(batch).await?;
    }

    let buffered = std::mem::take(&mut sorter.in_mem_batches);
    let runs = sorter.coalesce_in_mem_batches_into_runs(buffered)?;
    assert_eq!(
        runs.len(),
        4,
        "all 4 groups should coalesce once earlier groups release their reservation"
    );
    assert_eq!(pool.state.lock().unwrap().denied, 0);
    let expected_runs_bytes: usize = runs
        .iter()
        .map(get_reserved_bytes_for_record_batch)
        .sum::<Result<usize>>()?;
    assert_eq!(sorter.used(), expected_runs_bytes);
    drop(runs);
    drop(sorter);
    assert_released(&pool, &runtime).await;

    // Case 2: 4 zero-copy slices of one parent split into 2 groups; the shared
    // parent buffer stays reserved across group 1 and is released after group 2.
    let parent = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int32Array::from_iter_values((0..4096i32).rev()))],
    )?;
    let slices: Vec<RecordBatch> = (0..4).map(|i| parent.slice(i * 1024, 1024)).collect();
    let mut counter = RecordBatchMemoryCounter::new();
    let first_group_bytes: usize = slices[..2]
        .iter()
        .map(|b| get_reserved_bytes_for_next_record_batch(b, Some(&mut counter)))
        .sum::<Result<usize>>()?;
    let second_group_bytes: usize = slices[2..]
        .iter()
        .map(|b| get_reserved_bytes_for_next_record_batch(b, Some(&mut counter)))
        .sum::<Result<usize>>()?;
    let total_sliced_buffered = first_group_bytes + second_group_bytes;
    let slice_group_copy: usize = slices[..2]
        .iter()
        .map(RecordBatch::get_sliced_size)
        .sum::<Result<usize>>()?;
    // Peak occurs during group 2: group 1's merged run + shared parent + group 2's
    // sliced budget + group 2's temporary copy.
    let shared_pool = AdjustablePool::new(total_sliced_buffered + slice_group_copy * 3);
    let shared_runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(&shared_pool) as Arc<dyn MemoryPool>)
        .build_arc()?;
    let mut shared_sorter = ExternalSorter::new(
        0,
        Arc::clone(&schema),
        ordering,
        256,
        0,
        first_group_bytes,
        SpillCompression::Uncompressed,
        &ExecutionPlanMetricsSet::new(),
        Arc::clone(&shared_runtime),
    )?;
    for slice in slices {
        shared_sorter.insert_batch(slice).await?;
    }
    let buffered = std::mem::take(&mut shared_sorter.in_mem_batches);
    let runs = shared_sorter.coalesce_in_mem_batches_into_runs(buffered)?;
    assert_eq!(runs.len(), 2);
    assert_eq!(shared_pool.state.lock().unwrap().denied, 0);
    let expected_shared_runs_bytes: usize = runs
        .iter()
        .map(get_reserved_bytes_for_record_batch)
        .sum::<Result<usize>>()?;
    assert_eq!(shared_sorter.used(), expected_shared_runs_bytes);
    // Peak while group 1 was merged must have retained the shared parent still
    // referenced by group 2, so peak strictly exceeds the final footprint.
    assert!(shared_pool.state.lock().unwrap().peak > expected_shared_runs_bytes);
    drop(runs);
    drop(shared_sorter);
    assert_released(&shared_pool, &shared_runtime).await;

    // Case 3: a smaller-capacity buffer sharing the start address of a dropped
    // larger-capacity batch must not leave the tracker's historical max
    // capacity reserved past what `sort_run_sizes` splits.
    let data = bytes::Bytes::from(vec![0u8; 16 * 1024]);
    let large = arrow::buffer::Buffer::from(data.clone());
    let small = arrow::buffer::Buffer::from(data.slice(..4 * 1024));
    assert_eq!(large.data_ptr(), small.data_ptr());
    let b1 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int32Array::new(
            arrow::buffer::ScalarBuffer::new(large, 0, 4096),
            None,
        ))],
    )?;
    let b2 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int32Array::from(vec![0i32; 1024]))],
    )?;
    let b3 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int32Array::new(
            arrow::buffer::ScalarBuffer::new(small, 0, 1024),
            None,
        ))],
    )?;
    let mixed_ordering: LexOrdering =
        [PhysicalSortExpr::new_default(Arc::new(Column::new("a", 0)))].into();
    let mixed_pool = AdjustablePool::new(68 * 1024);
    let mixed_runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(&mixed_pool) as Arc<dyn MemoryPool>)
        .build_arc()?;
    let mut mixed_sorter = ExternalSorter::new(
        0,
        Arc::clone(&schema),
        mixed_ordering,
        256,
        0,
        40 * 1024,
        SpillCompression::Uncompressed,
        &ExecutionPlanMetricsSet::new(),
        Arc::clone(&mixed_runtime),
    )?;
    for batch in [b1, b2, b3] {
        mixed_sorter.insert_batch(batch).await?;
    }
    let buffered = std::mem::take(&mut mixed_sorter.in_mem_batches);
    let runs = mixed_sorter.coalesce_in_mem_batches_into_runs(buffered)?;
    assert_eq!(runs.len(), 2);
    let (sizes, shared_input_size) = mixed_sorter.sort_run_sizes(&runs)?;
    let split_total: usize = shared_input_size.unwrap_or(0) + sizes.iter().sum::<usize>();
    assert_eq!(mixed_sorter.used(), split_total);
    drop(runs);
    drop(mixed_sorter);
    assert_released(&mixed_pool, &mixed_runtime).await;
    Ok(())
}

#[derive(Debug)]
struct FailingTryGrowPool {
    fail_on_call: usize,
    wrapped_oom: bool,
    state: Mutex<(usize, usize)>,
}

impl FailingTryGrowPool {
    fn new(fail_on_call: usize, wrapped_oom: bool) -> Arc<Self> {
        Arc::new(Self {
            fail_on_call,
            wrapped_oom,
            state: Mutex::new((0, 0)),
        })
    }
}

impl Display for FailingTryGrowPool {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "FailingTryGrowPool")
    }
}

impl MemoryPool for FailingTryGrowPool {
    fn name(&self) -> &str {
        "FailingTryGrowPool"
    }

    fn grow(&self, _: &MemoryReservation, additional: usize) {
        self.state.lock().unwrap().0 += additional;
    }

    fn shrink(&self, _: &MemoryReservation, shrink: usize) {
        self.state.lock().unwrap().0 -= shrink;
    }

    fn try_grow(&self, _: &MemoryReservation, additional: usize) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        state.1 += 1;
        if state.1 == self.fail_on_call {
            return if self.wrapped_oom {
                Err(DataFusionError::ResourcesExhausted("pool full".into())
                    .context("wrapped oom"))
            } else {
                Err(DataFusionError::Internal("unexpected pool error".into()))
            };
        }
        state.0 += additional;
        Ok(())
    }

    fn reserved(&self) -> usize {
        self.state.lock().unwrap().0
    }
}

#[test]
fn test_try_concat_batches_handles_wrapped_oom_and_propagates_non_oom() -> Result<()> {
    let batches = [
        record_batch!(("a", Int32, [1, 2]))?,
        record_batch!(("a", Int32, [3, 4]))?,
    ];
    let schema = batches[0].schema();

    for wrapped_oom in [true, false] {
        let pool = FailingTryGrowPool::new(1, wrapped_oom);
        let mut reservation = MemoryConsumer::new("test")
            .register(&(Arc::clone(&pool) as Arc<dyn MemoryPool>));
        reservation.grow(100);

        let res = try_concat_batches_with_reservation(
            &schema,
            &batches,
            &mut reservation,
            |merged| {
                // Force `try_grow` inside `try_resize`.
                Ok(get_reserved_bytes_for_record_batch(merged)? + 10_000)
            },
        );
        if wrapped_oom {
            assert!(res?.is_none());
        } else {
            assert!(matches!(res.unwrap_err(), DataFusionError::Internal(_)));
        }
        assert_eq!(reservation.size(), 100);
        assert_eq!(pool.reserved(), 100);
    }

    Ok(())
}

#[tokio::test]
async fn test_disabled_spilling_does_not_reserve_merge_workspace() -> Result<()> {
    let (batches, ordering) = aliased_batches()?;
    let schema = batches[0].schema();
    let expected = sort_batch(&concat_batches(&schema, &batches)?, &ordering, None)?;
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(16 * 1024));
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(&pool))
        .with_disk_manager_builder(
            DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled),
        )
        .build_arc()?;
    let mut sorter = ExternalSorter::new(
        0,
        Arc::clone(&schema),
        ordering,
        64,
        10 * 1024 * 1024, // Must not be acquired when spilling is disabled.
        0,
        SpillCompression::Uncompressed,
        &ExecutionPlanMetricsSet::new(),
        runtime,
    )?;
    assert_eq!(pool.reserved(), 0);
    for batch in batches {
        sorter.insert_batch(batch).await?;
    }
    assert_eq!(sorter.merge_reservation_size(), 0);
    let stream = sorter.sort().await?;
    drop(sorter);
    let output: Vec<RecordBatch> = stream.try_collect().await?;
    assert_eq!(concat_batches(&schema, &output)?, expected);
    assert_eq!(pool.reserved(), 0);
    Ok(())
}

async fn check_chunked_string_view_workspace(during_spill: bool) -> Result<()> {
    let options = ExecutionOptions::default();
    let rows = 4096;
    let batch_size = 1024;
    let batch_count = if during_spill { 3 } else { 2 };
    let schema = Arc::new(Schema::new(vec![Field::new(
        "key",
        DataType::Utf8View,
        false,
    )]));
    let batches = (0..batch_count)
        .map(|batch_id| {
            let values: ArrayRef =
                Arc::new(StringViewArray::from_iter_values((0..rows).rev().map(
                    |i| format!("row-{:08}-{}", batch_id * rows + i, "x".repeat(87)),
                )));
            RecordBatch::try_new(Arc::clone(&schema), vec![values])
        })
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let ordering: LexOrdering = [PhysicalSortExpr::new_default(Arc::new(Column::new(
        "key", 0,
    )))]
    .into();
    let input_bytes = batches[..2]
        .iter()
        .map(get_reserved_bytes_for_record_batch)
        .collect::<Result<Vec<_>>>()?
        .into_iter()
        .sum::<usize>();
    assert!(input_bytes > options.sort_in_place_threshold_bytes);

    // Every chunk retains the long-string buffers. The ordinary sort
    // reservation must grow even though all input was already reserved.
    let sorted_bytes = sort_batch_chunked(&batches[0], &ordering, batch_size)?
        .iter()
        .map(get_record_batch_memory_size)
        .sum::<usize>();
    assert!(sorted_bytes > get_reserved_bytes_for_record_batch(&batches[0])?);

    // Leave no unreserved capacity: the sort must be able to use its workspace.
    let capacity = options.sort_spill_reservation_bytes + input_bytes;
    let pool = AdjustablePool::new(capacity);
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(&pool) as Arc<dyn MemoryPool>)
        .build_arc()?;
    let mut sorter = ExternalSorter::new(
        0,
        Arc::clone(&schema),
        ordering.clone(),
        batch_size,
        options.sort_spill_reservation_bytes,
        options.sort_in_place_threshold_bytes,
        options.spill_compression,
        &ExecutionPlanMetricsSet::new(),
        Arc::clone(&runtime),
    )?;
    for batch in &batches[..2] {
        sorter.insert_batch(batch.clone()).await?;
    }
    assert_eq!(pool.reserved(), capacity);
    assert!(!sorter.spilled_before());
    if during_spill {
        sorter.insert_batch(batches[2].clone()).await?;
        assert!(pool.state.lock().unwrap().denied > 0);
        assert!(sorter.spilled_before());
    }

    let stream = sorter.sort().await?;
    drop(sorter);
    let output: Vec<RecordBatch> = stream.try_collect().await?;
    let actual = concat_batches(&schema, &output)?;
    let expected = sort_batch(&concat_batches(&schema, &batches)?, &ordering, None)?;
    assert_eq!(actual, expected);
    assert_eq!(actual.num_rows(), batch_count * rows);
    assert_released(&pool, &runtime).await;
    Ok(())
}

#[tokio::test]
async fn test_chunked_string_view_final_sort_can_use_workspace() -> Result<()> {
    check_chunked_string_view_workspace(false).await
}

#[tokio::test]
async fn test_chunked_string_view_spill_can_use_workspace() -> Result<()> {
    check_chunked_string_view_workspace(true).await
}

/// Prepared runs retain their workspace loans until merging starts. The loans
/// they return as the merge takes their batches cover the merge's batches, and
/// the cursors take nothing more, since the key column is part of each batch.
async fn check_sort_preparation_workspace(consume_output: bool) -> Result<()> {
    let batch_size = 1024;
    let values: ArrayRef = Arc::new(StringViewArray::from_iter_values(
        (0..4096)
            .rev()
            .map(|i| format!("row-{i:08}-{}", "x".repeat(87))),
    ));
    let batch = RecordBatch::try_from_iter([("key", values)])?;
    let ordering: LexOrdering = [PhysicalSortExpr::new_default(Arc::new(Column::new(
        "key", 0,
    )))]
    .into();
    let input_bytes = get_reserved_bytes_for_record_batch(&batch)?;
    let sorted_batches = sort_batch_chunked(&batch, &ordering, batch_size)?;
    // Each StringView output chunk retains the shared string buffers.
    // Summing the per-batch estimates counts those buffers once per chunk.
    let sorted_bytes = sorted_batches
        .iter()
        .map(get_record_batch_memory_size)
        .sum::<usize>();
    let loan_per_run = sorted_bytes - input_bytes;
    let first_bytes = get_record_batch_memory_size(&sorted_batches[0]);
    assert!(loan_per_run > first_bytes);
    // Both full loans fit before merging; only one extra batch fits beside them.
    let workspace = 2 * loan_per_run + first_bytes;
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::new(GreedyMemoryPool::new(2 * input_bytes + workspace)))
        .build_arc()?;
    let mut sorter = ExternalSorter::new(
        0,
        batch.schema(),
        ordering.clone(),
        batch_size,
        workspace,
        0,
        SpillCompression::Uncompressed,
        &ExecutionPlanMetricsSet::new(),
        Arc::clone(&runtime),
    )?;
    sorter.insert_batch(batch.clone()).await?;
    sorter.insert_batch(batch.clone()).await?;
    sorter.merge_reservation.free();
    let stream = sorter.in_mem_sort_stream(false, false).await?;
    // Verify every sort task exits before merging. Tokio can update its task
    // count shortly after the join completes.
    tokio::time::timeout(Duration::from_secs(5), async {
        while tokio::runtime::Handle::current()
            .metrics()
            .num_alive_tasks()
            != 0
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("sort jobs must finish before merging");
    // Temporarily borrow the unused workspace: both runs hold their full loans,
    // leaving only the extra batch. Dropping the temporary returns it immediately.
    assert_eq!(sorter.merge_pool.borrow(usize::MAX).size(), first_bytes);
    if consume_output {
        let output: Vec<RecordBatch> = stream.try_collect().await?;
        let expected = sort_batch(
            &concat_batches(&batch.schema(), &[batch.clone(), batch.clone()])?,
            &ordering,
            None,
        )?;
        assert_eq!(concat_batches(&batch.schema(), &output)?, expected);
    } else {
        drop(stream);
    }
    drop(sorter);
    assert_eq!(runtime.memory_pool.reserved(), 0);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_sort_preparation_retains_workspace_until_drop() -> Result<()> {
    check_sort_preparation_workspace(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_sort_merge_fits_in_returned_workspace() -> Result<()> {
    check_sort_preparation_workspace(true).await
}

async fn check_sort_preparation_keeps_output_reserved() -> Result<()> {
    let parent = RecordBatch::try_from_iter([(
        "key",
        Arc::new(Int64Array::from_iter_values((0..8 * 4096).rev())) as ArrayRef,
    )])?;
    // All runs share one input buffer, which must be reserved only once.
    let batches = (0..8)
        .map(|run| parent.slice(run * 4096, 4096))
        .collect::<Vec<_>>();
    let ordering: LexOrdering = [PhysicalSortExpr::new_default(Arc::new(Column::new(
        "key", 0,
    )))]
    .into();
    let input_bytes = get_reserved_bytes_for_record_batch(&parent)?;
    let sorted_bytes =
        get_record_batch_memory_size(&sort_batch(&batches[0], &ordering, None)?)
            * batches.len();
    // Reserve the merge's cursor memory alongside the sorted batches.
    let merge_workspace = sorted_bytes;
    let capacity = input_bytes + merge_workspace;
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::new(GreedyMemoryPool::new(capacity)))
        .build_arc()?;
    let mut sorter = ExternalSorter::new(
        0,
        batches[0].schema(),
        ordering.clone(),
        8192,
        merge_workspace,
        0,
        SpillCompression::Uncompressed,
        &ExecutionPlanMetricsSet::new(),
        Arc::clone(&runtime),
    )?;
    for batch in &batches {
        sorter.insert_batch(batch.clone()).await?;
    }
    sorter.merge_reservation.free();
    let stream = sorter.in_mem_sort_stream(false, false).await?;
    // Every run is sorted and has dropped its input, whose memory the merge's
    // cursors can now take
    for batch in &batches {
        assert_eq!(Arc::strong_count(batch.column(0)), 1);
    }
    // The sorted runs hand their shared input over to the merge
    assert_eq!(
        runtime.memory_pool.reserved(),
        get_record_batch_memory_size(&parent) + sorted_bytes + merge_workspace
    );

    // Another consumer takes all free memory, while prepared batches, their
    // input and merge workspace remain reserved for this sort.
    let other = MemoryConsumer::new("other").register(&runtime.memory_pool);
    other.try_grow(capacity - runtime.memory_pool.reserved())?;
    let output: Vec<RecordBatch> = stream.try_collect().await?;
    let expected = sort_batch(
        &concat_batches(&batches[0].schema(), &batches)?,
        &ordering,
        None,
    )?;
    assert_eq!(concat_batches(&batches[0].schema(), &output)?, expected);
    drop(sorter);
    drop(other);
    assert_eq!(runtime.memory_pool.reserved(), 0);
    Ok(())
}

#[tokio::test]
async fn test_sort_preparation_keeps_output_reserved() -> Result<()> {
    check_sort_preparation_keeps_output_reserved().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_sort_preparation_keeps_output_reserved_multithreaded() -> Result<()> {
    check_sort_preparation_keeps_output_reserved().await
}

/// Runs that output several batches hand each batch, and room for the merge's
/// cursors, over to the merge, so the merge completes while another consumer
/// takes all free memory and every byte the sort releases. The cursors hold
/// memory of their own: two keys merge in the row format, and a computed key
/// is evaluated for each batch.
async fn check_sort_merge_keeps_run_batches_reserved() -> Result<()> {
    let rows: i64 = 4096;
    let a_b: LexOrdering = [
        PhysicalSortExpr::new_default(Arc::new(Column::new("a", 0))),
        PhysicalSortExpr::new_default(Arc::new(Column::new("b", 1))),
    ]
    .into();
    let int_keys = |run: i64| -> Vec<(&'static str, ArrayRef)> {
        vec![
            (
                "a",
                Arc::new(Int64Array::from_iter_values(
                    (0..rows).map(|i| (i * 7 + run) % rows),
                )),
            ),
            ("b", Arc::new(Int64Array::from_iter_values((0..rows).rev()))),
        ]
    };
    // A payload makes each batch larger than its keys
    check_merge_keeps_run_batches_reserved(&a_b, |run| {
        let payload =
            FixedSizeBinaryArray::try_from_iter((0..rows).map(|i| [i as u8; 64]))?;
        Ok([int_keys(run), vec![("c", Arc::new(payload) as ArrayRef)]].concat())
    })
    .await?;
    // Encoded keys are larger than the batch
    check_merge_keeps_run_batches_reserved(&a_b, |run| Ok(int_keys(run))).await?;
    // The row format pads strings, so their keys are larger than their bytes
    check_merge_keeps_run_batches_reserved(&a_b, |run| {
        let strings = |values: Vec<i64>| -> ArrayRef {
            Arc::new(StringArray::from_iter_values(
                values.into_iter().map(|v| format!("{v:040}")),
            ))
        };
        Ok(vec![
            (
                "a",
                strings((0..rows).map(|i| (i * 7 + run) % rows).collect()),
            ),
            ("b", strings((0..rows).rev().collect())),
        ])
    })
    .await?;
    // Zero-copy slices of one batch, as an aggregate emits, share their input,
    // and each run reserves only its sorted copy. The input goes to the merge
    // once all runs are sorted.
    let a: ArrayRef = Arc::new(Int64Array::from_iter_values(
        (0..4 * rows).map(|i| (i * 7919) % (4 * rows)),
    ));
    let b: ArrayRef = Arc::new(Int64Array::from_iter_values((0..4 * rows).rev()));
    check_merge_keeps_run_batches_reserved(&a_b, |run| {
        let (start, len) = ((run * rows) as usize, rows as usize);
        Ok(vec![("a", a.slice(start, len)), ("b", b.slice(start, len))])
    })
    .await?;
    // The merge reserves the computed key of each run's current batch, and the
    // runs hand over room for it only with their first batch
    let cast_a = Arc::new(CastExpr::new(
        Arc::new(Column::new("a", 0)),
        DataType::Float64,
        None,
    ));
    check_merge_keeps_run_batches_reserved(
        &[PhysicalSortExpr::new_default(cast_a)].into(),
        |run| {
            let a =
                Int64Array::from_iter_values((0..rows).map(|i| (i * 7) % rows * 4 + run));
            Ok(vec![("a", Arc::new(a) as ArrayRef)])
        },
    )
    .await
}

#[tokio::test]
async fn test_sort_merge_keeps_run_batches_reserved() -> Result<()> {
    check_sort_merge_keeps_run_batches_reserved().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_sort_merge_keeps_run_batches_reserved_multithreaded() -> Result<()> {
    check_sort_merge_keeps_run_batches_reserved().await
}

/// Outside a multithreaded runtime, a run sorts when the merge polls it, so one
/// whose sorted batches each count all of its view data can borrow what earlier
/// runs handed over.
#[tokio::test]
async fn test_large_run_borrows_what_earlier_runs_hand_over() -> Result<()> {
    let batch = |start: i64, rows: i64| -> Result<RecordBatch> {
        let keys = Int64Array::from_iter_values((start..start + rows).rev());
        let views =
            StringViewArray::from_iter_values((0..rows).map(|i| format!("{i:064}")));
        Ok(RecordBatch::try_from_iter([
            ("k", Arc::new(keys) as ArrayRef),
            ("v", Arc::new(views) as ArrayRef),
        ])?)
    };
    let mut batches = (0..8)
        .map(|run| batch(run * 128, 128))
        .collect::<Result<Vec<_>>>()?;
    batches.push(batch(1024, 512)?);
    let buffered = batches
        .iter()
        .map(get_reserved_bytes_for_record_batch)
        .sum::<Result<usize>>()?;
    // Enough only if the large run can borrow what earlier runs handed over
    let pool = AdjustablePool::new(buffered + 70_000);
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(&pool) as Arc<dyn MemoryPool>)
        .build_arc()?;
    let ordering: LexOrdering =
        [PhysicalSortExpr::new_default(Arc::new(Column::new("k", 0)))].into();
    let mut sorter = ExternalSorter::new(
        0,
        batches[0].schema(),
        ordering.clone(),
        128,
        0,
        0,
        SpillCompression::Uncompressed,
        &ExecutionPlanMetricsSet::new(),
        Arc::clone(&runtime),
    )?;
    for batch in &batches {
        sorter.insert_batch(batch.clone()).await?;
    }
    let output: Vec<RecordBatch> = sorter.sort().await?.try_collect().await?;
    let input = concat_batches(&batches[0].schema(), &batches)?;
    assert_eq!(
        concat_batches(&input.schema(), &output)?,
        sort_batch(&input, &ordering, None)?
    );
    drop(sorter);
    assert_released(&pool, &runtime).await;
    Ok(())
}

/// Sorts 4 runs of 4 batches each of `columns(run)` on the unique keys
/// `ordering`, and checks that the merge keeps every sorted batch reserved and
/// needs no memory from the pool, see [`AdjustablePool::take_freed`].
async fn check_merge_keeps_run_batches_reserved(
    ordering: &LexOrdering,
    columns: impl Fn(i64) -> Result<Vec<(&'static str, ArrayRef)>>,
) -> Result<()> {
    let batch_size = 1024;
    let batches = (0..4)
        .map(|run| Ok(RecordBatch::try_from_iter(columns(run)?)?))
        .collect::<Result<Vec<_>>>()?;
    let mut sorted_bytes = 0;
    for batch in &batches {
        for sorted in sort_batch_chunked(batch, ordering, batch_size)? {
            sorted_bytes += get_record_batch_memory_size(&sorted);
        }
    }
    let pool = AdjustablePool::new(4 * sorted_bytes);
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(&pool) as Arc<dyn MemoryPool>)
        .build_arc()?;
    let mut sorter = ExternalSorter::new(
        0,
        batches[0].schema(),
        ordering.clone(),
        batch_size,
        0,
        0,
        SpillCompression::Uncompressed,
        &ExecutionPlanMetricsSet::new(),
        Arc::clone(&runtime),
    )?;
    for batch in &batches {
        sorter.insert_batch(batch.clone()).await?;
    }
    let mut stream = sorter.sort().await?;
    pool.take_freed(true);

    let mut output = vec![stream.try_next().await?.expect("output")];
    // The merge holds the first batch of each run, and the runs hold the rest.
    // The runs returned what the cursors did not take of their sorting
    // reservations, which hold about twice their sorted batches.
    let reserved = pool.reserved();
    assert!(
        (sorted_bytes..2 * sorted_bytes).contains(&reserved),
        "{reserved} reserved for {sorted_bytes} sorted"
    );
    while let Some(batch) = stream.try_next().await? {
        output.push(batch);
    }
    // Every batch has left the sorter
    assert_eq!(pool.reserved(), 0);
    let input = concat_batches(&batches[0].schema(), &batches)?;
    assert_eq!(
        concat_batches(&input.schema(), &output)?,
        sort_batch(&input, ordering, None)?
    );
    drop(stream);
    drop(sorter);
    assert_released(&pool, &runtime).await;
    Ok(())
}

/// Merging sorted runs in the row format holds the keys of every run's current
/// batch. Two `Int32` keys encode to 18 bytes per row against 8 bytes in the
/// batches, and a single `FixedSizeBinary(16)` key and two long `Utf8View` keys
/// also encode to more than their runs, so merging full-size runs needs more
/// memory than the sort reserves while buffering them. The payloads make runs
/// larger than their keys or keep buffers shared after sorting, so these runs
/// keep `batch_size` and must not be charged once per batch either.
async fn check_merge_keys_larger_than_batches() -> Result<()> {
    let rows = 8192;
    let int_keys = |batch: i32| -> Vec<ArrayRef> {
        vec![
            Arc::new(Int32Array::from_iter_values(
                (0..rows).map(|i| (i * 31 + batch) % 1000),
            )),
            Arc::new(Int32Array::from_iter_values((0..rows).rev())),
        ]
    };
    let int_fields = [("a", DataType::Int32), ("b", DataType::Int32)];
    check_merge_keys(&int_fields, 2, 16, true, |batch| Ok(int_keys(batch))).await?;
    // Longer than 12 bytes, so views keep them in data buffers.
    let strings = |batch: i32| -> StringArray {
        (0..rows)
            .map(|i| Some(format!("{batch}-{i:0>64}")))
            .collect()
    };
    let dictionary =
        DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
    for payload in [DataType::Utf8View, dictionary] {
        let fields = [&int_fields[..], &[("c", payload.clone())]].concat();
        // Runs of this `Utf8View` payload are not split, as on `main`
        let within_pool = payload != DataType::Utf8View;
        check_merge_keys(&fields, 2, 16, within_pool, |batch| {
            let payload = cast(&strings(batch), &payload)?;
            Ok([int_keys(batch), vec![payload]].concat())
        })
        .await?;
    }
    // Views into 1024 dictionary values share their bytes, as a
    // dictionary-encoded Parquet column produces. A computed key without a
    // fixed width counts as larger than the run, so only the shared views keep
    // these runs at `batch_size`. Sorting the buffered batches before a spill
    // grows past the pool, on `main` too.
    let fields = [&int_fields[..], &[("c", DataType::Utf8View)]].concat();
    let a: Arc<dyn PhysicalExpr> = Arc::new(Column::new("a", 0));
    let keys = vec![
        Arc::new(CastExpr::new(a, DataType::Utf8, None)) as Arc<dyn PhysicalExpr>,
        Arc::new(Column::new("b", 1)),
    ];
    check_merge_exprs(&fields, keys, 16, false, |batch| {
        let values: StringArray = (0..1024)
            .map(|v| Some(format!("{batch:>4}-{v:0>59}")))
            .collect();
        let keys =
            Int32Array::from_iter_values((0..rows).map(|i| (i * 7 + batch) % 1024));
        let views = cast(
            &DictionaryArray::try_new(keys, Arc::new(values))?,
            &DataType::Utf8View,
        )?;
        Ok([int_keys(batch), vec![views]].concat())
    })
    .await?;
    // Batches that do not overlap, so a merged batch takes the strings of
    // several split batches of one run, in as many buffers.
    let view_keys = [("a", DataType::Utf8View), ("b", DataType::Utf8View)];
    check_merge_keys(&view_keys, 2, 8, true, |batch| {
        let keys = |key: &str| -> Result<ArrayRef> {
            let strings: StringArray = (0..rows)
                .rev()
                .map(|i| Some(format!("{batch:0>4}{key}{i:0>61}")))
                .collect();
            Ok(cast(&strings, &DataType::Utf8View)?)
        };
        Ok(vec![keys("a")?, keys("b")?])
    })
    .await?;
    check_merge_keys(
        &[("k", DataType::FixedSizeBinary(16))],
        1,
        16,
        true,
        |batch| {
            let keys = (0..rows).map(|i| u128::from(((i * 31 + batch) % 1000) as u32));
            let keys = FixedSizeBinaryArray::try_from_iter(keys.map(u128::to_be_bytes))?;
            Ok(vec![Arc::new(keys)])
        },
    )
    .await
}

/// Sorts 64 batches of `columns` by the first `keys` fields with room to buffer
/// `buffered` of them, then checks the spilled output and that all memory is
/// released. Unless `within_pool`, the pool may have been exceeded by an
/// unchecked `grow`.
async fn check_merge_keys(
    fields: &[(&str, DataType)],
    keys: usize,
    buffered: usize,
    within_pool: bool,
    columns: impl Fn(i32) -> Result<Vec<ArrayRef>>,
) -> Result<()> {
    let keys = (0..keys)
        .map(|i| Arc::new(Column::new(fields[i].0, i)) as Arc<dyn PhysicalExpr>)
        .collect();
    check_merge_exprs(fields, keys, buffered, within_pool, columns).await
}

/// Like [`check_merge_keys`], sorting by `keys`.
async fn check_merge_exprs(
    fields: &[(&str, DataType)],
    keys: Vec<Arc<dyn PhysicalExpr>>,
    buffered: usize,
    within_pool: bool,
    columns: impl Fn(i32) -> Result<Vec<ArrayRef>>,
) -> Result<()> {
    let schema = Arc::new(Schema::new(
        fields
            .iter()
            .map(|(name, data_type)| Field::new(*name, data_type.clone(), false))
            .collect::<Vec<_>>(),
    ));
    let batches = (0..64)
        .map(|batch| Ok(RecordBatch::try_new(Arc::clone(&schema), columns(batch)?)?))
        .collect::<Result<Vec<_>>>()?;
    let ordering = LexOrdering::new(keys.into_iter().map(PhysicalSortExpr::new_default))
        .expect("at least one sort key");
    let capacity =
        MERGE_BYTES + buffered * get_reserved_bytes_for_record_batch(&batches[0])?;
    let pool = AdjustablePool::new(capacity);
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(&pool) as Arc<dyn MemoryPool>)
        .build_arc()?;
    let mut sorter = ExternalSorter::new(
        0,
        Arc::clone(&schema),
        ordering.clone(),
        batches[0].num_rows(),
        MERGE_BYTES,
        0,
        SpillCompression::Uncompressed,
        &ExecutionPlanMetricsSet::new(),
        Arc::clone(&runtime),
    )?;
    for batch in &batches {
        sorter.insert_batch(batch.clone()).await?;
    }
    assert!(sorter.spilled_before());
    let output: Vec<RecordBatch> = sorter.sort().await?.try_collect().await?;
    let expected = sort_batch(&concat_batches(&schema, &batches)?, &ordering, None)?;
    assert_eq!(concat_batches(&schema, &output)?, expected);
    drop(sorter);
    if within_pool {
        assert_released(&pool, &runtime).await;
    } else {
        wait_until_released(&pool, &runtime).await;
    }
    Ok(())
}

#[tokio::test]
async fn test_merge_keys_larger_than_batches() -> Result<()> {
    check_merge_keys_larger_than_batches().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_merge_keys_larger_than_batches_multithreaded() -> Result<()> {
    check_merge_keys_larger_than_batches().await
}

/// Only runs whose encoded keys are larger than the run are split.
#[test]
fn test_merge_run_batch_size_follows_key_size() -> Result<()> {
    let batch_size = 8192;
    let rows = batch_size as i32;
    // Sorts by `first`, then `b`
    let check = |first: Arc<dyn PhysicalExpr>,
                 payload: Option<ArrayRef>,
                 expected: usize|
     -> Result<()> {
        let mut columns: Vec<(&str, ArrayRef)> = vec![
            ("a", Arc::new(Int64Array::from_iter_values(0..rows as i64))),
            ("b", Arc::new(Int64Array::from_iter_values(0..rows as i64))),
        ];
        columns.extend(payload.map(|payload| ("c", payload)));
        let batch = RecordBatch::try_from_iter(columns)?;
        let b: Arc<dyn PhysicalExpr> = Arc::new(Column::new("b", 1));
        let ordering =
            LexOrdering::new([first, b].into_iter().map(PhysicalSortExpr::new_default))
                .expect("two sort keys");
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_limit(1024 * 1024 * 1024, 1.0)
            .build_arc()?;
        let sorter = ExternalSorter::new(
            0,
            batch.schema(),
            ordering,
            batch_size,
            0,
            0,
            SpillCompression::Uncompressed,
            &ExecutionPlanMetricsSet::new(),
            runtime,
        )?;
        assert_eq!(sorter.merge_run_batch_size(&batch)?, expected);
        Ok(())
    };
    let a = || Arc::new(Column::new("a", 0)) as Arc<dyn PhysicalExpr>;
    // Encoded keys: 26 bytes a row, against 16 bytes a row
    check(a(), None, batch_size / 8)?;
    // Against 16 + 16 bytes a row: inlined views add more than the keys need
    let short: StringViewArray = (0..rows).map(|i| Some(format!("{i}"))).collect();
    check(a(), Some(Arc::new(short)), batch_size)?;
    // Against 16 + 16 + 64 bytes a row
    let long: StringViewArray = (0..rows).map(|i| Some(format!("{i:0>64}"))).collect();
    let long: ArrayRef = Arc::new(long);
    check(a(), Some(Arc::clone(&long)), batch_size)?;
    // A computed key is sized from its type if that has a fixed width, and
    // otherwise counts as larger than the run
    let cast = |to| Arc::new(CastExpr::new(a(), to, None)) as Arc<dyn PhysicalExpr>;
    check(cast(DataType::Int64), Some(Arc::clone(&long)), batch_size)?;
    check(cast(DataType::Utf8), Some(long), batch_size / 8)
}

#[tokio::test]
async fn test_single_batch_spill_preserves_workspace_after_limit_decreases() -> Result<()>
{
    let rows = 4096;
    let batch_size = 1024;
    let schema = Arc::new(Schema::new(vec![Field::new(
        "key",
        DataType::Utf8View,
        false,
    )]));
    let batches = [rows, rows - batch_size]
        .into_iter()
        .enumerate()
        .map(|(batch_id, batch_rows)| {
            let values: ArrayRef = Arc::new(StringViewArray::from_iter_values(
                (0..batch_rows).rev().map(|i| {
                    format!("row-{:08}-{}", batch_id * rows + i, "x".repeat(87))
                }),
            ));
            RecordBatch::try_new(Arc::clone(&schema), vec![values])
        })
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let ordering: LexOrdering = [PhysicalSortExpr::new_default(Arc::new(Column::new(
        "key", 0,
    )))]
    .into();
    let input_bytes = batches
        .iter()
        .map(get_reserved_bytes_for_record_batch)
        .collect::<Result<Vec<_>>>()?;
    let sorted_bytes = batches
        .iter()
        .map(|batch| {
            Ok(sort_batch_chunked(batch, &ordering, batch_size)?
                .iter()
                .map(get_record_batch_memory_size)
                .sum::<usize>())
        })
        .collect::<Result<Vec<_>>>()?;
    assert!(sorted_bytes[0] > input_bytes[0]);
    assert!(sorted_bytes[1] > input_bytes[1]);
    let workspace = sorted_bytes[0] - input_bytes[0];
    assert!(sorted_bytes[1] - input_bytes[1] <= workspace);
    let capacity = workspace + input_bytes[0];
    let reduced_limit = workspace + input_bytes[1];
    // Both spills need a workspace loan. The first sorted batch cannot be
    // charged to the execution pool if its workspace is released and regranted.
    assert!(reduced_limit < sorted_bytes[0]);

    let pool = AdjustablePool::new(capacity);
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(&pool) as Arc<dyn MemoryPool>)
        .build_arc()?;
    let mut sorter = ExternalSorter::new(
        0,
        Arc::clone(&schema),
        ordering.clone(),
        batch_size,
        workspace,
        0,
        SpillCompression::Uncompressed,
        &ExecutionPlanMetricsSet::new(),
        Arc::clone(&runtime),
    )?;
    sorter.insert_batch(batches[0].clone()).await?;
    assert_eq!(pool.reserved(), capacity);
    assert_eq!(sorter.in_mem_batches.len(), 1);
    assert!(!sorter.spilled_before());

    pool.set_limit(reduced_limit);
    sorter.insert_batch(batches[1].clone()).await?;
    assert_eq!(sorter.finished_spill_files.len(), 1);
    assert_eq!(sorter.in_mem_batches.len(), 1);
    assert_eq!(pool.reserved(), reduced_limit);

    // Finalizing the sort must spill its one remaining input using the same
    // workspace, then merge both files within the reduced memory limit.
    let spill_count = sorter.metrics.spill_metrics.spill_file_count.clone();
    let stream = sorter.sort().await?;
    drop(sorter);
    let output: Vec<RecordBatch> = stream.try_collect().await?;
    assert_eq!(spill_count.value(), 2);
    assert!(output.iter().all(|batch| batch.num_rows() <= batch_size));
    let actual = concat_batches(&schema, &output)?;
    let expected = sort_batch(&concat_batches(&schema, &batches)?, &ordering, None)?;
    assert_eq!(actual, expected);
    assert_eq!(actual.num_rows(), 2 * rows - batch_size);
    assert_released(&pool, &runtime).await;
    Ok(())
}

#[tokio::test]
async fn test_chunked_dictionary_sort_can_use_workspace_with_defaults() -> Result<()> {
    let options = ExecutionOptions::default();
    let rows = 32_768;
    let schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Int64, false),
        Field::new(
            "payload",
            DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8)),
            false,
        ),
    ]));
    let values: ArrayRef = Arc::new(StringArray::from_iter_values(
        (0..64).map(|i| format!("{i:02}{}", "x".repeat(8190))),
    ));
    let mut batches = Vec::new();
    for start in [0, rows] {
        let key: ArrayRef = Arc::new(Int64Array::from_iter_values(
            (start..start + rows).rev().map(|i| i as i64),
        ));
        let payload: ArrayRef = Arc::new(DictionaryArray::<Int8Type>::try_new(
            Int8Array::from_iter_values((0..rows).map(|i| (i % 64) as i8)),
            Arc::clone(&values),
        )?);
        batches.push(RecordBatch::try_new(
            Arc::clone(&schema),
            vec![key, payload],
        )?);
    }
    let ordering: LexOrdering = [PhysicalSortExpr::new_default(Arc::new(Column::new(
        "key", 0,
    )))]
    .into();
    let input_bytes = batches
        .iter()
        .map(get_reserved_bytes_for_record_batch)
        .collect::<Result<Vec<_>>>()?;
    let buffered_bytes = input_bytes.iter().sum::<usize>();
    assert!(buffered_bytes > options.sort_in_place_threshold_bytes);

    // Dictionary values remain shared, but each output batch must account for
    // its backing buffers. Splitting the input therefore increases its charge.
    let sorted_bytes =
        sort_batch_chunked(&batches[0], &ordering, options.batch_size.get())?
            .iter()
            .map(get_record_batch_memory_size)
            .sum::<usize>();
    assert!(sorted_bytes > input_bytes[0]);

    let capacity = options.sort_spill_reservation_bytes + buffered_bytes;
    let pool = AdjustablePool::new(capacity);
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(&pool) as Arc<dyn MemoryPool>)
        .build_arc()?;
    let mut sorter = ExternalSorter::new(
        0,
        Arc::clone(&schema),
        ordering.clone(),
        options.batch_size.get(),
        options.sort_spill_reservation_bytes,
        options.sort_in_place_threshold_bytes,
        options.spill_compression,
        &ExecutionPlanMetricsSet::new(),
        Arc::clone(&runtime),
    )?;
    for batch in &batches {
        sorter.insert_batch(batch.clone()).await?;
    }
    assert_eq!(pool.reserved(), capacity);
    assert!(!sorter.spilled_before());

    let stream = sorter.sort().await?;
    drop(sorter);
    let output: Vec<RecordBatch> = stream.try_collect().await?;
    let actual = concat_batches(&schema, &output)?;
    let expected = sort_batch(&concat_batches(&schema, &batches)?, &ordering, None)?;
    // RecordBatch equality compares dictionary values, so this checks payloads
    // as well as keys without depending on the dictionary's physical encoding.
    assert_eq!(actual, expected);
    assert_eq!(actual.num_rows(), rows * 2);
    assert_released(&pool, &runtime).await;
    Ok(())
}

#[tokio::test]
async fn test_overlapping_final_outputs_release_unused_workspace() -> Result<()> {
    let options = ExecutionOptions::default();
    let rows = 80_000;
    let capacity = 16 * 1024 * 1024;
    let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Int64, false)]));
    let batches = (0..2)
        .map(|batch_id| {
            let values: ArrayRef = Arc::new(Int64Array::from_iter_values(
                (batch_id * rows..(batch_id + 1) * rows)
                    .rev()
                    .map(|value| value as i64),
            ));
            RecordBatch::try_new(Arc::clone(&schema), vec![values])
        })
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let input_bytes = batches
        .iter()
        .map(get_reserved_bytes_for_record_batch)
        .collect::<Result<Vec<_>>>()?
        .into_iter()
        .sum::<usize>();
    assert!(input_bytes > options.sort_in_place_threshold_bytes);
    assert!(options.sort_spill_reservation_bytes + input_bytes < capacity);
    assert!(capacity < 2 * options.sort_spill_reservation_bytes);
    let ordering: LexOrdering = [PhysicalSortExpr::new_default(Arc::new(Column::new(
        "key", 0,
    )))]
    .into();
    let expected = sort_batch(&concat_batches(&schema, &batches)?, &ordering, None)?;
    let pool = AdjustablePool::new(capacity);
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(&pool) as Arc<dyn MemoryPool>)
        .build_arc()?;
    let make_sorter = |partition| {
        ExternalSorter::new(
            partition,
            Arc::clone(&schema),
            ordering.clone(),
            options.batch_size.get(),
            options.sort_spill_reservation_bytes,
            options.sort_in_place_threshold_bytes,
            options.spill_compression,
            &ExecutionPlanMetricsSet::new(),
            Arc::clone(&runtime),
        )
    };

    let mut first_sorter = make_sorter(0)?;
    for batch in &batches {
        first_sorter.insert_batch(batch.clone()).await?;
    }
    assert!(!first_sorter.spilled_before());
    let mut first_stream = first_sorter.sort().await?;
    drop(first_sorter);
    let first_batch = first_stream
        .try_next()
        .await?
        .expect("first sort must produce output");
    assert_eq!(first_batch.num_rows(), options.batch_size.get());

    // Keep the first merge alive and partially consumed. Its remaining data
    // fits comfortably, but an idle spill-workspace floor would block another
    // sorter from acquiring its own workspace and input reservations.
    assert!(
        pool.reserved() + options.sort_spill_reservation_bytes + input_bytes <= capacity,
        "final output must release unused spill workspace for the next sorter"
    );
    let mut second_sorter = make_sorter(1)?;
    for batch in &batches {
        second_sorter.insert_batch(batch.clone()).await?;
    }
    assert!(!second_sorter.spilled_before());
    let second_stream = second_sorter.sort().await?;
    drop(second_sorter);
    let second_output: Vec<RecordBatch> = second_stream.try_collect().await?;

    let mut first_output = vec![first_batch];
    first_output.extend(first_stream.try_collect::<Vec<RecordBatch>>().await?);
    for output in [first_output, second_output] {
        let actual = concat_batches(&schema, &output)?;
        assert_eq!(actual, expected);
        assert_eq!(actual.num_rows(), rows * 2);
    }
    assert_released(&pool, &runtime).await;
    Ok(())
}

async fn check_final_spilled_merge_releases_unused_workspace(
    intermediate: bool,
) -> Result<()> {
    let options = ExecutionOptions::default();
    let workspace = options.sort_spill_reservation_bytes;
    let rows = options.batch_size.get();
    let schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Int64, false),
        Field::new("payload", DataType::Utf8, false),
    ]));
    let ordering: LexOrdering = [PhysicalSortExpr::new_default(Arc::new(Column::new(
        "key", 0,
    )))]
    .into();
    let make_batch = |rows: usize, start: usize, payload_bytes: usize| {
        let key: ArrayRef = Arc::new(Int64Array::from_iter_values(
            (start..start + rows).rev().map(|value| value as i64),
        ));
        let value = "x".repeat(payload_bytes);
        let payload: ArrayRef = Arc::new(StringArray::from_iter_values(
            (0..rows).map(|_| value.as_str()),
        ));
        RecordBatch::try_new(Arc::clone(&schema), vec![key, payload])
    };
    let batch_count = if intermediate { 16 } else { 8 };
    let big = make_batch(rows, 0, 200)?;
    let tail = make_batch(1, rows * batch_count, 200)?;
    let big_bytes = get_reserved_bytes_for_record_batch(&big)?;
    let tail_bytes = get_reserved_bytes_for_record_batch(&tail)?;
    let capacity = workspace + 4 * big_bytes + tail_bytes / 2;
    assert!(4 * big_bytes > options.sort_in_place_threshold_bytes);
    assert!(tail_bytes > 1);

    // Generate the initial spill files with a fixed capacity and normal pressure.
    let pool = AdjustablePool::new(capacity);
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(&pool) as Arc<dyn MemoryPool>)
        .build_arc()?;
    let make_sorter = |partition| {
        ExternalSorter::new(
            partition,
            Arc::clone(&schema),
            ordering.clone(),
            options.batch_size.get(),
            options.sort_spill_reservation_bytes,
            options.sort_in_place_threshold_bytes,
            options.spill_compression,
            &ExecutionPlanMetricsSet::new(),
            Arc::clone(&runtime),
        )
    };

    let mut first_sorter = make_sorter(0)?;
    let mut original = Vec::new();
    for index in 0..batch_count {
        let batch = make_batch(rows, index * rows, 200)?;
        assert_eq!(get_reserved_bytes_for_record_batch(&batch)?, big_bytes);
        first_sorter.insert_batch(batch.clone()).await?;
        original.push(batch);
    }
    assert_eq!(first_sorter.finished_spill_files.len(), batch_count / 4 - 1);
    // Four batches fit, but this tiny insertion exceeds the remaining room
    // by half its size and triggers another spill through normal pressure.
    first_sorter.insert_batch(tail.clone()).await?;
    original.push(tail.clone());
    assert_eq!(first_sorter.finished_spill_files.len(), batch_count / 4);
    assert_eq!(first_sorter.in_mem_batches.len(), 1);

    let large_spill_bytes = first_sorter.finished_spill_files[0].max_record_batch_memory;
    assert!(
        first_sorter
            .finished_spill_files
            .iter()
            .all(|spill| spill.max_record_batch_memory == large_spill_bytes)
    );
    let tail_spill_bytes = sort_batch(&tail, &ordering, None)?.get_sliced_size()?;
    let single_buffer_bytes = if intermediate {
        4 * large_spill_bytes // Two intermediate files remain for the final merge.
    } else {
        4 * large_spill_bytes + 2 * tail_spill_bytes
    };
    let available_during_merge = workspace + 128 * 1024;
    assert!(tail_bytes < 128 * 1024);
    assert!(single_buffer_bytes < workspace);
    assert!(8 * large_spill_bytes > available_during_merge);
    assert!(capacity > available_during_merge);

    // Leave room for the final input spill, but not two buffers for the first
    // two files. With five files, two intermediate spill passes are also needed.
    let transient =
        MemoryConsumer::new("final merge contender").register(&runtime.memory_pool);
    transient.try_grow(capacity - available_during_merge)?;
    let spill_file_count = first_sorter.metrics.spill_metrics.spill_file_count.clone();
    let mut first_stream = first_sorter.sort().await?;
    let spills_before = spill_file_count.value();
    drop(first_sorter);
    if intermediate {
        // Deny all fresh parent grants: intermediate passes must reuse the
        // workspace acquired before the sort's share of memory decreased.
        pool.set_limit(transient.size());
    }
    let denied_before = pool.state.lock().unwrap().denied;
    let first_batch = first_stream
        .try_next()
        .await?
        .expect("the final spilled merge must produce output");
    assert_eq!(first_batch.num_rows(), rows);
    assert!(
        pool.state.lock().unwrap().denied > denied_before,
        "the initial two-buffer reservation must fail before retrying"
    );
    if intermediate {
        assert!(spill_file_count.value() >= spills_before + 2);
    } else {
        assert_eq!(spill_file_count.value(), spills_before);
    }
    assert_eq!(
        pool.reserved() - transient.size(),
        single_buffer_bytes,
        "the final disk merge must release its unused workspace"
    );
    pool.set_limit(capacity);
    drop(transient);

    // Leave the first final merge alive with most of its output still unread.
    // The next sort's input fits alongside the single-buffer reservation, but
    // not alongside the old workspace floor. Use a default-sized input again.
    let next_batch = make_batch(rows, rows * 16, 400)?;
    let next_bytes = get_reserved_bytes_for_record_batch(&next_batch)?;
    assert!(single_buffer_bytes + workspace + next_bytes <= capacity);
    assert!(2 * workspace + next_bytes > capacity);
    let mut second_sorter = make_sorter(1)?;
    second_sorter.insert_batch(next_batch.clone()).await?;
    let second_stream = second_sorter.sort().await?;
    drop(second_sorter);
    let second_output: Vec<RecordBatch> = second_stream.try_collect().await?;
    assert_eq!(
        concat_batches(&schema, &second_output)?,
        sort_batch(&next_batch, &ordering, None)?
    );

    let mut first_output = vec![first_batch];
    while let Some(batch) = first_stream.try_next().await? {
        first_output.push(batch);
    }
    assert_eq!(
        concat_batches(&schema, &first_output)?,
        sort_batch(&concat_batches(&schema, &original)?, &ordering, None)?
    );
    // EOF must release resources even while the exhausted outer stream lives.
    assert_released(&pool, &runtime).await;
    drop(first_stream);
    Ok(())
}

#[tokio::test]
async fn test_final_spilled_merge_releases_unused_workspace() -> Result<()> {
    check_final_spilled_merge_releases_unused_workspace(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_final_spilled_merge_releases_unused_workspace_multithreaded() -> Result<()>
{
    check_final_spilled_merge_releases_unused_workspace(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_final_spilled_merge_retains_workspace_between_passes() -> Result<()> {
    check_final_spilled_merge_releases_unused_workspace(true).await
}

#[tokio::test]
async fn test_single_batch_spill_returns_live_workspace_loan_on_drop() -> Result<()> {
    let options = ExecutionOptions::default();
    let rows = 4096;
    let batch_size = 1024;
    let schema = Arc::new(Schema::new(vec![Field::new(
        "key",
        DataType::Utf8View,
        false,
    )]));
    let values: ArrayRef = Arc::new(StringViewArray::from_iter_values(
        (0..rows)
            .rev()
            .map(|i| format!("row-{i:08}-{}", "x".repeat(87))),
    ));
    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![values])?;
    let ordering: LexOrdering = [PhysicalSortExpr::new_default(Arc::new(Column::new(
        "key", 0,
    )))]
    .into();
    let input_bytes = get_reserved_bytes_for_record_batch(&batch)?;
    let expected = sort_batch_chunked(&batch, &ordering, batch_size)?;
    let sorted_bytes = expected
        .iter()
        .map(get_record_batch_memory_size)
        .sum::<usize>();
    let first_bytes = get_record_batch_memory_size(&expected[0]);
    assert!(sorted_bytes > input_bytes);
    let initial_loan = sorted_bytes - input_bytes;
    assert!(initial_loan <= options.sort_spill_reservation_bytes);
    assert!(
        initial_loan > first_bytes,
        "cancellation must leave a positive workspace loan"
    );
    let remaining_loan = initial_loan - first_bytes;

    let capacity = options.sort_spill_reservation_bytes + input_bytes;
    let pool = AdjustablePool::new(capacity);
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(&pool) as Arc<dyn MemoryPool>)
        .build_arc()?;
    let mut sorter = ExternalSorter::new(
        0,
        Arc::clone(&schema),
        ordering,
        batch_size,
        options.sort_spill_reservation_bytes,
        options.sort_in_place_threshold_bytes,
        options.spill_compression,
        &ExecutionPlanMetricsSet::new(),
        Arc::clone(&runtime),
    )?;
    sorter.insert_batch(batch).await?;
    assert_eq!(pool.reserved(), capacity);

    // Follow spill preparation through the one-input branch, retaining the
    // workspace but assigning it no merge cursors.
    sorter.merge_reservation.free();
    let merge_pool = Arc::clone(&sorter.merge_pool);
    assert_eq!(sorter.in_mem_batches.len(), 1);
    let mut stream = sorter.in_mem_sort_stream(false, false).await?;
    assert!(sorter.in_mem_batches.is_empty());
    drop(sorter);

    let first_batch = stream
        .try_next()
        .await?
        .expect("the sorted stream must produce a batch");
    assert_eq!(first_batch, expected[0]);
    assert_eq!(first_batch.num_rows(), batch_size);
    assert_eq!(pool.reserved(), capacity);

    // Check actual loan accounting rather than inferring a loan from the input
    // type. Only the workspace not held by the remaining output is available.
    let unused_workspace = merge_pool.borrow(usize::MAX);
    assert_eq!(
        unused_workspace.size(),
        options.sort_spill_reservation_bytes - remaining_loan
    );
    drop(unused_workspace);
    drop(merge_pool);
    assert_eq!(pool.reserved(), capacity);

    // The stream is the remaining owner of the positive loan. Drop it without
    // consuming the remaining batches and require both reservations to retire.
    drop(stream);
    assert_released(&pool, &runtime).await;
    Ok(())
}

/// The final merge of a spilled sort shares the pool with sibling partitions
/// still sorting their input. Seating every run the pool admits leaves them
/// nothing, so whatever the merge takes beyond its own workspace, it must leave
/// as much free: while another consumer holds memory, and while sibling
/// partitions still read their input even if they hold nothing at the moment.
#[rstest::rstest]
#[case::other_consumer_holds_memory(false)]
#[case::idle_sibling_partitions(true)]
#[tokio::test]
async fn test_final_spilled_merge_leaves_headroom(#[case] siblings: bool) -> Result<()> {
    let fixture = fixture()?;
    let schema = fixture.parent.schema();
    let capacity = 16 * fixture.capacity;
    let pool = AdjustablePool::new(capacity);
    // Spill under the fixture's limit, then merge with room for every run.
    pool.set_limit(fixture.capacity);
    let (sorter, runtime) = sorter(&fixture, Arc::clone(&pool))?;
    let mut sorter = sorter.with_partitions_reading_input(Arc::new(AtomicUsize::new(
        1 + usize::from(siblings),
    )));
    for batch in &fixture.batches {
        sorter.insert_batch(batch.clone()).await?;
    }
    if !sorter.in_mem_batches.is_empty() {
        sorter.sort_and_spill_in_mem_batches(0).await?;
    }
    // What the merge reserves to read each run with two buffers.
    let needs: Vec<usize> = sorter
        .finished_spill_files
        .iter()
        .map(|spill| {
            let size = spill.max_record_batch_memory;
            2 * get_reserved_bytes_for_record_batch_size(size, size)
        })
        .collect();
    assert!(needs.len() >= 3, "need three runs, got {}", needs.len());
    let all: usize = needs.iter().sum();
    let smallest = *needs.iter().min().unwrap();
    pool.set_limit(capacity);

    let mut stream = sorter.sort().await?;
    drop(sorter);
    // The merge already holds its workspace. Leave it room to seat every
    // run, but not to seat them all and leave as much free.
    let workspace = pool.reserved();
    let free = (2 * all)
        .checked_sub(2 * workspace + smallest)
        .expect("the runs must need more than the workspace");
    assert!(all <= free + workspace);
    // Either another consumer holds the rest of the pool, or idle siblings
    // hold nothing and the pool is only as large as the merge may use.
    let contender =
        MemoryConsumer::new("sibling partition").register(&runtime.memory_pool);
    let limit = if siblings {
        pool.set_limit(workspace + free);
        workspace + free
    } else {
        contender.try_grow(capacity - workspace - free)?;
        capacity
    };

    let first = stream
        .try_next()
        .await?
        .expect("the merge must produce output");
    let taken = (pool.reserved() - contender.size()).saturating_sub(workspace);
    assert!(
        limit - pool.reserved() >= taken,
        "the final merge takes {taken} bytes beyond its workspace and leaves {} free",
        limit - pool.reserved()
    );
    drop(contender);

    let mut output = vec![first];
    while let Some(batch) = stream.try_next().await? {
        output.push(batch);
    }
    assert_eq!(
        concat_batches(&schema, &output)?,
        sort_batch(&fixture.parent, &fixture.ordering, None)?
    );
    drop(stream);
    assert_released(&pool, &runtime).await;
    Ok(())
}

/// What partition 1 does before partition 0 runs.
#[derive(Debug, Clone, Copy)]
enum Sibling {
    /// Never executed, so it still counts as reading its input.
    Idle,
    /// Read all its (empty) input.
    Finished,
    /// Executed, then its stream dropped without being polled.
    Dropped,
}

/// Whether a `SortExec` keeps fan-in headroom follows its partitions still
/// reading input. The pool fits every run's buffers but not the headroom on
/// top, so with headroom the final merge seats fewer runs and rewrites rows in
/// an extra pass. Partition 0 runs alone, so nothing else ever holds pool
/// memory and the outcome is deterministic. In the last two cases its sibling
/// has read all its input or has been dropped before it could, so there is
/// nobody to keep headroom for.
#[rstest::rstest]
#[case::lone_partition(1, Sibling::Idle, false)]
#[case::idle_sibling(2, Sibling::Idle, true)]
#[case::finished_sibling(2, Sibling::Finished, false)]
#[case::dropped_sibling(2, Sibling::Dropped, false)]
#[tokio::test]
async fn test_sort_exec_keeps_headroom_only_while_siblings_read_input(
    #[case] input_partitions: usize,
    #[case] sibling: Sibling,
    #[case] rewrites_rows: bool,
) -> Result<()> {
    let (sort, context, total_rows) = headroom_sort_exec(input_partitions)?;
    match sibling {
        Sibling::Idle => {}
        Sibling::Finished => {
            let output: Vec<RecordBatch> =
                sort.execute(1, Arc::clone(&context))?.try_collect().await?;
            assert!(output.is_empty());
        }
        Sibling::Dropped => drop(sort.execute(1, Arc::clone(&context))?),
    }
    let output: Vec<RecordBatch> = sort.execute(0, context)?.try_collect().await?;

    assert_eq!(
        output.iter().map(RecordBatch::num_rows).sum::<usize>(),
        total_rows
    );
    let spilled_rows = sort.metrics().unwrap().spilled_rows().unwrap();
    if rewrites_rows {
        assert!(spilled_rows > total_rows, "{spilled_rows} <= {total_rows}");
    } else {
        assert_eq!(spilled_rows, total_rows);
    }
    Ok(())
}

/// Executing a lone partition again without `reset_state` finds the count of
/// partitions reading input at zero. The count must stay there instead of
/// wrapping, or the third run would keep headroom for nobody.
#[tokio::test]
async fn test_sort_exec_rerun_without_reset_state_keeps_no_headroom() -> Result<()> {
    let (sort, context, total_rows) = headroom_sort_exec(1)?;
    for run in 1..=3 {
        let output: Vec<RecordBatch> =
            sort.execute(0, Arc::clone(&context))?.try_collect().await?;
        assert_eq!(
            output.iter().map(RecordBatch::num_rows).sum::<usize>(),
            total_rows
        );
        let spilled_rows = sort.metrics().unwrap().spilled_rows().unwrap();
        assert_eq!(spilled_rows, run * total_rows, "run {run}");
    }
    Ok(())
}

/// A `SortExec` over `input_partitions` partitions with all rows in partition
/// 0, and a context whose pool fits every run's buffers but not the headroom
/// on top. Returns the sort, the context, and the number of rows.
fn headroom_sort_exec(
    input_partitions: usize,
) -> Result<(SortExec, Arc<TaskContext>, usize)> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Int64, false),
        Field::new("payload", DataType::Utf8, false),
    ]));
    let (batches, rows) = (64, 1024);
    let batches = (0..batches)
        .map(|batch| {
            let keys = (0..rows).map(|row| ((batch * rows + row) * 2654435761) % 1000003);
            let payload = (0..rows).map(|row| format!("{row:0120}"));
            let columns: Vec<ArrayRef> = vec![
                Arc::new(Int64Array::from_iter_values(keys)),
                Arc::new(StringArray::from_iter_values(payload)),
            ];
            Ok(RecordBatch::try_new(Arc::clone(&schema), columns)?)
        })
        .collect::<Result<Vec<_>>>()?;
    let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    let mut partitions = vec![batches];
    partitions.resize(input_partitions, vec![]);
    let input = TestMemoryExec::try_new_exec(&partitions, Arc::clone(&schema), None)?;
    let ordering: LexOrdering = [PhysicalSortExpr::new_default(Arc::new(Column::new(
        "key", 0,
    )))]
    .into();
    let sort = SortExec::new(ordering, input).with_preserve_partitioning(true);
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::new(GreedyMemoryPool::new(3500 * 1024)))
        .build_arc()?;
    let context = Arc::new(
        TaskContext::default()
            .with_session_config(
                SessionConfig::new()
                    .with_batch_size(1024)
                    .with_sort_spill_reservation_bytes(128 * 1024),
            )
            .with_runtime(runtime),
    );
    Ok((sort, context, total_rows))
}

/// A batch makes a sorter spill its `buffered_batches` while another consumer
/// takes all free memory and every byte the sorter releases. Each sorted run
/// hands its batches over to the merge of the runs, or to the writer when the
/// spill sorts one batch or their concatenation, and the writer reserves each
/// batch with what was handed over, so the spill needs no memory from the pool.
/// The sorter returns the rest as it writes, except what the incoming batch
/// needs, and ends up holding that and its `workspace`.
/// The incoming batch stays counted, so a later batch that shares its buffers
/// reserves only its sorted copy.
async fn check_spill_while_another_consumer_takes_freed_memory(
    buffered_batches: usize,
    sort_in_place_threshold_bytes: usize,
    workspace: usize,
) -> Result<()> {
    let fixture = fixture()?;
    let pool = AdjustablePool::new(fixture.capacity);
    let (mut sorter, runtime) = sorter(&fixture, Arc::clone(&pool))?;
    sorter.sort_in_place_threshold_bytes = sort_in_place_threshold_bytes;
    sorter.sort_spill_reservation_bytes = workspace;
    for batch in &fixture.batches[..buffered_batches] {
        sorter.insert_batch(batch.clone()).await?;
    }
    assert!(!sorter.spilled_before());

    let buffered = sorter.reservation.size();
    pool.take_freed(true);
    let shared = &fixture.batches[buffered_batches];
    let half = shared.num_rows() / 2;
    let incoming = shared.slice(0, half);
    sorter.insert_batch(incoming.clone()).await?;
    assert!(sorter.spilled_before());
    let incoming_bytes = get_reserved_bytes_for_record_batch(&incoming)?;
    assert_eq!(sorter.reservation.size(), incoming_bytes);
    assert_eq!(pool.reserved(), workspace + incoming_bytes);
    let (denied, last_release) = {
        let state = pool.state.lock().unwrap();
        (state.denied, state.last_release)
    };
    // Only the growth that made the sorter spill asked the pool
    assert_eq!(denied, 1);
    assert!(
        last_release < buffered / 10,
        "{last_release} of {buffered} bytes released when the spill ended"
    );

    pool.take_freed(false);
    let rest = shared.slice(half, shared.num_rows() - half);
    let sorted_copy = rest.get_sliced_size()?;
    sorter.insert_batch(rest).await?;
    assert_eq!(sorter.reservation.size(), incoming_bytes + sorted_copy);

    let stream = sorter.sort().await?;
    drop(sorter);
    let batches: Vec<RecordBatch> = stream.try_collect().await?;
    let actual = concat_batches(&fixture.parent.schema(), &batches)?;
    let input = concat_batches(
        &fixture.parent.schema(),
        &fixture.batches[..=buffered_batches],
    )?;
    assert_eq!(actual, sort_batch(&input, &fixture.ordering, None)?);
    assert_released(&pool, &runtime).await;
    Ok(())
}

#[rstest::rstest]
#[case::merge(BUFFERED_BATCHES, 0, MERGE_BYTES)]
#[case::one_batch(1, 0, MERGE_BYTES)]
// Concatenating keeps the idle merge workspace reserved (#25804).
#[case::concat(BUFFERED_BATCHES, usize::MAX, MERGE_BYTES)]
#[tokio::test]
async fn test_spill_while_another_consumer_takes_freed_memory(
    #[case] buffered_batches: usize,
    #[case] sort_in_place_threshold_bytes: usize,
    #[case] workspace: usize,
) -> Result<()> {
    check_spill_while_another_consumer_takes_freed_memory(
        buffered_batches,
        sort_in_place_threshold_bytes,
        workspace,
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_spill_while_another_consumer_takes_freed_memory_multithreaded() -> Result<()>
{
    check_spill_while_another_consumer_takes_freed_memory(
        BUFFERED_BATCHES,
        0,
        MERGE_BYTES,
    )
    .await
}
