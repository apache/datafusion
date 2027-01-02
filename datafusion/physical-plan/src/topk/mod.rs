// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! TopK: Combination of Sort / LIMIT

use arrow::{
    array::{Array, AsArray},
    compute::{
        FilterBuilder, interleave_record_batch, prep_null_mask_filter, take_record_batch,
    },
    row::{RowConverter, Rows, SortField},
};
use datafusion_expr::{ColumnarValue, Operator};
use std::borrow::Borrow;
use std::mem::size_of;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
use std::{
    cmp::Ordering,
    collections::{BinaryHeap, VecDeque},
    sync::Arc,
};

use super::metrics::{
    BaselineMetrics, Count, ExecutionPlanMetricsSet, MetricBuilder, MetricCategory,
    RecordOutput,
};
use crate::byte_view::ReferencedBuffers;
use crate::spill::gc_columns;
use crate::{SendableRecordBatchStream, stream::RecordBatchStreamAdapter};

use arrow::array::ArrayData;
use arrow::array::{
    ArrayRef, GenericByteViewArray, RecordBatch, UInt32Array, UInt64Array,
};
use arrow::buffer::Buffer;
use arrow::datatypes::{
    BinaryViewType, ByteViewType, DataType, FieldRef, Schema, SchemaRef, StringViewType,
};
use arrow::error::ArrowError;
use arrow_data::{ByteView, MAX_INLINE_VIEW_LEN};
use datafusion_common::utils::memory::RecordBatchMemoryTracker;
use datafusion_common::{
    HashMap, Result, ScalarValue, internal_datafusion_err, internal_err,
};
use datafusion_execution::{
    memory_pool::{
        MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation, proxy::VecAllocExt,
    },
    runtime_env::RuntimeEnv,
};
use datafusion_physical_expr::{
    PhysicalExpr, PhysicalExprRef,
    expressions::{BinaryExpr, DynamicFilterPhysicalExpr, is_not_null, is_null, lit},
};
use datafusion_physical_expr_common::sort_expr::{LexOrdering, PhysicalSortExpr};
use parking_lot::RwLock;

/// TopK
///
/// # Background
///
/// "Top K" is a common query optimization used for queries such as
/// "find the top 3 customers by revenue". The (simplified) SQL for
/// such a query might be:
///
/// ```sql
/// SELECT customer_id, revenue FROM 'sales.csv' ORDER BY revenue DESC limit 3;
/// ```
///
/// The simple plan would be:
///
/// ```sql
/// > explain SELECT customer_id, revenue FROM sales ORDER BY revenue DESC limit 3;
/// +--------------+----------------------------------------+
/// | plan_type    | plan                                   |
/// +--------------+----------------------------------------+
/// | logical_plan | Limit: 3                               |
/// |              |   Sort: revenue DESC NULLS FIRST       |
/// |              |     Projection: customer_id, revenue   |
/// |              |       TableScan: sales                 |
/// +--------------+----------------------------------------+
/// ```
///
/// While this plan produces the correct answer, it will fully sorts the
/// input before discarding everything other than the top 3 elements.
///
/// The same answer can be produced by simply keeping track of the top
/// K=3 elements, reducing the total amount of required buffer memory.
///
/// # Partial Sort Optimization
///
/// This implementation additionally optimizes queries where the input is already
/// partially sorted by a common prefix of the requested ordering. If subsequent
/// rows are guaranteed to be strictly greater (in sort order) than a known TopK
/// boundary on this prefix, the operator safely terminates early.
///
/// For a local TopK, that boundary comes from the local heap once it has K rows.
/// For a partitioned `SortExec`, a shared dynamic-filter threshold can provide
/// the same prefix boundary before a lagging partition has filled its local heap.
///
/// ## Example
///
/// For input sorted by `(day DESC)`, but not by `timestamp`, a query such as:
///
/// ```sql
/// SELECT day, timestamp FROM sensor ORDER BY day DESC, timestamp DESC LIMIT 10;
/// ```
///
/// can terminate scanning early once sufficient rows from the latest days have been
/// collected, skipping older data.
///
/// # Structure
///
/// This operator tracks the top K items using a `TopKHeap`.
pub struct TopK {
    /// schema of the output (and the input)
    schema: SchemaRef,
    /// Runtime metrics
    metrics: TopKMetrics,
    /// Reservation
    reservation: MemoryReservation,
    /// The target number of rows for output batches
    batch_size: usize,
    /// sort expressions
    expr: LexOrdering,
    /// row converter, for sort keys
    row_converter: RowConverter,
    /// scratch space for converting rows
    scratch_rows: Rows,
    /// Rows of the sparse batch being inserted that entered the heap, in the
    /// order they were visited. Reused across `insert_batch` calls. Row
    /// numbers are `u64`, so that no batch is too long for them.
    admitted_rows: Vec<u64>,
    /// The pool of [`Self::reservation`]: compaction is put off only while
    /// it has room, see [`Self::pool_is_tight`].
    memory_pool: Arc<dyn MemoryPool>,
    /// stores the top k values and their sort key values, in order
    heap: TopKHeap,
    /// row converter, for common keys between the sort keys and the input ordering
    common_sort_prefix_converter: Option<RowConverter>,
    /// Common sort prefix between the input and the sort expressions to allow early exit optimization
    common_sort_prefix: Arc<[PhysicalSortExpr]>,
    /// Filter matching the state of the `TopK` heap used for dynamic filter pushdown
    filter: Arc<RwLock<TopKDynamicFilters>>,
    /// If true, indicates that all rows of subsequent batches are guaranteed
    /// to be greater (by byte order, after row conversion) than the top K,
    /// which means the top K won't change and the computation can be finished early.
    pub(crate) finished: bool,
}

/// For more background, please also see the [Dynamic Filters: Passing Information Between Operators During Execution for 25x Faster Queries blog]
///
/// [Dynamic Filters: Passing Information Between Operators During Execution for 25x Faster Queries blog]: https://datafusion.apache.org/blog/2025/09/10/dynamic-filters
///
/// # Example
///
/// Create a [`TopKDynamicFilters`] and pass it to [`TopK::try_new`]:
///
/// ```
/// # use std::sync::Arc;
/// # use arrow::datatypes::{DataType, Field, Schema};
/// # use datafusion_execution::runtime_env::RuntimeEnv;
/// # use datafusion_physical_expr::{LexOrdering, PhysicalSortExpr};
/// # use datafusion_physical_plan::expressions::{DynamicFilterPhysicalExpr, col, lit};
/// # use datafusion_physical_plan::metrics::ExecutionPlanMetricsSet;
/// # use parking_lot::RwLock;
/// use datafusion_physical_plan::{TopK, TopKDynamicFilters};
///
/// # fn main() -> datafusion_common::Result<()> {
/// let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
/// let sort_expr = PhysicalSortExpr::new_default(col("a", &schema)?);
///
/// // The dynamic filter starts as `true` and is tightened as the TopK heap fills
/// let dynamic_filter = Arc::new(DynamicFilterPhysicalExpr::new(
///     vec![col("a", &schema)?],
///     lit(true),
/// ));
/// let filter = Arc::new(RwLock::new(TopKDynamicFilters::new(dynamic_filter)));
///
/// let topk = TopK::try_new(
///     0,                                // partition_id
///     Arc::clone(&schema),              // schema
///     vec![],                           // common_sort_prefix
///     LexOrdering::from([sort_expr]),   // expr
///     10,                               // k
///     8192,                             // batch_size
///     Arc::new(RuntimeEnv::default()),  // runtime
///     &ExecutionPlanMetricsSet::new(),  // metrics
///     filter,                           // filter
/// )?;
/// # let _ = topk;
/// # Ok(())
/// # }
/// ```
#[derive(Debug)]
pub struct TopKDynamicFilters {
    /// The current threshold shared by all TopK emitters that use this dynamic
    /// filter. Any emitter may tighten it.
    ///
    /// The full sort-key row and common-prefix row are stored together so they
    /// always describe the same heap row.
    shared_threshold: Option<TopKThreshold>,
    /// The expression used to evaluate the dynamic filter
    /// Only updated when lock held for the duration of the update
    expr: Arc<DynamicFilterPhysicalExpr>,
    /// The run of `expr` this state belongs to
    run: u64,
    /// Number of local TopK emitters that have not called `emit` yet.
    ///
    /// A partition-preserving `SortExec` creates one local TopK per output
    /// partition. The shared dynamic filter is complete only after every local
    /// TopK has emitted.
    ///
    /// `emit` only needs a read guard on the shared filter wrapper, so
    /// concurrent emitters use this atomic counter instead of taking an
    /// exclusive lock just to mark their partition done.
    remaining_topk_emitters: AtomicUsize,
}

#[derive(Debug, Clone)]
struct TopKThreshold {
    /// The full sort-key row bytes for efficient comparison.
    full_sort_key_row: Vec<u8>,
    /// The same heap row encoded with the common-prefix converter, when the
    /// input ordering shares a prefix with the TopK ordering.
    ///
    /// This lets each partition stop from a shared TopK threshold even if its
    /// local heap has not filled yet.
    common_prefix_row: Option<Vec<u8>>,
}

impl TopKThreshold {
    fn new(full_sort_key_row: Vec<u8>, common_prefix_row: Option<Vec<u8>>) -> Self {
        Self {
            full_sort_key_row,
            common_prefix_row,
        }
    }

    fn full_sort_key_row(&self) -> &[u8] {
        self.full_sort_key_row.as_slice()
    }

    fn common_prefix_row(&self) -> Option<&[u8]> {
        self.common_prefix_row.as_deref()
    }

    fn is_more_selective_than(&self, current: &Self) -> bool {
        self.full_sort_key_row() < current.full_sort_key_row()
    }
}

#[derive(Clone, Copy)]
struct TopKHeapBoundaryRow<'a> {
    row: &'a TopKRow,
}

impl<'a> TopKHeapBoundaryRow<'a> {
    fn new(row: &'a TopKRow) -> Self {
        Self { row }
    }

    fn full_sort_key_row(&self) -> &[u8] {
        self.row.row()
    }

    fn is_more_selective_than(&self, current: Option<&TopKThreshold>) -> bool {
        current
            .map(|current| self.full_sort_key_row() < current.full_sort_key_row())
            .unwrap_or(true)
    }
}

#[derive(Clone, Copy)]
struct TopKHeapBoundary<'a> {
    row: &'a TopKRow,
    batch: &'a RecordBatch,
}

impl<'a> TopKHeapBoundary<'a> {
    fn new(row: &'a TopKRow, batch: &'a RecordBatch) -> Self {
        Self { row, batch }
    }

    fn threshold_values(
        &self,
        sort_exprs: &[PhysicalSortExpr],
    ) -> Result<Vec<ScalarValue>> {
        let mut scalar_values = Vec::with_capacity(sort_exprs.len());
        let row = self.batch.slice(self.row.index, 1);
        for sort_expr in sort_exprs {
            let value = sort_expr.expr.evaluate(&row)?;

            let scalar = match value {
                ColumnarValue::Scalar(scalar) => scalar,
                ColumnarValue::Array(array) if array.len() == 1 => {
                    ScalarValue::try_from_array(&array, 0)?
                }
                array => {
                    return internal_err!("Expected a scalar value, got {:?}", array);
                }
            };
            scalar_values.push(scalar);
        }

        Ok(scalar_values)
    }

    fn threshold(&self, common_prefix_row: Option<Vec<u8>>) -> TopKThreshold {
        TopKThreshold::new(self.row.row().to_vec(), common_prefix_row)
    }
}

impl TopKDynamicFilters {
    /// Create a new `TopKDynamicFilters` with the given expression
    pub fn new(expr: Arc<DynamicFilterPhysicalExpr>) -> Self {
        Self::new_with_topk_emitter_count(expr, 1)
    }

    /// Create a new `TopKDynamicFilters` with the expected number of local
    /// TopK emitters that share it.
    pub fn new_with_topk_emitter_count(
        expr: Arc<DynamicFilterPhysicalExpr>,
        topk_emitter_count: usize,
    ) -> Self {
        debug_assert!(topk_emitter_count > 0);
        Self {
            shared_threshold: None,
            run: expr.run(),
            expr,
            remaining_topk_emitters: AtomicUsize::new(topk_emitter_count),
        }
    }

    pub fn expr(&self) -> Arc<DynamicFilterPhysicalExpr> {
        Arc::clone(&self.expr)
    }

    fn mark_topk_emitted(&self) {
        let previous = self
            .remaining_topk_emitters
            .try_update(
                AtomicOrdering::AcqRel,
                AtomicOrdering::Acquire,
                |remaining| remaining.checked_sub(1),
            )
            .unwrap_or(0);
        debug_assert!(
            previous > 0,
            "TopK dynamic filter emitter completed more times than expected"
        );

        if previous == 1 {
            self.expr.mark_complete_for_run(self.run);
        }
    }
}

// Guesstimate for memory allocation: estimated number of bytes used per row in the RowConverter
const ESTIMATED_BYTES_PER_ROW: usize = 20;

pub(crate) fn build_sort_fields(
    ordering: &[PhysicalSortExpr],
    schema: &SchemaRef,
) -> Result<Vec<SortField>> {
    ordering
        .iter()
        .map(|e| {
            Ok(SortField::new_with_options(
                e.expr.data_type(schema)?,
                e.options,
            ))
        })
        .collect::<Result<_>>()
}

impl TopK {
    /// Create a new [`TopK`] that stores the top `k` values, as
    /// defined by the sort expressions in `expr`.
    // TODO: make a builder or some other nicer API
    #[expect(clippy::too_many_arguments)]
    #[expect(clippy::needless_pass_by_value)]
    pub fn try_new(
        partition_id: usize,
        schema: SchemaRef,
        common_sort_prefix: Vec<PhysicalSortExpr>,
        expr: LexOrdering,
        k: usize,
        batch_size: usize,
        runtime: Arc<RuntimeEnv>,
        metrics: &ExecutionPlanMetricsSet,
        filter: Arc<RwLock<TopKDynamicFilters>>,
    ) -> Result<Self> {
        let reservation = MemoryConsumer::new(format!("TopK[{partition_id}]"))
            .register(&runtime.memory_pool);

        let sort_fields = build_sort_fields(&expr, &schema)?;

        // TODO there is potential to add special cases for single column sort fields
        // to improve performance
        let row_converter = RowConverter::new(sort_fields)?;
        let scratch_rows =
            row_converter.empty_rows(batch_size, ESTIMATED_BYTES_PER_ROW * batch_size);

        let common_prefix_row_converter = if common_sort_prefix.is_empty() {
            None
        } else {
            let input_sort_fields = build_sort_fields(&common_sort_prefix, &schema)?;
            Some(RowConverter::new(input_sort_fields)?)
        };

        Ok(Self {
            schema: Arc::clone(&schema),
            metrics: TopKMetrics::new(metrics, partition_id),
            reservation,
            batch_size,
            expr,
            row_converter,
            scratch_rows,
            admitted_rows: Vec::new(),
            memory_pool: Arc::clone(&runtime.memory_pool),
            heap: TopKHeap::new(k),
            common_sort_prefix_converter: common_prefix_row_converter,
            common_sort_prefix: Arc::from(common_sort_prefix),
            finished: false,
            filter,
        })
    }

    /// Insert `batch`, remembering if any of its values are among
    /// the top k seen so far.
    pub fn insert_batch(&mut self, batch: RecordBatch) -> Result<()> {
        // Updates on drop
        let elapsed_compute = self.metrics.baseline.elapsed_compute().clone();
        let _timer = elapsed_compute.timer();

        let mut selected_rows = None;

        // If a filter is provided, update it with the new rows
        let filter = self.filter.read().expr.current()?;
        let filtered = filter.evaluate(&batch)?;
        let num_rows = batch.num_rows();
        let array = filtered.into_array(num_rows)?;
        let mut filter = array.as_boolean().clone();
        if !filter.has_true() {
            // The heap is unchanged, but a fully rejected batch can still prove
            // that the shared sort prefix has passed the heap boundary.
            self.attempt_early_completion(&batch)?;
            return Ok(());
        }

        // Sort keys are only needed once some row passes the threshold
        let mut sort_keys: Vec<ArrayRef> = self
            .expr
            .iter()
            .map(|expr| {
                let value = expr.expr.evaluate(&batch)?;
                value.into_array(num_rows)
            })
            .collect::<Result<Vec<_>>>()?;

        // only update the keys / rows if the filter does not match all rows
        if filter.null_count() > 0 || filter.has_false() {
            // Indices in `set_indices` should be correct if filter contains nulls
            // So we prepare the filter here. Note this is also done in the `FilterBuilder`
            // so there is no overhead to do this here.
            if filter.nulls().is_some() {
                filter = prep_null_mask_filter(&filter);
            }

            let filter_predicate = FilterBuilder::new(&filter);
            let filter_predicate = if sort_keys.len() > 1 {
                // Optimize filter when it has multiple sort keys
                filter_predicate.optimize().build()
            } else {
                filter_predicate.build()
            };
            selected_rows = Some(filter);
            sort_keys = sort_keys
                .iter()
                .map(|key| filter_predicate.filter(key).map_err(|x| x.into()))
                .collect::<Result<Vec<_>>>()?;
        }
        // reuse existing `Rows` to avoid reallocations
        let rows = &mut self.scratch_rows;
        rows.clear();
        self.row_converter.append(rows, &sort_keys)?;

        let mut batch_entry = self.heap.register_batch(batch);

        // A batch is sparse when fewer than one in `STORE_COMPACTION_RATIO` of
        // its rows pass the filter: stored whole, most of it would be dead
        // weight in the store. Only the rows that enter the heap are kept of
        // it, as in `PartitionedTopK`. A stored batch is freed when its last
        // row leaves the heap, so a whole batch would be kept for a few rows.
        // A batch of fewer than `MIN_GATHERED_BATCH_ROWS` is stored whole:
        // there is little to drop, and gathered batches are merged at one per
        // `STORE_ROWS_PER_GATHERED_BATCH` heap rows, which would come sooner
        // than the row count of such batches triggers a compaction.
        self.admitted_rows.clear();
        let gather = num_rows >= MIN_GATHERED_BATCH_ROWS
            && selected_rows.as_ref().is_some_and(|selected| {
                selected.true_count() * STORE_COMPACTION_RATIO < num_rows
            });
        let replacements = match selected_rows {
            Some(filter) => self.find_new_topk_items(
                filter.values().set_indices(),
                &mut batch_entry,
                gather,
            ),
            None => {
                self.find_new_topk_items(0..sort_keys[0].len(), &mut batch_entry, gather)
            }
        };

        if replacements > 0 {
            self.metrics.row_replacements.add(replacements);
            // Only gathered batches put compaction off
            let pool_is_tight =
                (gather || self.heap.left_out_rows > 0) && self.pool_is_tight();

            // The heap takes ownership of the batch (and compaction may drop
            // it), so encode its last row's prefix while it is still at hand.
            let last_row_prefix = self.last_row_common_prefix(&batch_entry.batch)?;

            // If the store has grown enough for a copy, the buffers in which
            // the rows of this batch share values are left out of it
            let shared = if gather {
                // The heap rows point at positions in `admitted_rows`, which
                // the gather keeps
                let rows = if pool_is_tight {
                    // Held between batches only while the pool has room
                    UInt64Array::from(std::mem::take(&mut self.admitted_rows))
                } else {
                    UInt64Array::from_iter_values(self.admitted_rows.iter().copied())
                };
                let gathered = take_record_batch(&batch_entry.batch, &rows)?;
                let batch = std::mem::replace(&mut batch_entry.batch, gathered);
                self.heap.insert_gathered_batch_entry(batch_entry, num_rows);
                self.heap.has_grown().then(|| shared_view_buffers(&batch))
            } else {
                let id = batch_entry.id;
                self.heap.insert_batch_entry(batch_entry);
                let batch = (self.heap.has_grown().then(|| self.heap.store.get(id)))
                    .flatten()
                    .map(|entry| &entry.batch);
                batch.map(shared_view_buffers)
            };
            let shared = shared.unwrap_or_default();

            // conserve memory
            self.heap
                .maybe_compact(&self.reservation, pool_is_tight, &shared)?;

            // update memory reservation
            self.reservation.try_resize(self.size())?;

            // flag the topK as finished if we know that all
            // subsequent batches are guaranteed to be greater (by byte order, after row conversion) than the top K,
            // which means the top K won't change and the computation can be finished early.
            self.finish_if_prefix_past_boundary(last_row_prefix.as_ref())?;

            // update the filter representation of our TopK heap
            self.update_filter()?;
        } else {
            // The heap did not change, but this batch's prefix may still prove
            // that no later rows can enter the TopK.
            self.attempt_early_completion(&batch_entry.batch)?;
        }

        Ok(())
    }

    /// Whether the memory pool reports a limit and more than half of it is
    /// reserved. Putting compaction off lets the store hold up to about twice
    /// what it holds compacted (see [`TopKHeap::maybe_compact`]), so it is
    /// done only while the pool has room for that. In a tight pool the heap
    /// also compacts when it would if it stored whole batches.
    fn pool_is_tight(&self) -> bool {
        match self.memory_pool.memory_limit() {
            MemoryLimit::Finite(limit) => self.memory_pool.reserved() > limit / 2,
            _ => false,
        }
    }

    /// Adds the rows `items` of the batch that enter the heap. With `gather`,
    /// the heap rows point at their positions in [`Self::admitted_rows`], for
    /// a batch that will hold only those rows, not at their rows in the batch.
    fn find_new_topk_items(
        &mut self,
        items: impl Iterator<Item = usize>,
        batch_entry: &mut RecordBatchEntry,
        gather: bool,
    ) -> usize {
        let mut replacements = 0;
        let rows = &mut self.scratch_rows;
        for (mut index, row) in items.zip(rows.iter()) {
            match self.heap.max() {
                // heap has k items, and the new row is greater than the
                // current max in the heap ==> it is not a new topk
                Some(max_row) if row.as_ref() >= max_row.row() => {}
                // don't yet have k items or new item is lower than the currently k low values
                None | Some(_) => {
                    if gather {
                        self.admitted_rows.push(index as u64);
                        index = self.admitted_rows.len() - 1;
                    }
                    self.heap.add(batch_entry, row, index);
                    replacements += 1;
                }
            }
        }
        replacements
    }

    fn current_heap_boundary_row(&self) -> Option<TopKHeapBoundaryRow<'_>> {
        self.heap.max().map(TopKHeapBoundaryRow::new)
    }

    fn current_heap_boundary(&self) -> Result<Option<TopKHeapBoundary<'_>>> {
        let Some(row) = self.heap.max() else {
            return Ok(None);
        };

        self.heap_boundary(row).map(Some)
    }

    fn heap_boundary<'a>(&'a self, row: &'a TopKRow) -> Result<TopKHeapBoundary<'a>> {
        let batch_entry = self
            .heap
            .store
            .get(row.batch_id)
            .ok_or_else(|| internal_datafusion_err!("Invalid batch ID in TopKRow"))?;

        Ok(TopKHeapBoundary::new(row, &batch_entry.batch))
    }

    /// Update the filter representation of our TopK heap.
    /// For example, given the sort expression `ORDER BY a DESC, b ASC LIMIT 3`,
    /// and the current heap values `[(1, 5), (1, 4), (2, 3)]`,
    /// the filter will be updated to:
    ///
    /// ```sql
    /// (a > 1 OR (a = 1 AND b < 5)) AND
    /// (a > 1 OR (a = 1 AND b < 4)) AND
    /// (a > 2 OR (a = 2 AND b < 3))
    /// ```
    fn update_filter(&mut self) -> Result<()> {
        // If the heap doesn't have k elements yet, we can't create thresholds
        let Some(boundary_row) = self.current_heap_boundary_row() else {
            return Ok(());
        };

        // Fast path: check if the current value in topk is better than what is
        // currently set in the filter with a read only lock
        let needs_update = {
            let filter = self.filter.read();
            boundary_row.is_more_selective_than(filter.shared_threshold.as_ref())
        };

        // exit early if the current values are better
        if !needs_update {
            return Ok(());
        }

        let boundary = self.heap_boundary(boundary_row.row)?;

        // Extract scalar values BEFORE acquiring lock to reduce critical section
        let thresholds = boundary.threshold_values(&self.expr)?;

        // Build the filter expression OUTSIDE any synchronization
        let predicate = Self::build_filter_expression(&self.expr, &thresholds)?;
        let new_threshold =
            boundary.threshold(self.encode_topk_common_prefix_row(boundary)?);

        // update the threshold. Since there was a lock gap, we must check if it is still the best
        // may have changed while we were building the expression without the lock
        let mut filter = self.filter.write();
        let still_needs_update = filter
            .shared_threshold
            .as_ref()
            .map(|current| new_threshold.is_more_selective_than(current))
            .unwrap_or(true);
        if !still_needs_update {
            // some other thread updated the threshold to a better one while we
            // were building so there is no need to update the filter
            return Ok(());
        }
        filter.shared_threshold = Some(new_threshold);

        // Update the filter expression
        if let Some(pred) = predicate
            && !pred.eq(&lit(true))
        {
            filter.expr.update_for_run(filter.run, pred)?;
        }

        Ok(())
    }

    /// Build the filter expression with the given thresholds.
    /// This is now called outside of any locks to reduce critical section time.
    fn build_filter_expression(
        sort_exprs: &[PhysicalSortExpr],
        thresholds: &[ScalarValue],
    ) -> Result<Option<Arc<dyn PhysicalExpr>>> {
        // Create filter expressions for each threshold
        let mut filters: Vec<Arc<dyn PhysicalExpr>> =
            Vec::with_capacity(thresholds.len());

        let mut prev_sort_expr: Option<Arc<dyn PhysicalExpr>> = None;
        for (sort_expr, value) in sort_exprs.iter().zip(thresholds.iter()) {
            // Comparisons on nested types (List, Struct, ...) order NULL elements
            // with fixed default options rather than the sort's `nulls_first`, so
            // `col < threshold` could drop rows that belong in the TopK. Stop at
            // the first nested key: keep rows whose earlier keys equal the
            // threshold and do not filter on this or any later key.
            if value.data_type().is_nested() {
                if let Some(prev) = prev_sort_expr.take() {
                    filters.push(prev);
                }
                break;
            }

            let expr = &sort_expr.expr;
            let nulls_first = sort_expr.options.nulls_first;
            let (precedes, ties): (PhysicalExprRef, PhysicalExprRef) = if value.is_null()
            {
                let precedes = if nulls_first {
                    lit(false)
                } else {
                    is_not_null(Arc::clone(expr))?
                };
                // Only NULL ties a NULL threshold. Adding `expr = NULL` would
                // leave pruning inconclusive even for groups with no NULLs.
                (precedes, is_null(Arc::clone(expr))?)
            } else {
                let op = if sort_expr.options.descending {
                    Operator::Gt
                } else {
                    Operator::Lt
                };
                let threshold = lit(value.clone());
                let comparison = Arc::new(BinaryExpr::new(
                    Arc::clone(expr),
                    op,
                    Arc::clone(&threshold),
                ));
                let precedes: PhysicalExprRef = if nulls_first {
                    Arc::new(BinaryExpr::new(
                        is_null(Arc::clone(expr))?,
                        Operator::Or,
                        comparison,
                    ))
                } else {
                    comparison
                };
                let ties =
                    Arc::new(BinaryExpr::new(Arc::clone(expr), Operator::Eq, threshold));
                (precedes, ties)
            };

            // This key decides the order only when all preceding keys tie.
            match prev_sort_expr.take() {
                None => {
                    prev_sort_expr = Some(ties);
                    filters.push(precedes);
                }
                Some(p) => {
                    filters.push(Arc::new(BinaryExpr::new(
                        Arc::clone(&p),
                        Operator::And,
                        precedes,
                    )));

                    prev_sort_expr =
                        Some(Arc::new(BinaryExpr::new(p, Operator::And, ties)));
                }
            }
        }

        let dynamic_predicate = filters
            .into_iter()
            .reduce(|a, b| Arc::new(BinaryExpr::new(a, Operator::Or, b)));

        Ok(dynamic_predicate)
    }

    /// If input ordering shares a common sort prefix with the TopK,
    /// check if the computation can be finished early.
    ///
    /// This is the case if the last row of the current batch is strictly
    /// greater than either the shared dynamic-filter threshold prefix or the max
    /// row in the local heap, comparing only on the shared prefix columns.
    fn attempt_early_completion(&mut self, batch: &RecordBatch) -> Result<()> {
        let last_row_prefix = self.last_row_common_prefix(batch)?;
        self.finish_if_prefix_past_boundary(last_row_prefix.as_ref())
    }

    /// Encodes the shared sort prefix of the last row of `batch`.
    ///
    /// Returns `None` when the batch is empty (there is no last row) or when
    /// the input ordering shares no prefix with the TopK.
    fn last_row_common_prefix(&self, batch: &RecordBatch) -> Result<Option<Rows>> {
        // Early exit if the batch is empty as there is no last row to extract from it.
        if batch.num_rows() == 0 {
            return Ok(None);
        }

        // common_prefix_row_converter is only `Some` if the input ordering has a common prefix with the TopK,
        // so early exit if it is `None`.
        let Some(prefix_converter) = &self.common_sort_prefix_converter else {
            return Ok(None);
        };

        // Evaluate the prefix for the last row of the current batch.
        let last_row_idx = batch.num_rows() - 1;
        let mut batch_prefix_scratch =
            prefix_converter.empty_rows(1, ESTIMATED_BYTES_PER_ROW); // 1 row with capacity ESTIMATED_BYTES_PER_ROW

        self.append_common_prefix_row(
            prefix_converter,
            batch,
            last_row_idx,
            &mut batch_prefix_scratch,
        )?;
        Ok(Some(batch_prefix_scratch))
    }

    /// Marks the TopK finished when a batch's last-row prefix, as produced by
    /// [`Self::last_row_common_prefix`], lies past the shared or local boundary.
    fn finish_if_prefix_past_boundary(
        &mut self,
        last_row_prefix: Option<&Rows>,
    ) -> Result<()> {
        let Some(batch_prefix_rows) = last_row_prefix else {
            return Ok(());
        };
        let batch_common_prefix_row = batch_prefix_rows.row(0);
        let batch_common_prefix = batch_common_prefix_row.as_ref();

        let finished_by_shared_threshold = self
            .filter
            .read()
            .shared_threshold
            .as_ref()
            .and_then(TopKThreshold::common_prefix_row)
            .map(|common_prefix_row| batch_common_prefix > common_prefix_row)
            .unwrap_or(false);
        if finished_by_shared_threshold {
            self.finished = true;
            return Ok(());
        }

        // Early exit only from the local heap once it has a full boundary row.
        let Some(boundary) = self.current_heap_boundary()? else {
            return Ok(());
        };

        if self.batch_prefix_exceeds_heap_boundary(batch_common_prefix, boundary)? {
            self.finished = true;
        }

        Ok(())
    }

    fn batch_prefix_exceeds_heap_boundary(
        &self,
        batch_common_prefix: &[u8],
        boundary: TopKHeapBoundary<'_>,
    ) -> Result<bool> {
        let Some(heap_common_prefix_row) =
            self.encode_topk_common_prefix_row(boundary)?
        else {
            return Ok(false);
        };

        Ok(batch_common_prefix > heap_common_prefix_row.as_slice())
    }

    fn encode_topk_common_prefix_row(
        &self,
        boundary: TopKHeapBoundary<'_>,
    ) -> Result<Option<Vec<u8>>> {
        let Some(prefix_converter) = &self.common_sort_prefix_converter else {
            return Ok(None);
        };

        let mut scratch = prefix_converter.empty_rows(1, ESTIMATED_BYTES_PER_ROW);
        self.append_common_prefix_row(
            prefix_converter,
            boundary.batch,
            boundary.row.index,
            &mut scratch,
        )?;
        Ok(Some(scratch.row(0).as_ref().to_vec()))
    }

    fn append_common_prefix_row(
        &self,
        prefix_converter: &RowConverter,
        batch: &RecordBatch,
        row_idx: usize,
        scratch: &mut Rows,
    ) -> Result<()> {
        let row = batch.slice(row_idx, 1);
        let prefix_columns: Vec<ArrayRef> = self
            .common_sort_prefix
            .iter()
            .map(|expr| expr.expr.evaluate(&row)?.into_array(1))
            .collect::<Result<_>>()?;

        prefix_converter.append(scratch, &prefix_columns)?;
        Ok(())
    }

    /// Returns the top k results broken into `batch_size` [`RecordBatch`]es, consuming the heap
    pub fn emit(self) -> Result<SendableRecordBatchStream> {
        let Self {
            schema,
            metrics,
            reservation: _,
            batch_size,
            expr: _,
            row_converter: _,
            scratch_rows: _,
            admitted_rows: _,
            memory_pool: _,
            mut heap,
            common_sort_prefix_converter: _,
            common_sort_prefix: _,
            finished: _,
            filter,
        } = self;
        let _timer = metrics.baseline.elapsed_compute().timer(); // time updated on drop

        // Mark this local TopK as emitted. For shared filters, the final
        // local emitter marks the dynamic filter complete.
        filter.read().mark_topk_emitted();

        // break into record batches as needed
        let mut batches = vec![];
        if let Some(mut batch) = heap.emit()? {
            loop {
                if batch.num_rows() <= batch_size {
                    (&batch).record_output(&metrics.baseline);
                    batches.push(Ok(batch));
                    break;
                } else {
                    let head = batch.slice(0, batch_size);
                    (&head).record_output(&metrics.baseline);
                    batches.push(Ok(head));
                    let remaining_length = batch.num_rows() - batch_size;
                    batch = batch.slice(batch_size, remaining_length);
                }
            }
        }
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            schema,
            futures::stream::iter(batches),
        )))
    }

    /// return the size of memory used by this operator, in bytes
    fn size(&self) -> usize {
        size_of::<Self>()
            + self.row_converter.size()
            + self
                .common_sort_prefix_converter
                .as_ref()
                .map_or(0, RowConverter::size)
            + self.scratch_rows.size()
            + self.admitted_rows.capacity() * size_of::<u64>()
            + self.heap.size()
    }
}

struct TopKMetrics {
    /// metrics
    pub baseline: BaselineMetrics,

    /// count of how many rows were replaced in the heap
    pub row_replacements: Count,
}

impl TopKMetrics {
    fn new(metrics: &ExecutionPlanMetricsSet, partition: usize) -> Self {
        Self {
            baseline: BaselineMetrics::new(metrics, partition),
            row_replacements: MetricBuilder::new(metrics)
                .with_category(MetricCategory::Rows)
                .counter("row_replacements", partition),
        }
    }
}

/// Rows a [`RecordBatchStore`] may hold per row still referenced by a heap,
/// before the referencing operator rewrites it.
///
/// A store entry is freed only when the last row referencing it is evicted, so
/// what it holds tracks the *input* rather than the rows retained. Both top-K
/// paths bound that the same way — compact once the store holds this multiple
/// of what is still referenced — and only the denominator differs: one heap's
/// length in [`TopKHeap::maybe_compact`], every partition's retained rows
/// (heap slots, plus ties for `RANK` and groups for `DENSE_RANK`) in
/// [`RecordBatchStore::compact`]. The multiplier avoids compacting when the
/// savings would be marginal.
const STORE_COMPACTION_RATIO: usize = 2;

/// [`TopKHeap::maybe_compact`] copies the values of view columns once the
/// store holds more than this multiple of the bytes it held when the first
/// batch since the last copy was stored.
const STORE_GROWTH_RATIO: usize = 2;

/// [`TopKHeap::maybe_compact`] merges the stored batches once more than one
/// gathered batch per this many heap rows has been stored since the last
/// compaction.
///
/// A batch gathered from a sparse input batch can hold a single row, and its
/// array objects and allocations then weigh about 30 times that row (some
/// 250 bytes per `Int64` column). The store counts buffers only, so neither
/// its rows nor its bytes show that. With this bound the gathered batches
/// weigh about half as much as the heap rows at most. 64 is the smallest of
/// 32, 48, 64, 96 and 128 at which a query that admits one row per batch of
/// 40 `Int64` columns peaks no higher in memory than with whole batches.
const STORE_ROWS_PER_GATHERED_BATCH: usize = 64;

/// [`TopK::insert_batch`] gathers the admitted rows of a sparse batch only
/// if it has at least this many rows. Merging gathered batches at one per
/// [`STORE_ROWS_PER_GATHERED_BATCH`] heap rows then never comes before whole
/// batches would have exceeded [`STORE_COMPACTION_RATIO`] times the heap.
const MIN_GATHERED_BATCH_ROWS: usize = 2 * STORE_ROWS_PER_GATHERED_BATCH;

/// This structure keeps at most the *smallest* k items, using the
/// [arrow::row] format for sort keys. While it is called "topK" for
/// values like `1, 2, 3, 4, 5` the "top 3" really means the
/// *smallest* 3 , `1, 2, 3`, not the *largest* 3 `3, 4, 5`.
///
/// Using the `Row` format handles things such as ascending vs
/// descending and nulls first vs nulls last.
struct TopKHeap {
    /// The maximum number of elements to store in this heap.
    k: usize,
    /// Storage for up at most `k` items using a BinaryHeap. Reversed
    /// so that the smallest k so far is on the top
    inner: BinaryHeap<TopKRow>,
    /// Storage the original row values (TopKRow only has the sort key)
    store: RecordBatchStore,
    /// The size of all owned data held by this heap
    owned_bytes: usize,
    /// When [`Self::maybe_compact`] copies the values of view columns next.
    view_copy: ViewCopy,
    /// The stored batches that were gathered from sparse batches, each with
    /// the number of rows of its input batch that were left out of it.
    left_out: HashMap<u32, usize>,
    /// The sum of those numbers: with [`RecordBatchStore::total_rows`], the
    /// rows the store would hold if those batches were stored whole.
    left_out_rows: usize,
}

/// When [`TopKHeap::maybe_compact`] copies the values of view columns out of
/// sparsely used data buffers.
#[derive(Debug, Clone, Copy, PartialEq)]
enum ViewCopy {
    /// No compaction and no rows gathered from a sparse batch yet: whichever
    /// comes first records the size of the store.
    NotCompacted,
    /// Values were copied by the last compaction. The size of the store is
    /// recorded when the next batch is stored, so that it includes the
    /// buffers that batch shares with the batches after it.
    Copied,
    /// The bytes the store held then. Values are copied once it holds more
    /// than [`STORE_GROWTH_RATIO`] times as much.
    Grows(usize),
}

impl TopKHeap {
    fn new(k: usize) -> Self {
        assert!(k > 0);
        Self {
            k,
            inner: BinaryHeap::new(),
            store: RecordBatchStore::new(),
            owned_bytes: 0,
            view_copy: ViewCopy::NotCompacted,
            left_out: HashMap::new(),
            left_out_rows: 0,
        }
    }

    /// Register a [`RecordBatch`] with the heap, returning the
    /// appropriate entry
    pub fn register_batch(&mut self, batch: RecordBatch) -> RecordBatchEntry {
        self.store.register(batch)
    }

    /// Insert a [`RecordBatchEntry`] created by a previous call to
    /// [`Self::register_batch`] into storage.
    pub fn insert_batch_entry(&mut self, entry: RecordBatchEntry) {
        self.store.insert(entry);
        if self.view_copy == ViewCopy::Copied {
            self.view_copy = ViewCopy::Grows(self.store.batches_size);
        }
    }

    /// [`Self::insert_batch_entry`] for an entry that holds the rows gathered
    /// from a sparse batch. In a view column they keep the data buffers of the
    /// whole batch, which the row count does not show, so from the first such
    /// entry on [`Self::maybe_compact`] also goes by the bytes of the store
    /// while it holds such entries, and by their number. `input_rows` is the
    /// number of rows of the sparse batch.
    fn insert_gathered_batch_entry(
        &mut self,
        entry: RecordBatchEntry,
        input_rows: usize,
    ) {
        if entry.uses > 0 {
            let left_out = input_rows - entry.batch.num_rows();
            self.left_out.insert(entry.id, left_out);
            self.left_out_rows += left_out;
        }
        self.insert_batch_entry(entry);
        if self.view_copy == ViewCopy::NotCompacted {
            self.view_copy = ViewCopy::Grows(self.store.batches_size);
        }
    }

    /// Whether the store holds enough more than the size recorded for
    /// [`Self::maybe_compact`] to copy the values of view columns.
    fn has_grown(&self) -> bool {
        match self.view_copy {
            ViewCopy::Grows(size) => {
                self.store.batches_size > STORE_GROWTH_RATIO.saturating_mul(size)
            }
            ViewCopy::NotCompacted | ViewCopy::Copied => false,
        }
    }

    /// Returns the largest value stored by the heap if there are k
    /// items, otherwise returns None. Remember this structure is
    /// keeping the "smallest" k values
    fn max(&self) -> Option<&TopKRow> {
        if self.inner.len() < self.k {
            None
        } else {
            self.inner.peek()
        }
    }

    /// Adds `row` to this heap. If inserting this new item would
    /// increase the size past `k`, removes the previously smallest
    /// item.
    fn add(
        &mut self,
        batch_entry: &mut RecordBatchEntry,
        row: impl AsRef<[u8]>,
        index: usize,
    ) {
        let batch_id = batch_entry.id;
        batch_entry.uses += 1;

        assert!(self.inner.len() <= self.k);
        let row = row.as_ref();

        // Reuse storage for evicted item if possible
        if self.inner.len() == self.k {
            let mut prev_min = self.inner.peek_mut().unwrap();

            // Update batch use
            if prev_min.batch_id == batch_entry.id {
                batch_entry.uses -= 1;
            } else {
                let stored = self.store.len();
                self.store.unuse(prev_min.batch_id);
                if self.store.len() < stored {
                    // The batch is freed, and with it the rows left out of it
                    let left_out = self.left_out.remove(&prev_min.batch_id);
                    self.left_out_rows -= left_out.unwrap_or(0);
                }
            }

            // update memory accounting
            self.owned_bytes -= prev_min.owned_size();

            prev_min.replace_with(row, batch_id, index);

            self.owned_bytes += prev_min.owned_size();
        } else {
            let new_row = TopKRow::new(row, batch_id, index);
            self.owned_bytes += new_row.owned_size();
            // put the new row into the heap
            self.inner.push(new_row);
        }
    }

    /// Returns the values stored in this heap, from values low to
    /// high, as a single [`RecordBatch`], resetting the inner heap
    pub fn emit(&mut self) -> Result<Option<RecordBatch>> {
        Ok(self.emit_with_state()?.0)
    }

    /// Returns the values stored in this heap, from values low to
    /// high, as a single [`RecordBatch`], and a sorted vec of the
    /// current heap's contents
    fn emit_with_state(&mut self) -> Result<(Option<RecordBatch>, Vec<TopKRow>)> {
        // generate sorted rows
        let topk_rows = std::mem::take(&mut self.inner).into_sorted_vec();

        if self.store.is_empty() {
            return Ok((None, topk_rows));
        }

        // The batch ids are not continuous, so `indices` below is built through
        // the store's "batch_id -> array_pos" mapping.
        let (record_batches, batch_id_array_pos) = self.store.positional();

        let indices: Vec<_> = topk_rows
            .iter()
            .map(|k| (batch_id_array_pos[&k.batch_id], k.index))
            .collect();

        // At this point `indices` contains indexes within the
        // rows and `input_arrays` contains a reference to the
        // relevant RecordBatch for that index. `interleave_record_batch` pulls
        // them together into a single new batch
        let new_batch = interleave_record_batch(&record_batches, &indices)?;

        Ok((Some(new_batch), topk_rows))
    }

    /// Compact this heap, rewriting all stored batches into a single
    /// input batch. `reservation` is grown for the values and views
    /// [`compact_view_buffers`] allocates; the caller resizes it to
    /// [`Self::size`] afterwards.
    ///
    /// The rows do not bound what a view column holds: `interleave` keeps every
    /// data buffer a kept row points into. The values of sparsely used buffers
    /// are copied out, but only once the store has grown (see [`ViewCopy`]),
    /// not at every compaction. Batches can share a buffer, as those of a
    /// Parquet row group share its dictionary, and rows copied earlier no
    /// longer point into it, so it would look sparse every time and be copied
    /// out a few rows at a time. Growth is measured from the first batch
    /// stored after a copy, which brings such a buffer back. And a copy scans
    /// and rewrites the views of every kept row, which is only worth it for
    /// the bytes it frees.
    ///
    /// Gathering puts compaction off: where whole batches would exceed the
    /// row count at once, gathered rows let the store grow to twice its
    /// compacted size before it is rewritten. With `pool_is_tight` that is
    /// not done: the store is also compacted when the row count of whole
    /// batches would have triggered it, so that the gather does not make it
    /// hold more when memory is short.
    ///
    /// `shared` are the buffers in which the rows of the batch stored last
    /// share values ([`shared_view_buffers`]), such as the dictionary of the
    /// row group being read. The batches after it are likely to bring them
    /// back, so their values are not copied, or the copies would stay next
    /// to the buffer.
    pub fn maybe_compact(
        &mut self,
        reservation: &MemoryReservation,
        pool_is_tight: bool,
        shared: &[NonNull<u8>],
    ) -> Result<()> {
        // Don't compact if there's only one batch (compacting into itself is pointless)
        if self.store.len() <= 1 {
            return Ok(());
        }

        let total_rows = self.store.total_rows;
        let num_rows = self.inner.len();

        // Compact when the store holds more than STORE_COMPACTION_RATIO x what
        // the compacted result would need. The multiplier avoids compacting when the
        // savings would be marginal. Rows gathered from sparse batches keep the
        // row count low while their data buffers add up, so while gathered
        // batches are stored the bytes trigger a compaction too. Whole
        // batches compact when their rows say so, and `grown` then only
        // decides whether that compaction copies values.
        let grown = self.has_grown();
        let gathered_batches = self.left_out.len();
        let grown_triggers = grown && gathered_batches > 0;
        // The gathered batches themselves cost memory that neither count
        // shows, so many of them are merged as well. Such a compaction
        // follows `num_rows / STORE_ROWS_PER_GATHERED_BATCH` gathered batches,
        // which keeps its cost per batch constant.
        let many_batches = gathered_batches * STORE_ROWS_PER_GATHERED_BATCH > num_rows;
        let as_whole_batches = pool_is_tight
            && total_rows + self.left_out_rows > num_rows * STORE_COMPACTION_RATIO;
        if total_rows <= num_rows * STORE_COMPACTION_RATIO
            && !grown_triggers
            && !many_batches
            && !as_whole_batches
        {
            return Ok(());
        }

        // at first, compact the entire thing always into a new batch
        // (maybe we can get fancier in the future about ignoring
        // batches that have a high usage ratio already

        // Note: new batch is in the same order as inner
        let (new_batch, mut topk_rows) = self.emit_with_state()?;
        let Some(mut new_batch) = new_batch else {
            return Ok(());
        };
        // The first compaction records the size of the store
        let mut record_size = self.view_copy == ViewCopy::NotCompacted;
        let mut copied = false;
        if grown {
            match compact_view_buffers(&new_batch, reservation, shared)? {
                ViewCompaction::Copied(compacted) => {
                    new_batch = compacted;
                    copied = true;
                }
                // Nothing to copy: the store has to outgrow the size it has now
                ViewCompaction::Unchanged => record_size = true,
                // Keep the baseline so the next compaction can retry the copy
                ViewCompaction::Refused => {}
            }
        }

        // clear all old entries in store (this invalidates all
        // store_ids in `inner`)
        self.store.clear();
        // Many gathered batches may have grown the map
        self.store.batches.shrink_to_fit();
        self.left_out = HashMap::new();
        self.left_out_rows = 0;

        let mut batch_entry = self.register_batch(new_batch);
        batch_entry.uses = num_rows;

        // rewrite all existing entries to use the new batch, and
        // remove old entries. The sortedness and their relative
        // position do not change
        for (i, topk_row) in topk_rows.iter_mut().enumerate() {
            topk_row.batch_id = batch_entry.id;
            topk_row.index = i;
        }
        self.insert_batch_entry(batch_entry);
        // restore the heap
        self.inner = BinaryHeap::from(topk_rows);

        if copied {
            self.view_copy = ViewCopy::Copied;
        } else if record_size {
            self.view_copy = ViewCopy::Grows(self.store.batches_size);
        }

        Ok(())
    }

    /// return the size of memory used by this heap, in bytes
    fn size(&self) -> usize {
        size_of::<Self>()
            + (self.inner.capacity() * size_of::<TopKRow>())
            + self.store.size()
            + self.left_out.capacity() * (size_of::<u32>() + size_of::<usize>())
            + self.owned_bytes
    }
}

/// The values in a data buffer of a view column are copied out of it when the
/// rows of the compacted batch use less than one in this many of its bytes:
/// less than half, the same threshold as arrow's `BatchCoalescer` and
/// `FilterExec`, so that the copy allocates less than half of what it frees.
/// A copy that later compactions leave sparse is copied again, each time into
/// less than half of the previous size.
const VIEW_BUFFER_SPARSE_RATIO: usize = 2;

/// Each compaction that copies adds a buffer to the compacted batch. Buffers
/// smaller than this are also copied, if that reduces the number of buffers of
/// the column, so that they do not accumulate.
const VIEW_BUFFER_SMALL_BYTES: usize = 4096;

/// What [`compact_view_buffers`] did.
enum ViewCompaction {
    /// Nothing to copy and no buffer to drop.
    Unchanged,
    /// The pool refused the copies, so the batch is left as it is.
    Refused,
    /// The batch with the copies.
    Copied(RecordBatch),
}

/// Copies the values that the top-level `Utf8View` / `BinaryView` columns of
/// `batch` reference in sparsely used data buffers into one new buffer per
/// column.
///
/// `batch` interleaves the stored batches, and `interleave_record_batch` keeps
/// every data buffer a kept row points into, so a few rows from each input
/// batch would keep its whole buffer. Buffers no valid view references are
/// dropped (see [`ReferencedBuffers`]).
///
/// - Judged: each allocation, as the store's memory tracker charges it, by the
///   bytes all top-level view columns of `batch` reference in any slice of it
///   against its capacity. Bytes that views share count once per view, so a
///   Parquet dictionary's buffer is rarely sparse.
/// - Copied: allocations used less than half
///   ([`VIEW_BUFFER_SPARSE_RATIO`]), in every column, so that the copy frees
///   them. If a nested column or a column outside the store also references
///   one, the copy (less than half of it) is made once and it stays.
/// - Merged: buffers smaller than [`VIEW_BUFFER_SMALL_BYTES`] go into the copy
///   of their column when that reduces its number of buffers, unless their
///   kept bytes exceed their capacity, so values many views share are not
///   expanded.
/// - Reserved: the copies and the new views are reserved before they are made.
///   If the pool refuses, the batch is left as it is.
/// - Left alone: the allocations in `shared`, which the caller expects to
///   come back with the next batch.
/// - Not handled: view arrays nested in other types, and columns whose copy
///   would exceed `i32::MAX` bytes, the limit of one buffer (not copied).
fn compact_view_buffers(
    batch: &RecordBatch,
    reservation: &MemoryReservation,
    shared: &[NonNull<u8>],
) -> Result<ViewCompaction> {
    let mut columns: Vec<(usize, ReferencedViews)> = Vec::new();
    for (c, column) in batch.columns().iter().enumerate() {
        if let Some(referenced) = ReferencedViews::of(column) {
            columns.push((c, referenced));
        }
    }
    if columns.is_empty() {
        return Ok(ViewCompaction::Unchanged);
    }

    // The capacity of each allocation and the bytes referenced in it
    let mut allocations: HashMap<NonNull<u8>, (usize, usize)> = HashMap::new();
    for (_, referenced) in &columns {
        for (buffer, used) in
            (referenced.kept().iter()).zip(referenced.referenced_bytes())
        {
            let allocation = allocations.entry(buffer.data_ptr()).or_insert((0, 0));
            allocation.0 = allocation.0.max(buffer.capacity());
            // Shared bytes count once per view, so the sums saturate
            allocation.1 = allocation.1.saturating_add(*used);
        }
    }
    let sparse = |buffer: &Buffer| {
        let (capacity, used) = allocations[&buffer.data_ptr()];
        capacity > VIEW_BUFFER_SPARSE_RATIO.saturating_mul(used)
            && !shared.contains(&buffer.data_ptr())
    };
    let is_small = |buffer: &Buffer| {
        let (capacity, used) = allocations[&buffer.data_ptr()];
        capacity < VIEW_BUFFER_SMALL_BYTES
            && used <= capacity
            && !shared.contains(&buffer.data_ptr())
    };

    let mut copy_bytes = 0usize;
    let copies: Vec<Vec<bool>> = columns
        .iter()
        .map(|(_, referenced)| {
            let kept = referenced.kept();
            let mut copy: Vec<bool> = kept.iter().map(sparse).collect();
            let small: Vec<bool> = kept.iter().map(is_small).collect();
            let candidates = (copy.iter().zip(&small)).filter(|(a, b)| **a || **b);
            if candidates.count() > 1 {
                for (copy, small) in copy.iter_mut().zip(small) {
                    *copy |= small;
                }
            }
            let bytes = referenced.copy_bytes(&copy);
            // The copy of a column goes into one buffer, which view offsets
            // limit (`apply_copying` would not copy)
            if i32::try_from(bytes).is_err() {
                return vec![];
            }
            copy_bytes = copy_bytes.saturating_add(bytes);
            copy
        })
        .collect();
    // A rewritten column also allocates new views while `batch` still holds
    // the old ones
    let views = batch.num_rows().saturating_mul(size_of::<u128>());
    let rewritten = (columns.iter().zip(&copies))
        .filter(|((_, r), copy)| copy.contains(&true) || !r.is_unchanged())
        .count();
    if rewritten == 0 {
        return Ok(ViewCompaction::Unchanged);
    }
    if reservation
        .try_grow(copy_bytes.saturating_add(rewritten.saturating_mul(views)))
        .is_err()
    {
        return Ok(ViewCompaction::Refused);
    }

    let mut new_columns = batch.columns().to_vec();
    for ((c, referenced), copy) in columns.into_iter().zip(copies) {
        if copy.contains(&true) || !referenced.is_unchanged() {
            new_columns[c] = referenced.apply_copying(&copy);
        }
    }
    let compacted = RecordBatch::try_new(batch.schema(), new_columns)?;
    Ok(ViewCompaction::Copied(compacted))
}

/// [`shared_view_buffers`] reads one view in this many.
const SHARED_VIEW_SAMPLE_STEP: usize = 16;

/// The data buffers of the top-level view columns of `batch` in which its
/// rows share values, as in the dictionary of a Parquet row group: the views
/// reference more than twice the bytes the allocation holds.
///
/// This runs for the batch that makes the store grow enough for a copy, so
/// it is an estimate from one view in [`SHARED_VIEW_SAMPLE_STEP`]. A buffer
/// it misses has the values of its kept rows copied and comes back with the
/// next batch, next to that copy. One it takes by mistake is left out of
/// this copy only: the next one judges it by the batch stored last then.
fn shared_view_buffers(batch: &RecordBatch) -> Vec<NonNull<u8>> {
    shared_view_buffers_sampled(batch, SHARED_VIEW_SAMPLE_STEP)
}

/// [`shared_view_buffers`] reading one view in `step`.
fn shared_view_buffers_sampled(batch: &RecordBatch, step: usize) -> Vec<NonNull<u8>> {
    fn scan<T: ByteViewType>(
        array: &GenericByteViewArray<T>,
        step: usize,
        shared: &mut Vec<NonNull<u8>>,
    ) {
        let views = array.views();
        let sampled = views.len().div_ceil(step);
        // The capacity of each allocation and the bytes the sampled views
        // reference in it. Several entries can be slices of one allocation
        let mut allocations: HashMap<NonNull<u8>, (usize, usize)> = HashMap::new();
        let buffers = array.data_buffers();
        for buffer in buffers.iter() {
            let allocation = allocations.entry(buffer.data_ptr()).or_insert((0, 0));
            allocation.0 = allocation.0.max(buffer.capacity());
        }
        for i in 0..sampled {
            let index = sampled_view(i, step).min(views.len() - 1);
            let view = ByteView::from(views[index]);
            // The view of a null row may hold anything
            if view.length > MAX_INLINE_VIEW_LEN
                && array.is_valid(index)
                && let Some(buffer) = buffers.get(view.buffer_index as usize)
            {
                let allocation = allocations.get_mut(&buffer.data_ptr());
                let bytes = &mut allocation.expect("listed above").1;
                *bytes = bytes.saturating_add(view.length as usize);
            }
        }
        shared.extend(
            allocations
                .into_iter()
                .filter_map(|(ptr, (capacity, bytes))| {
                    sample_shares_values(bytes, sampled, views.len(), capacity)
                        .then_some(ptr)
                }),
        );
    }
    let mut shared = Vec::new();
    for column in batch.columns() {
        match column.data_type() {
            DataType::Utf8View => scan(column.as_string_view(), step, &mut shared),
            DataType::BinaryView => scan(column.as_binary_view(), step, &mut shared),
            _ => {}
        }
    }
    shared
}

/// The index of the `i`-th view [`shared_view_buffers`] reads: one in each
/// run of `step` views, at a place that varies from run to run, so that a
/// layout that repeats every few rows is not read at the same place each
/// time.
fn sampled_view(i: usize, step: usize) -> usize {
    let place = (i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 32;
    i * step + place as usize % step
}

/// Whether `views` views reference more than twice `capacity` bytes, if
/// `sampled` of them reference `sampled_bytes`.
fn sample_shares_values(
    sampled_bytes: usize,
    sampled: usize,
    views: usize,
    capacity: usize,
) -> bool {
    // In `u128`, as the products can exceed `u64`: a > 2 * b as a - b > b
    let referenced = sampled_bytes as u128 * views as u128;
    let held = capacity as u128 * sampled as u128;
    referenced > held && referenced - held > held
}

/// [`ReferencedBuffers`] of a `Utf8View` or `BinaryView` column.
enum ReferencedViews<'a> {
    Utf8(ReferencedBuffers<'a, StringViewType>),
    Binary(ReferencedBuffers<'a, BinaryViewType>),
}

impl<'a> ReferencedViews<'a> {
    /// `None` if `column` is not a view column or has no data buffers.
    fn of(column: &'a ArrayRef) -> Option<Self> {
        fn scan<T: ByteViewType>(
            array: &GenericByteViewArray<T>,
        ) -> Option<ReferencedBuffers<'_, T>> {
            (!array.data_buffers().is_empty())
                .then(|| ReferencedBuffers::with_referenced_bytes(array))
        }
        if let Some(array) = column.as_string_view_opt() {
            scan(array).map(Self::Utf8)
        } else {
            scan(column.as_binary_view_opt()?).map(Self::Binary)
        }
    }

    fn kept(&self) -> &[Buffer] {
        match self {
            Self::Utf8(r) => r.kept(),
            Self::Binary(r) => r.kept(),
        }
    }

    fn referenced_bytes(&self) -> &[usize] {
        match self {
            Self::Utf8(r) => r.referenced_bytes(),
            Self::Binary(r) => r.referenced_bytes(),
        }
    }

    fn is_unchanged(&self) -> bool {
        match self {
            Self::Utf8(r) => r.is_unchanged(),
            Self::Binary(r) => r.is_unchanged(),
        }
    }

    fn copy_bytes(&self, copy: &[bool]) -> usize {
        match self {
            Self::Utf8(r) => r.copy_bytes(copy),
            Self::Binary(r) => r.copy_bytes(copy),
        }
    }

    fn apply_copying(self, copy: &[bool]) -> ArrayRef {
        match self {
            Self::Utf8(r) => Arc::new(r.apply_copying(copy)),
            Self::Binary(r) => Arc::new(r.apply_copying(copy)),
        }
    }
}

/// Represents one of the top K rows held in this heap. Orders
/// according to memcmp of row (e.g. the arrow Row format, but could
/// also be primitive values)
///
/// Reuses allocations to minimize runtime overhead of creating new Vecs
#[derive(Debug, PartialEq)]
struct TopKRow {
    /// the value of the sort key for this row. This contains the
    /// bytes that could be stored in `OwnedRow` but uses `Vec<u8>` to
    /// reuse allocations.
    row: Vec<u8>,
    /// the RecordBatch this row came from: an id into a [`RecordBatchStore`]
    batch_id: u32,
    /// the index in this record batch the row came from
    index: usize,
}

impl TopKRow {
    /// Create a new TopKRow with new allocation
    fn new(row: impl AsRef<[u8]>, batch_id: u32, index: usize) -> Self {
        Self {
            row: row.as_ref().to_vec(),
            batch_id,
            index,
        }
    }

    // Replace the existing row capacity with new values
    fn replace_with(&mut self, new_row: impl AsRef<[u8]>, batch_id: u32, index: usize) {
        self.row.clear();
        self.row.extend_from_slice(new_row.as_ref());

        self.batch_id = batch_id;
        self.index = index;
    }

    /// Returns the number of bytes owned by this row in the heap (not
    /// including itself)
    fn owned_size(&self) -> usize {
        self.row.capacity()
    }

    /// Returns a slice to the owned row value
    fn row(&self) -> &[u8] {
        self.row.as_slice()
    }
}

impl Eq for TopKRow {}

impl PartialOrd for TopKRow {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        // TODO PartialOrd is not consistent with PartialEq; PartialOrd contract is violated
        Some(self.cmp(other))
    }
}

impl Ord for TopKRow {
    fn cmp(&self, other: &Self) -> Ordering {
        self.row.cmp(&other.row)
    }
}

#[derive(Debug)]
struct RecordBatchEntry {
    id: u32,
    batch: RecordBatch,
    // for this batch, how many times has it been used
    uses: usize,
}

/// This structure tracks [`RecordBatch`] by an id so that:
///
/// 1. The baches can be tracked via an id that can be copied cheaply
/// 2. The total memory held by all batches is tracked
#[derive(Debug)]
struct RecordBatchStore {
    /// id generator
    next_id: u32,
    /// storage
    batches: HashMap<u32, RecordBatchEntry>,
    /// Counts the buffers of the stored batches. Stored input batches can be
    /// zero-copy slices of one larger batch, which keep all of its buffers
    /// alive, so each shared buffer is counted once.
    batch_memory: RecordBatchMemoryTracker,
    /// total size of all record batches tracked by this store
    batches_size: usize,
    /// row count of all the batches
    total_rows: usize,
}

impl RecordBatchStore {
    fn new() -> Self {
        Self {
            next_id: 0,
            batches: HashMap::new(),
            batch_memory: RecordBatchMemoryTracker::new(),
            batches_size: 0,
            total_rows: 0,
        }
    }

    /// Register this batch with the store and assign an ID. No
    /// attempt is made to compare this batch to other batches
    pub fn register(&mut self, batch: RecordBatch) -> RecordBatchEntry {
        let id = self.next_id;
        self.next_id += 1;
        RecordBatchEntry { id, batch, uses: 0 }
    }

    /// The id the next [`Self::register`] call will assign.
    fn next_batch_id(&self) -> u32 {
        self.next_id
    }

    /// Insert a record batch entry into this store, tracking its
    /// memory use, if it has any uses
    pub fn insert(&mut self, entry: RecordBatchEntry) {
        // uses of 0 means that none of the rows in the batch were stored in the topk
        if entry.uses > 0 {
            self.batches_size += self.batch_memory.count_batch(&entry.batch);
            self.total_rows += entry.batch.num_rows();
            self.batches.insert(entry.id, entry);
        }
    }

    /// Gather `rows` of `batch` into the entry the slots already know as `id`,
    /// the [`Self::next_batch_id`] read before the admission pass, and insert
    /// it with `uses` uses; or do nothing if no slot still points at it,
    /// leaving the id to the next batch.
    ///
    /// For the partitioned operators' decide-then-gather: each slot's row is
    /// its position in `rows`, which the gather keeps.
    fn insert_rows(
        &mut self,
        batch: &RecordBatch,
        rows: &[u32],
        id: u32,
        uses: usize,
    ) -> Result<()> {
        if uses == 0 {
            return Ok(());
        }
        let gather_idx = UInt32Array::from_iter_values(rows.iter().copied());
        let mut entry = self.register(take_record_batch(batch, &gather_idx)?);
        debug_assert_eq!(
            entry.id, id,
            "the id handed to the slots must be the id the gather got"
        );
        entry.uses = uses;
        self.insert(entry);
        Ok(())
    }

    /// Clear all values in this store, invalidating all previous batch ids
    fn clear(&mut self) {
        self.batches.clear();
        self.batch_memory = RecordBatchMemoryTracker::new();
        self.batches_size = 0;
        self.total_rows = 0;
    }

    fn get(&self, id: u32) -> Option<&RecordBatchEntry> {
        self.batches.get(&id)
    }

    /// returns the total number of batches stored in this store
    fn len(&self) -> usize {
        self.batches.len()
    }

    /// The stored batches in iteration order, paired with the
    /// `batch_id -> position` map that indexes them.
    ///
    /// `interleave_record_batch` addresses its inputs positionally while this
    /// store keys them by a non-contiguous id, so every caller that interleaves
    /// out of the store needs both. The batches are borrowed; a caller that
    /// needs them to outlive the store clones them itself.
    fn positional(&self) -> (Vec<&RecordBatch>, HashMap<u32, usize>) {
        Self::positional_of(&self.batches)
    }

    /// [`Self::positional`] over the `batches` field alone, so a caller can
    /// hold it while updating the store's other fields.
    fn positional_of(
        entries: &HashMap<u32, RecordBatchEntry>,
    ) -> (Vec<&RecordBatch>, HashMap<u32, usize>) {
        let mut batches = Vec::with_capacity(entries.len());
        let mut positions = HashMap::with_capacity(entries.len());
        for (pos, (batch_id, entry)) in entries.iter().enumerate() {
            batches.push(&entry.batch);
            positions.insert(*batch_id, pos);
        }
        (batches, positions)
    }

    /// Whether the store holds more than [`STORE_COMPACTION_RATIO`]× the
    /// `live_slots` rows still referenced, so [`Self::compact`] would run.
    fn needs_compaction(&self, live_slots: usize) -> bool {
        self.total_rows > live_slots * STORE_COMPACTION_RATIO
    }

    /// returns true if the store has nothing stored
    fn is_empty(&self) -> bool {
        self.batches.is_empty()
    }

    /// remove a use from the specified batch id. If the use count
    /// reaches zero the batch entry is removed from the store
    ///
    /// panics if there were no remaining uses of id
    pub fn unuse(&mut self, id: u32) {
        self.unuse_n(id, 1);
    }

    /// [`Self::unuse`] `n` times over, with one lookup.
    ///
    /// panics if `id` has fewer than `n` remaining uses
    fn unuse_n(&mut self, id: u32, n: usize) {
        let remove = if let Some(batch_entry) = self.batches.get_mut(&id) {
            batch_entry.uses = batch_entry.uses.checked_sub(n).expect("underflow");
            batch_entry.uses == 0
        } else {
            panic!("No entry for id {id}");
        };

        if remove {
            let old_entry = self.batches.remove(&id).unwrap();
            self.batches_size = self
                .batches_size
                .checked_sub(self.batch_memory.uncount_batch(&old_entry.batch))
                .unwrap();

            self.total_rows = self
                .total_rows
                .checked_sub(old_entry.batch.num_rows())
                .unwrap();
        }
    }

    /// returns the size of memory used by this store, including all
    /// referenced `RecordBatch`es, in bytes
    pub fn size(&self) -> usize {
        size_of::<Self>()
            + self.batches.capacity() * (size_of::<u32>() + size_of::<RecordBatchEntry>())
            + self.batches_size
    }

    /// Rewrite the store to hold only the rows `partitions` still reference,
    /// once it holds [`STORE_COMPACTION_RATIO`]× more than the `live_slots` of
    /// them, and repoint every partition at the rows' new places.
    /// [`PartitionedTopK`], [`PartitionedTopKRank`] and
    /// [`PartitionedTopKDenseRank`] call this at the end of every
    /// `insert_batch`.
    ///
    /// An entry holds every row *admitted* from its input batch and is freed
    /// only when the last of them is evicted, so when survivors spread thinly
    /// one live row keeps a whole entry resident and residency tracks the
    /// *input*, not `partitions × K`: 512 partitions of `K = 1` fed 512 batches
    /// pin 131 K rows to retain 512. Nothing else bounds that. A single entry is
    /// no exception — rows admitted then superseded within their own batch stay
    /// in the gather unreferenced — so this does not skip a one-entry store.
    /// `RANK` ties add a second way to leave rows unreferenced, since a
    /// boundary move releases every tie of the partition at once, and
    /// `DENSE_RANK` a third, since an eviction releases a whole group.
    ///
    /// Amortized O(1) per admitted row: one pass over the live slots, and it
    /// cannot recur until the store has taken on another `live_slots` rows.
    ///
    /// Rows are rewritten into `batch_size` chunks (shorter where
    /// [`interleave_fitting`] splits one), not one batch: an entry is
    /// released only when its last slot is evicted, so a single batch of every
    /// live row would free nothing until every partition has churned.
    ///
    /// Peak residency is the old store plus the new one, since chunks are
    /// built before the old entries drop. Each chunk is reported to
    /// `reservation` as it is built, for what it adds beyond buffers the old
    /// store already holds (a view or shared-dictionary payload shares them),
    /// so the pool sees that peak, but does not refuse it: compaction frees
    /// memory, and refusing its peak would fail a query that fits once it is
    /// done. The caller puts the reservation back afterwards and checks the
    /// compacted size. Coordinates are resolved one chunk at a time, so the
    /// bookkeeping is bounded by `batch_size`, not by the live rows.
    ///
    /// All-or-nothing: plan the move and interleave, the fallible steps,
    /// before rewriting the slots and the store. A failure leaves the
    /// operator as it was rather than holding slots pointing at ids the store
    /// never got.
    fn compact<P: StoreSlots>(
        &mut self,
        partitions: &mut HashMap<Vec<u8>, P>,
        reservation: &mut MemoryReservation,
        live_slots: usize,
        batch_size: usize,
    ) -> Result<()> {
        if !self.needs_compaction(live_slots) {
            return Ok(());
        }

        let first_id = self.next_batch_id();
        // The slot's old place in walk order, so debug builds can check the
        // repoint walk below visits the slots in the same order.
        #[cfg(debug_assertions)]
        let mut walked: Vec<StoreRef> = Vec::with_capacity(live_slots);
        let mut chunks: Vec<RecordBatch> =
            Vec::with_capacity(live_slots.div_ceil(batch_size));
        // How many of `chunks` the store's memory tracker has counted, to undo
        // on failure.
        let mut counted = 0usize;
        let built = (|| -> Result<()> {
            let (old, array_pos) = Self::positional_of(&self.batches);
            let mut remap = vec![usize::MAX; old.len()];
            // The columns that can hold a dictionary, and how many dictionary
            // values each old batch holds in each, for `gc_grown_dictionaries`.
            let dictionary_columns: Vec<usize> = old.first().map_or(vec![], |batch| {
                (0..batch.num_columns())
                    .filter(|&c| has_dictionary(batch.schema_ref().field(c).data_type()))
                    .collect()
            });
            let held: Vec<Vec<usize>> = if dictionary_columns.is_empty() {
                vec![]
            } else {
                old.iter()
                    .map(|batch| {
                        dictionary_columns
                            .iter()
                            .map(|&c| dictionary_values_held(&batch.column(c).to_data()))
                            .collect()
                    })
                    .collect()
            };
            let mut coords: Vec<(usize, usize)> =
                Vec::with_capacity(batch_size.min(live_slots));
            // The `n`th slot this walk visits moves to the `n`th row of the
            // compacted store. The repoint walk below finds each slot's new
            // place by counting, which holds because an unmodified map yields
            // `values()` and `values_mut()` in the same order, and
            // `StoreSlots` requires `store_rows` and `repoint` to agree.
            let mut slots = partitions.values().flat_map(P::store_rows);
            loop {
                coords.clear();
                for at in slots.by_ref().take(batch_size) {
                    let pos = *array_pos
                        .get(&at.batch_id)
                        .expect("a live slot's batch_id is present in the store");
                    coords.push((pos, at.row as usize));
                    #[cfg(debug_assertions)]
                    walked.push(at);
                }
                if coords.is_empty() {
                    return Ok(());
                }
                interleave_fitting(&old, &coords, &mut remap, &mut chunks)?;
                if !dictionary_columns.is_empty() {
                    // The most each column held in any batch this chunk drew
                    // from, which bounds a chunk the kernel did not inflate.
                    let mut most = vec![0usize; dictionary_columns.len()];
                    for &(pos, _) in &coords {
                        for (m, &h) in most.iter_mut().zip(&held[pos]) {
                            *m = (*m).max(h);
                        }
                    }
                    for chunk in &mut chunks[counted..] {
                        if let Some(gc) =
                            gc_grown_dictionaries(chunk, &dictionary_columns, &most)?
                        {
                            *chunk = gc;
                        }
                    }
                }
                // Counted against the old store's buffers, so what a chunk
                // shares with it adds nothing.
                for chunk in &chunks[counted..] {
                    let bytes = self.batch_memory.count_batch(chunk);
                    counted += 1;
                    // Infallible: compaction frees memory, so refusing its peak
                    // would fail a query that fits once it is done.
                    reservation.grow(bytes);
                }
            }
        })();
        if let Err(e) = built {
            // Uncounted before the chunks drop, as the tracker requires.
            for chunk in &chunks[..counted] {
                self.batch_memory.uncount_batch(chunk);
            }
            return Err(e);
        }
        debug_assert_eq!(
            chunks.iter().map(RecordBatch::num_rows).sum::<usize>(),
            live_slots,
            "live_slots must count exactly the slots that reference the store"
        );
        #[cfg(debug_assertions)]
        debug_assert_eq!(
            walked
                .iter()
                .collect::<std::collections::HashSet<_>>()
                .len(),
            walked.len(),
            "two slots must not share a store row"
        );

        // A chunk split to fit a dictionary key holds fewer than `batch_size`
        // rows, so the slots are counted off chunk by chunk.
        let mut moved_to = 0usize;
        let (mut chunk_idx, mut row) = (0usize, 0usize);
        for partition in partitions.values_mut() {
            partition.repoint(|at| {
                #[cfg(debug_assertions)]
                assert_eq!(
                    walked[moved_to], at,
                    "store_rows and repoint must visit slots in the same order"
                );
                #[cfg(not(debug_assertions))]
                let _ = at;
                if row == chunks[chunk_idx].num_rows() {
                    chunk_idx += 1;
                    row = 0;
                }
                let new_place = StoreRef {
                    batch_id: first_id + chunk_idx as u32,
                    row: row as u32,
                };
                row += 1;
                moved_to += 1;
                new_place
            });
        }
        debug_assert_eq!(moved_to, live_slots, "repoint must visit every slot");
        self.clear();
        for (chunk_idx, batch) in chunks.into_iter().enumerate() {
            let uses = batch.num_rows();
            let mut entry = self.register(batch);
            debug_assert_eq!(
                entry.id,
                first_id + chunk_idx as u32,
                "the ids handed to the slots must be the ids the chunks got"
            );
            entry.uses = uses;
            self.insert(entry);
        }
        Ok(())
    }
}

/// `interleave_record_batch` over only the `batches` that `indices`
/// references.
///
/// The kernel does per-input work for every batch it is handed — for a
/// dictionary column, a scan of all of `indices` per input — so handing it
/// the whole store would make every chunk's cost grow with the store. When a
/// chunk touches a few of many stored batches, as when input arrives
/// clustered by partition key, that is the difference between linear and
/// quadratic in the input.
///
/// `remap` is scratch with one entry per batch, all `usize::MAX` on entry;
/// only the entries this chunk set are reset, so a chunk costs
/// `O(indices.len())` however many batches the store holds.
fn interleave_referenced<B: Borrow<RecordBatch>>(
    batches: &[B],
    indices: &[(usize, usize)],
    remap: &mut [usize],
) -> Result<RecordBatch, ArrowError> {
    debug_assert_eq!(remap.len(), batches.len());
    let mut used: Vec<usize> = Vec::new();
    let local: Vec<(usize, usize)> = indices
        .iter()
        .map(|&(pos, row)| {
            if remap[pos] == usize::MAX {
                remap[pos] = used.len();
                used.push(pos);
            }
            (remap[pos], row)
        })
        .collect();
    let refs: Vec<&RecordBatch> = used.iter().map(|&pos| batches[pos].borrow()).collect();
    let batch = interleave_record_batch(&refs, &local);
    for pos in used {
        remap[pos] = usize::MAX;
    }
    batch
}

/// [`interleave_referenced`], split into as many batches as it takes for each
/// to fit its dictionary key types, appended to `out` in `indices` order.
///
/// Rows interleaved out of batches whose dictionaries differ get one merged
/// dictionary of every value they reference, which a narrow key type cannot
/// always address: an `Int8` key addresses 128 values, and rows of two
/// batches can reference more. Where the kernel rejects a chunk for that,
/// each half is interleaved on its own. A single row always fits, since its
/// value comes out of one batch whose key type already addressed it, so the
/// split ends. A chunk that fits costs one [`interleave_referenced`], as
/// before.
fn interleave_fitting<B: Borrow<RecordBatch>>(
    batches: &[B],
    indices: &[(usize, usize)],
    remap: &mut [usize],
    out: &mut Vec<RecordBatch>,
) -> Result<()> {
    match interleave_referenced(batches, indices, remap) {
        Ok(batch) => out.push(batch),
        Err(ArrowError::DictionaryKeyOverflowError) if indices.len() > 1 => {
            let (front, back) = indices.split_at(indices.len() / 2);
            interleave_fitting(batches, front, remap, out)?;
            interleave_fitting(batches, back, remap, out)?;
        }
        Err(e) => return Err(e.into()),
    }
    Ok(())
}

/// Whether the batch whose partition keys are `partition_rows` and ORDER BY
/// keys are `order_rows` falls, judged by its last row's partition, so that
/// walking it back to front saves evictions.
///
/// Only rows of one partition compete, so the last row is compared with the
/// nearest earlier row of its own partition: in input sorted by the partition
/// key, the batch's first row belongs to another partition. If those two tie,
/// as in falling input with repeated values, the partition's first row in the
/// batch decides. A partition whose rows all tie does not fall.
///
/// That first row is found by [`run_start`] in O(log n) comparisons rather
/// than by scanning from the batch's first row, which in input sorted by the
/// partition key would cross every earlier partition of the batch, on almost
/// every batch when the last partition starts on a run of ties.
#[inline(never)]
fn falls_at_end(partition_rows: &Rows, order_rows: &Rows) -> bool {
    let last = partition_rows.num_rows() - 1;
    let last_pk = partition_rows.row(last);
    let same_pk = |row: usize| partition_rows.row(row) == last_pk;
    let cmp_last = |row: usize| order_rows.row(last).cmp(&order_rows.row(row));
    let Some(nearest) = (0..last).rev().find(|&row| same_pk(row)) else {
        return false;
    };
    match cmp_last(nearest) {
        Ordering::Equal => cmp_last(run_start(nearest, same_pk)) == Ordering::Less,
        order => order == Ordering::Less,
    }
}

/// Visit a range in bit-reversed order, skipping offsets beyond its length.
/// Unlike a fixed stride, the distance between visits varies.
fn scattered_rows(front: usize, back: usize) -> impl Iterator<Item = usize> {
    let len = back - front;
    let shift = len.saturating_sub(1).leading_zeros();
    (0..len.next_power_of_two()).filter_map(move |i| {
        let offset = i.reverse_bits().wrapping_shr(shift);
        (offset < len).then(|| front + offset)
    })
}

/// The first row of the run of rows ending at `end` for which `holds` is true,
/// given that it holds at `end`: exponential steps back, then a binary search
/// of the last step. Exact when the rows it holds for are contiguous, as one
/// partition's rows are in input sorted by the partition key; otherwise some
/// earlier row it holds for.
fn run_start(end: usize, holds: impl Fn(usize) -> bool) -> usize {
    let (mut start, mut step) = (end, 1);
    while step <= start && holds(start - step) {
        start -= step;
        step *= 2;
    }
    // `holds(start)`; `holds(lo)` fails unless `lo` is 0.
    let mut lo = start.saturating_sub(step);
    if holds(lo) {
        return lo;
    }
    let mut hi = start;
    while hi - lo > 1 {
        let mid = lo + (hi - lo) / 2;
        if holds(mid) {
            hi = mid;
        } else {
            lo = mid;
        }
    }
    hi
}

/// `chunk` with each of its `columns` that holds more dictionary values than
/// `most[i]`, the most any batch it was interleaved from held there,
/// compacted to the values its rows reference; or `None` if none does.
///
/// The kernel keeps an input's dictionary when every row comes from batches
/// that share it, and otherwise merges just the values the rows use, except
/// where it cannot merge them, as for `Utf8View` values
/// (apache/arrow-rs#10925) or a dictionary inside a list. There it
/// concatenates every input's whole dictionary, and the next compaction
/// concatenates those chunks' dictionaries again, so the store grows with
/// every compaction rather than with the rows it holds. A column that holds
/// no more than its largest input is left as it is: a shared dictionary
/// stays shared, where compacting every chunk would give each one its own
/// copy.
fn gc_grown_dictionaries(
    chunk: &RecordBatch,
    columns: &[usize],
    most: &[usize],
) -> Result<Option<RecordBatch>> {
    let grown: Vec<usize> = columns
        .iter()
        .zip(most)
        .filter(|&(&c, &most)| dictionary_values_held(&chunk.column(c).to_data()) > most)
        .map(|(&c, _)| c)
        .collect();
    if grown.is_empty() {
        return Ok(None);
    }
    gc_columns(chunk, &grown).map(Some)
}

/// Whether a column of `data_type` can hold a dictionary, at any depth.
fn has_dictionary(data_type: &DataType) -> bool {
    match data_type {
        DataType::Dictionary(..) => true,
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _) => has_dictionary(field.data_type()),
        DataType::Struct(fields) => fields.iter().any(|f| has_dictionary(f.data_type())),
        DataType::Union(fields, _) => {
            fields.iter().any(|(_, f)| has_dictionary(f.data_type()))
        }
        DataType::RunEndEncoded(_, values) => has_dictionary(values.data_type()),
        _ => false,
    }
}

/// How many dictionary values `data` holds, nested dictionaries included.
fn dictionary_values_held(data: &ArrayData) -> usize {
    let own = match data.data_type() {
        DataType::Dictionary(..) => data.child_data()[0].len(),
        _ => 0,
    };
    own + data
        .child_data()
        .iter()
        .map(dictionary_values_held)
        .sum::<usize>()
}

/// A partition's retained rows as [`RecordBatchStore`] coordinates: what
/// [`RecordBatchStore::compact`] reads to plan the move, and rewrites after it.
///
/// `repoint` must visit the slots in the order `store_rows` yields them:
/// `compact` assigns new places by position in that walk rather than looking
/// each slot up. Debug builds check this.
trait StoreSlots {
    /// Whether the rows a partition keeps do not depend on the order its
    /// rows arrive in, so [`PartitionedTopKCore::insert_batch_with`] may visit
    /// a batch out of order. True for `DENSE_RANK`, which keeps every row
    /// tied with a kept value; not for `ROW_NUMBER`, which keeps the tied rows
    /// that come first.
    const ORDER_FREE: bool = false;

    /// Whether [`PartitionedTopKCore::emit_with`] collects the drained rows up
    /// front or drains the partitions as the stream is polled, see
    /// [`EmitOrder`].
    const EMIT_ORDER: EmitOrder = EmitOrder::Collect;

    /// The heap bytes this state holds, exactly as its admissions charged them
    /// to [`PartitionedTopKCore::state_bytes`]. Read only for
    /// [`EmitOrder::Lazy`] states, whose reservation shrinks by this much once
    /// the partition's rows are emitted; left at 0, nothing is released early,
    /// which only over-reserves.
    fn held_bytes(&self) -> usize {
        0
    }

    /// Where every retained row lives.
    fn store_rows(&self) -> impl Iterator<Item = StoreRef> + '_;

    /// Rewrite where every retained row lives through `moved_to`, called once
    /// per slot in [`Self::store_rows`] order.
    fn repoint(&mut self, moved_to: impl FnMut(StoreRef) -> StoreRef);
}

/// What an admission rule reports back to
/// [`PartitionedTopKCore::insert_batch_with`] over one batch, and the store
/// access it needs to release what it displaces.
struct Admission<'a> {
    store: &'a mut RecordBatchStore,
    /// The id the batch being inserted will get, which slots point at during
    /// the pass although it is not in the store yet. Read from
    /// [`RecordBatchStore::next_batch_id`]; nothing registers a batch during
    /// the pass, so it stays the id the gather gets.
    pending_id: u32,
    /// Uses of `pending_id` given back during the pass: rows of this batch
    /// admitted and then displaced before it was gathered. The batch's use
    /// count is set from this once, after the pass, so admitting a row writes
    /// nothing but `admitted_rows`.
    pending_released: usize,
    /// Bytes the partition states newly allocated and freed, folded into the
    /// core's `state_bytes` once the pass is over.
    grown: usize,
    freed: usize,
    /// Retained rows given up, counted by [`Self::release_n`].
    released_slots: usize,
    /// Added to the `row_replacements` metric.
    replacements: usize,
}

impl Admission<'_> {
    /// Give up the retained row at `at`.
    fn release(&mut self, at: StoreRef) {
        self.release_n(at.batch_id, 1);
    }

    /// Give up `n` retained rows of store entry `batch_id`, with one lookup.
    /// A row of the batch being inserted is not in the store yet, so its use
    /// comes off `pending_released` rather than through
    /// [`RecordBatchStore::unuse_n`], which would panic on the unregistered id.
    fn release_n(&mut self, batch_id: u32, n: usize) {
        if batch_id == self.pending_id {
            self.pending_released += n;
        } else {
            self.store.unuse_n(batch_id, n);
        }
        self.released_slots += n;
    }
}

/// Append `at` to a list of retained rows, returning the bytes this newly
/// allocated for the caller to report as [`Admission::grown`], as
/// [`PartitionHeap::add`] does. `RANK`'s ties and `DENSE_RANK`'s groups are
/// both such lists.
fn push_slot(rows: &mut Vec<StoreRef>, at: StoreRef) -> usize {
    let before = rows.capacity();
    rows.push(at);
    (rows.capacity() - before) * size_of::<StoreRef>()
}

/// Store coordinates of one retained row: row `row` of the shared
/// [`RecordBatchStore`] batch `batch_id`.
///
/// What a [`PartitionSlot`] holds besides its key, on its own. Rows tied at a
/// `RANK` boundary all share the boundary's key, so they need nothing more.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct StoreRef {
    batch_id: u32,
    row: u32,
}

/// One retained row: its sort key by value, its output columns by reference.
///
/// `key` is the row-encoded ORDER BY tuple, owned inline. It is
/// byte-comparable, so `Ord` on the bytes is the sort order — the heap compares
/// rows without dereferencing anything, and eviction needs no access to the
/// payload at all.
///
/// `at` locates the output columns in the operator's shared
/// [`RecordBatchStore`], which refcounts each batch by the slots pointing into
/// it. A slot's existence is what keeps its batch alive.
#[derive(Debug)]
struct PartitionSlot {
    key: Vec<u8>,
    at: StoreRef,
}

impl PartialEq for PartitionSlot {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key
    }
}
impl Eq for PartitionSlot {}
impl PartialOrd for PartitionSlot {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for PartitionSlot {
    fn cmp(&self, other: &Self) -> Ordering {
        self.key.cmp(&other.key)
    }
}

/// A single partition's top-K.
///
/// A max-heap on `key`, so the root is the *worst* retained row and a new row
/// only has to beat that one. Replacement mutates the root in place (reusing its
/// `Vec` capacity) and lets `PeekMut` sift down on drop — so a steady-state
/// eviction performs no allocation and no teardown.
///
/// There is one of these per *distinct partition key*, so every field is
/// multiplied by the partition count. Hence it is nothing but the heap, 24
/// bytes: the batches live in the operator's one shared [`RecordBatchStore`],
/// and `k` is a single constant for the whole operator, so it is passed to the
/// methods that need it rather than stored per partition.
#[derive(Debug, Default)]
struct PartitionHeap {
    inner: BinaryHeap<PartitionSlot>,
}

impl PartitionHeap {
    /// True if `key` belongs in the top-`k`: the heap is not yet full, or
    /// `key` beats the worst retained row.
    fn qualifies(&self, k: usize, key: &[u8]) -> bool {
        matches!(self.classify(k, key), None | Some(Ordering::Less))
    }

    /// How `key` compares with the worst retained row, or `None` while the
    /// heap holds fewer than `k` rows and so admits anything.
    ///
    /// The worst retained row is the root, so this is one comparison. `RANK`
    /// needs all three outcomes, since `Equal` is a tie at the boundary;
    /// `ROW_NUMBER` only needs [`Self::qualifies`].
    fn classify(&self, k: usize, key: &[u8]) -> Option<Ordering> {
        if self.inner.len() < k {
            return None;
        }
        self.inner.peek().map(|worst| key.cmp(worst.key.as_slice()))
    }

    /// The worst retained row's key — the admission boundary once the heap is
    /// full.
    fn worst_key(&self) -> Option<&[u8]> {
        self.inner.peek().map(|worst| worst.key.as_slice())
    }

    /// Retain `key`, with its output columns at `at` in the store, evicting
    /// the worst retained row if the heap is already full.
    ///
    /// Returns where the evicted row lives, which the caller owes the store an
    /// `unuse` for — this type does not touch the store itself, because the
    /// in-flight batch is not registered yet and only the caller knows that —
    /// along with the bytes this call newly allocated, which the operator
    /// folds into its running total. Returning the delta rather than keeping a
    /// running sum per heap is what lets this type hold nothing but the heap.
    /// `RANK` evicts through [`Self::replace_worst`] instead, since it needs
    /// the evicted key back.
    fn add(&mut self, k: usize, key: &[u8], at: StoreRef) -> (Option<StoreRef>, usize) {
        debug_assert!(self.inner.len() <= k);
        if self.inner.len() == k {
            let mut worst = self.inner.peek_mut().expect("heap is full");
            let before = worst.key.capacity();
            worst.key.clear();
            worst.key.extend_from_slice(key);
            let grown = worst.key.capacity() - before;
            let evicted = std::mem::replace(&mut worst.at, at);
            drop(worst);
            (Some(evicted), grown)
        } else {
            let slot = PartitionSlot {
                key: key.to_vec(),
                at,
            };
            let key_bytes = slot.key.capacity();
            let inner_before = self.inner.capacity();
            self.inner.push(slot);
            let grown = key_bytes
                + (self.inner.capacity() - inner_before) * size_of::<PartitionSlot>();
            (None, grown)
        }
    }

    /// [`Self::add`] on a full heap that hands the evicted key back in
    /// `evicted_key` rather than overwriting it: `key` is written into
    /// `evicted_key`'s buffer and the two buffers swap, one copy instead of
    /// two. Returns where the evicted row lives and the bytes `evicted_key`
    /// grew by — the buffers only trade places, so their combined capacity
    /// changes by exactly that.
    fn replace_worst(
        &mut self,
        key: &[u8],
        at: StoreRef,
        evicted_key: &mut Vec<u8>,
    ) -> (StoreRef, usize) {
        let before = evicted_key.capacity();
        evicted_key.clear();
        evicted_key.extend_from_slice(key);
        let grown = evicted_key.capacity() - before;
        let mut worst = self.inner.peek_mut().expect("heap is full");
        std::mem::swap(&mut worst.key, evicted_key);
        let evicted = std::mem::replace(&mut worst.at, at);
        drop(worst);
        (evicted, grown)
    }

    /// The retained slots, in unspecified order.
    fn slots(&self) -> impl Iterator<Item = &PartitionSlot> + '_ {
        self.inner.iter()
    }

    /// Retained rows in ascending ORDER BY order, leaving this heap empty.
    fn drain_sorted(&mut self) -> Vec<PartitionSlot> {
        std::mem::take(&mut self.inner).into_sorted_vec()
    }
}

impl StoreSlots for PartitionHeap {
    fn store_rows(&self) -> impl Iterator<Item = StoreRef> + '_ {
        self.slots().map(|slot| slot.at)
    }

    /// Leaves the keys — and so the heap order — untouched. `into_vec` hands
    /// back the heap's own allocation and `BinaryHeap::from` takes it again,
    /// so this allocates nothing.
    fn repoint(&mut self, mut moved_to: impl FnMut(StoreRef) -> StoreRef) {
        let mut slots = std::mem::take(&mut self.inner).into_vec();
        for slot in &mut slots {
            slot.at = moved_to(slot.at);
        }
        self.inner = BinaryHeap::from(slots);
    }
}

/// Output schema of `PartitionedTopKExec`: its input's columns, plus
/// `ranking_field` when the operator emits the ranking column itself.
///
/// Built once, by the exec, and handed to each partition's state as is, so the
/// batches a state emits and the schema the exec declares are the same
/// `SchemaRef` rather than two schemas that happen to agree.
pub(crate) fn partitioned_topk_output_schema(
    input_schema: &SchemaRef,
    ranking_field: Option<&FieldRef>,
) -> SchemaRef {
    let Some(field) = ranking_field else {
        return Arc::clone(input_schema);
    };
    let mut fields = input_schema.fields().to_vec();
    fields.push(Arc::clone(field));
    Arc::new(Schema::new_with_metadata(
        fields,
        input_schema.metadata().clone(),
    ))
}

/// What [`PartitionedTopK`], [`PartitionedTopKRank`] and
/// [`PartitionedTopKDenseRank`] share: the two
/// [`RowConverter`]s — one for the partition key, one for the ORDER BY key —
/// and their scratch [`Rows`], the [`MemoryReservation`], [`TopKMetrics`], one
/// per-partition state `S` per distinct partition key, and the
/// [`RecordBatchStore`] holding every retained row.
///
/// All three operators insert a batch through [`Self::insert_batch_with`]:
/// encode both column sets once, one admission pass over the rows, then one
/// gather into the store. Only the admission rule — the retention policy —
/// differs, and each operator supplies just that, as a closure.
struct PartitionedTopKCore<S> {
    /// The schema `emit` produces: the input's columns, plus the ranking
    /// column when [`Self::emit_ranks`] is set.
    output_schema: SchemaRef,
    /// When set, `emit` appends a column holding each retained row's ranking
    /// value, as computed by the operator's drain in [`Self::emit_with`]. That
    /// lets the rewrite drop the `BoundedWindowAggExec` that would otherwise
    /// re-derive the same values over this operator's output.
    emit_ranks: bool,
    metrics: TopKMetrics,
    reservation: MemoryReservation,
    /// ORDER BY expressions (excludes PARTITION BY).
    expr: LexOrdering,
    /// Encoder for the ORDER BY columns, whose encoding is the heap key.
    row_converter: RowConverter,
    /// Scratch row buffer for the ORDER BY encoding, reused across
    /// `insert_batch` calls.
    scratch_rows: Rows,
    /// PARTITION BY expressions.
    partition_exprs: Vec<Arc<dyn PhysicalExpr>>,
    /// Encoder for the partition key. The encoding is byte-comparable with
    /// ASC/DESC and NULLS FIRST/LAST folded in, so the encoded bytes sort
    /// identically to the partition ordering — which is what lets `emit`
    /// recover partition-key order by sorting the keys directly.
    partition_converter: RowConverter,
    /// Scratch row buffer for partition-key encoding. Reused across
    /// `insert_batch` calls (cleared + appended each batch).
    partition_scratch_rows: Rows,
    /// One state per distinct partition key seen so far, keyed by the
    /// row-encoded PARTITION BY key.
    ///
    /// `entry_ref` owns the key only on Vacant, so a key is allocated once per
    /// partition for the lifetime of the operator — not once per row, and not
    /// once per partition per batch (which is what draining a per-batch map
    /// would cost). Map order is arbitrary, so `emit` sorts the keys itself.
    partitions: HashMap<Vec<u8>, S>,
    /// The batches holding every retained row's output columns, refcounted by
    /// the slots pointing into them.
    ///
    /// One store for the whole operator rather than one per partition, which is
    /// what [`TopKHeap`] would give. Each entry holds only the rows that were
    /// admitted from one input batch — see [`Self::insert_batch_with`] — and is
    /// dropped as soon as the last slot referencing it is released. When that
    /// alone leaves it holding far more than the partitions point at,
    /// `RecordBatchStore::compact` rewrites it.
    store: RecordBatchStore,
    /// Rows of the batch currently being inserted that were admitted, in the
    /// order the pass visited them. Reused across `insert_batch` calls.
    admitted_rows: Vec<u32>,
    /// Rows the partitions currently hold, i.e. slots pointing into `store`.
    ///
    /// Tracked incrementally for the same reason as `state_bytes`: it is the
    /// denominator of `RecordBatchStore::compact`'s ratio, read on every
    /// batch, and summing over the partitions would be O(partitions seen so
    /// far). For `ROW_NUMBER` slots are replaced rather than removed, so it
    /// only grows and settles at `partitions × K`; for `RANK` it also shrinks,
    /// when a boundary move releases a partition's ties, and for `DENSE_RANK`
    /// when an eviction releases a group.
    live_slots: usize,
    /// Running sum of the bytes every partition state has allocated: each
    /// [`PartitionHeap`] slot's key and the `BinaryHeap`'s own buffer; for
    /// `RANK`, also every tie list and `evicted_key`'s buffer, which swaps with
    /// heap keys; for `DENSE_RANK`, each group's key copies and row list and
    /// the `groups` and `keys` buffers.
    ///
    /// Maintained incrementally because `size()` runs on every batch: summing
    /// over the states would make it O(partitions seen so far) per batch, which
    /// is quadratic in the input whenever partition count grows with it. It
    /// shrinks as well as grows — a `RANK` boundary move frees the partition's
    /// ties, a `DENSE_RANK` eviction its group — so an admission rule reports
    /// both through [`Admission`]. `PartitionHeap::add` returns each call's
    /// delta rather than keeping its own running sum, so the states stay free
    /// of a field that would be multiplied by the partition count.
    state_bytes: usize,
    /// Running sum of the partition keys `partitions` has interned, one per
    /// distinct key for the operator's lifetime.
    ///
    /// Counted by length rather than capacity: `entry_ref` builds the owned key
    /// with `to_vec`, so the two are equal. Separate from [`Self::state_bytes`]
    /// because it is the map's allocation, not any one state's.
    index_bytes: usize,
    k: usize,
    batch_size: usize,
}

impl<S: StoreSlots> PartitionedTopKCore<S> {
    /// `name` labels the memory consumer, as `name[partition_id]`.
    /// `ranked_schema` is the exec's output schema when it emits the ranking
    /// column, which makes `emit` append it, and `None` to emit `schema` as is.
    #[expect(clippy::too_many_arguments)]
    fn try_new(
        name: &str,
        partition_id: usize,
        schema: &SchemaRef,
        partition_exprs: Vec<Arc<dyn PhysicalExpr>>,
        partition_sort_fields: Vec<SortField>,
        order_expr: LexOrdering,
        k: usize,
        batch_size: usize,
        runtime: &Arc<RuntimeEnv>,
        metrics: &ExecutionPlanMetricsSet,
        ranked_schema: Option<SchemaRef>,
    ) -> Result<Self> {
        assert!(k > 0, "{name} requires k > 0");
        let reservation = MemoryConsumer::new(format!("{name}[{partition_id}]"))
            .register(&runtime.memory_pool);

        // Both encoders are shared by every partition, and each scratch buffer
        // is sized to hold a whole batch so an `insert_batch` pass encodes once
        // per column set with no regrowth.
        let order_sort_fields = build_sort_fields(&order_expr, schema)?;
        let row_converter = RowConverter::new(order_sort_fields)?;
        let scratch_rows =
            row_converter.empty_rows(batch_size, ESTIMATED_BYTES_PER_ROW * batch_size);

        let partition_converter = RowConverter::new(partition_sort_fields)?;
        let partition_scratch_rows = partition_converter
            .empty_rows(batch_size, ESTIMATED_BYTES_PER_ROW * batch_size);

        Ok(Self {
            emit_ranks: ranked_schema.is_some(),
            output_schema: ranked_schema.unwrap_or_else(|| Arc::clone(schema)),
            metrics: TopKMetrics::new(metrics, partition_id),
            reservation,
            expr: order_expr,
            row_converter,
            scratch_rows,
            partition_exprs,
            partition_converter,
            partition_scratch_rows,
            partitions: HashMap::new(),
            store: RecordBatchStore::new(),
            admitted_rows: Vec::new(),
            live_slots: 0,
            state_bytes: 0,
            index_bytes: 0,
            k,
            batch_size,
        })
    }

    /// Evaluate the partition and ORDER BY columns of a non-empty
    /// `batch` and encode each once for the whole batch into the scratch
    /// buffers. Both encodes are whole-batch kernels that do not care how the
    /// rows group, which is what lets the admission pass be a single row loop.
    fn encode(&mut self, batch: &RecordBatch) -> Result<()> {
        let num_rows = batch.num_rows();
        let pk_arrays: Vec<ArrayRef> = self
            .partition_exprs
            .iter()
            .map(|e| e.evaluate(batch).and_then(|v| v.into_array(num_rows)))
            .collect::<Result<_>>()?;
        self.partition_scratch_rows.clear();
        self.partition_converter
            .append(&mut self.partition_scratch_rows, &pk_arrays)?;

        let ob_arrays: Vec<ArrayRef> = self
            .expr
            .iter()
            .map(|e| e.expr.evaluate(batch).and_then(|v| v.into_array(num_rows)))
            .collect::<Result<_>>()?;
        self.scratch_rows.clear();
        self.row_converter
            .append(&mut self.scratch_rows, &ob_arrays)?;
        Ok(())
    }

    /// Run every row of `batch` through `admit` against its partition's state,
    /// then gather the admitted rows into the store and compact it: the whole
    /// of `insert_batch` but the admission rule, which is all that differs
    /// between the three operators.
    ///
    /// Both column sets are encoded once for the whole batch, then the rows
    /// are visited in batch order, or reordered for an
    /// [`StoreSlots::ORDER_FREE`] state, rather than grouped by partition.
    /// Interleaving partitions cannot change a decision — a state is only read
    /// and written by its own partition's rows, which still reach it in the
    /// order the pass walks — and it costs no pass over the partitions seen so
    /// far, which would be quadratic in the input whenever partition count
    /// grows with it. Only keys are copied during the pass; an admission
    /// records where its row will live, and one gather afterwards materializes
    /// the batch's admissions once, however many partitions they went to. Only
    /// rows admitted at some point during the pass are kept, so what stays
    /// pinned is bounded by admissions rather than by input size, and the
    /// entry is freed as soon as the last slot referencing it is released.
    ///
    /// `admit` gets the row's partition state, its encoded ORDER BY key, the
    /// slot the row takes if admitted, and the [`Admission`] it reports
    /// through, and returns whether it admitted the row.
    ///
    /// The caller resizes the reservation afterwards, since only it knows its
    /// full size.
    fn insert_batch_with(
        &mut self,
        batch: &RecordBatch,
        mut admit: impl FnMut(&mut S, &[u8], StoreRef, &mut Admission<'_>) -> bool,
    ) -> Result<()>
    where
        S: Default,
    {
        let elapsed_compute = self.metrics.baseline.elapsed_compute().clone();
        let _timer = elapsed_compute.timer();

        if batch.num_rows() == 0 {
            return Ok(());
        }
        self.encode(batch)?;

        self.admitted_rows.clear();
        // The gathered batch does not exist yet, but its id does, so a slot can
        // point at it during the pass with no back-patching afterwards.
        let pending_id = self.store.next_batch_id();
        let mut admission = Admission {
            store: &mut self.store,
            pending_id,
            pending_released: 0,
            grown: 0,
            freed: 0,
            released_slots: 0,
            replacements: 0,
        };
        // Accumulated locally and folded in once, so the running totals are not
        // touched per row.
        let mut interned_bytes = 0usize;
        let num_rows = batch.num_rows();
        // Front to back, a batch whose ORDER BY values fall, such as
        // `ORDER BY ts DESC` over rows stored by ascending `ts`, makes nearly
        // every row a new best that displaces one. Back to front, the first K
        // per partition fill the state and the boundary check drops the rest,
        // which only saves work when partitions get more than K rows each.
        // Only rows admitted and evicted in this batch indicate wasted work.
        // A best-first batch can still displace every row held from older batches.
        const MISJUDGED_AFTER: usize = 64;
        // The average over seen partitions can hide a hot partition at the
        // end of this batch. A match K rows back is another reason to check.
        let last = num_rows - 1;
        let mut backwards = S::ORDER_FREE
            && (num_rows > self.k.saturating_mul(self.partitions.len())
                || (last >= self.k
                    && self.partition_scratch_rows.row(last)
                        == self.partition_scratch_rows.row(last - self.k)))
            && falls_at_end(&self.partition_scratch_rows, &self.scratch_rows);
        let mut turned_at = None;
        let mut scattered = scattered_rows(0, 0);
        let (mut front, mut back) = (0, num_rows);
        loop {
            if S::ORDER_FREE
                && admission.pending_released > MISJUDGED_AFTER
                && front < back
            {
                let released = admission.pending_released;
                match turned_at {
                    None => {
                        // Never to front to back: a right guess also displaces a
                        // few rows per partition, and for the partitions not
                        // reached yet the other end is the worst one.
                        backwards = true;
                        turned_at = Some(released);
                    }
                    // Different partitions can favor opposite directions.
                    Some(at) if released - at > MISJUDGED_AFTER + num_rows / 8 => {
                        scattered = scattered_rows(front, back);
                        front = back;
                    }
                    _ => {}
                }
            }
            let row = if front == back {
                let Some(row) = scattered.next() else { break };
                row
            } else if backwards {
                back -= 1;
                back
            } else {
                front += 1;
                front - 1
            };
            let pk = self.partition_scratch_rows.row(row);
            // One probe per row, and `entry_ref` owns the key only on Vacant, so
            // a key is allocated once per partition for the operator's lifetime
            // — not once per row.
            let mut interned = false;
            let state = self.partitions.entry_ref(pk.as_ref()).or_insert_with(|| {
                interned = true;
                S::default()
            });
            if interned {
                // The map has just taken the only copy of this key.
                interned_bytes += pk.as_ref().len();
            }
            // An admission's row in the gathered batch is its position in
            // `admitted_rows`, because the gather preserves that order.
            let at = StoreRef {
                batch_id: pending_id,
                row: self.admitted_rows.len() as u32,
            };
            if admit(
                state,
                self.scratch_rows.row(row).as_ref(),
                at,
                &mut admission,
            ) {
                self.admitted_rows.push(row as u32);
            }
        }
        let Admission {
            pending_released,
            grown,
            freed,
            released_slots,
            replacements,
            ..
        } = admission;

        // Each total below stays non-negative as long as every rule gives back
        // only what it holds: a pending slot exists only once its row was
        // admitted, only held slots are released, and only allocated bytes
        // freed. A rule that breaks that fails the insert here rather than
        // wrapping a count in a release build, which would pin a batch
        // forever or resize the reservation to nonsense.
        let admitted = self.admitted_rows.len();
        let uses = admitted.checked_sub(pending_released).ok_or_else(|| {
            internal_datafusion_err!(
                "{pending_released} uses released of the batch being inserted, \
                 which admitted only {admitted} rows"
            )
        })?;
        let state_bytes =
            (self.state_bytes + grown)
                .checked_sub(freed)
                .ok_or_else(|| {
                    internal_datafusion_err!(
                        "{freed} state bytes freed, more than the {} held",
                        self.state_bytes + grown
                    )
                })?;
        // Every admission is a new slot; whatever it displaced came back
        // through `Admission::release_n`.
        let live_slots = (self.live_slots + admitted)
            .checked_sub(released_slots)
            .ok_or_else(|| {
                internal_datafusion_err!(
                    "{released_slots} slots released, more than the {} held",
                    self.live_slots + admitted
                )
            })?;
        self.index_bytes += interned_bytes;
        self.state_bytes = state_bytes;
        self.live_slots = live_slots;

        // Gather this batch's admissions into one entry. No uses left means
        // every admission was released again before the pass ended, so there
        // is nothing to keep and the id goes back to the next batch.
        self.store
            .insert_rows(batch, &self.admitted_rows, pending_id, uses)?;
        if replacements > 0 {
            self.metrics.row_replacements.add(replacements);
        }
        if !self.store.needs_compaction(self.live_slots) {
            return Ok(());
        }
        // Compaction's transient peak is reported to the pool, not refused.
        // Going back to what was reserved leaves the compacted size for the
        // caller's `try_resize` to check.
        let reserved = self.reservation.size();
        self.reservation.resize(self.allocated_size());
        let compacted = self.store.compact(
            &mut self.partitions,
            &mut self.reservation,
            self.live_slots,
            self.batch_size,
        );
        self.reservation.resize(reserved);
        compacted
    }

    /// Drain every partition in partition-key order, each through `drain` into
    /// its retained rows in output order, and return them as a stream of
    /// `RecordBatch`es ordered by `(partition_keys, order_keys)`.
    ///
    /// `drain` pairs each row with its ranking value, which is what the
    /// operator emits when [`Self::emit_ranks`] is set and is ignored
    /// otherwise. [`StoreSlots::EMIT_ORDER`] says whether those pairs are
    /// collected here or drained as the stream is polled.
    ///
    /// [`EmitState::stream`] interleaves the rows out one `batch_size` chunk
    /// per poll, carrying the reservation until the stream is dropped since
    /// the store's batches stay pinned until then.
    fn emit_with<F, I>(self, drain: F) -> Result<SendableRecordBatchStream>
    where
        S: Send + 'static,
        F: FnMut(S) -> I + Send + 'static,
        I: IntoIterator<Item = (StoreRef, u64)> + 'static,
        I::IntoIter: Send + 'static,
    {
        let Self {
            output_schema,
            emit_ranks,
            metrics,
            reservation,
            partitions,
            store,
            state_bytes,
            index_bytes,
            live_slots,
            batch_size,
            ..
        } = self;

        // Map order is arbitrary, so partition-key order has to be recovered
        // explicitly here.
        let timer = metrics.baseline.elapsed_compute().timer();
        let mut sorted: Vec<(Vec<u8>, S)> = partitions.into_iter().collect();
        sorted.sort_unstable_by(|(a, _), (b, _)| a.cmp(b));
        let sorted_bytes =
            sorted.capacity() * (size_of::<Vec<u8>>() + size_of::<S>()) + index_bytes;

        let (slots, slots_bytes): (EmitSlots, usize) = match S::EMIT_ORDER {
            EmitOrder::Collect => {
                let mut slots = Vec::with_capacity(live_slots);
                slots.extend(
                    sorted
                        .into_iter()
                        .map(|(_key, state)| state)
                        .flat_map(drain),
                );
                let bytes = slots.capacity() * size_of::<(StoreRef, u64)>();
                (Box::new(slots.into_iter()), bytes)
            }
            EmitOrder::Lazy => (
                Box::new(LazyDrain {
                    partitions: sorted.into_iter(),
                    drain,
                    current: None,
                    freed: 0,
                    releasable: index_bytes + state_bytes,
                }),
                sorted_bytes + state_bytes,
            ),
        };
        drop(timer);

        EmitState::stream(
            output_schema,
            emit_ranks,
            metrics,
            reservation,
            batch_size,
            &store,
            slots,
            slots_bytes,
            live_slots,
        )
    }

    /// The bytes these shared fields hold on the heap, beyond the operator
    /// struct itself: encoders, scratch buffers, the partition map and its
    /// keys, every heap, and every batch the store still pins.
    ///
    /// Every term is O(1): this runs on every batch, so the per-partition
    /// contributions are the running totals `state_bytes` and `index_bytes`
    /// rather than a sum over partitions.
    fn allocated_size(&self) -> usize {
        self.row_converter.size()
            + self.partition_converter.size()
            + self.scratch_rows.size()
            + self.partition_scratch_rows.size()
            + self.admitted_rows.allocated_size()
            + self.partitions.capacity() * (size_of::<Vec<u8>>() + size_of::<S>())
            + self.state_bytes
            + self.index_bytes
            + self.store.size()
    }
}

/// Top-K-per-partition operator state.
///
/// Sibling to [`TopK`]. Where `TopK` maintains a single global heap,
/// `PartitionedTopK` maintains one [`PartitionHeap`] per distinct partition
/// key while sharing everything else in [`PartitionedTopKCore`] across all
/// partitions.
///
/// This sharing is the point of the type: with N distinct partition
/// keys, a naive `HashMap<_, TopK>` pays N × constant overhead for
/// `RowConverter::new`, `MemoryConsumer::register`, `RecordBatchStore::new`,
/// and metric counter setup. `PartitionedTopK` pays it once.
pub(crate) struct PartitionedTopK {
    core: PartitionedTopKCore<PartitionHeap>,
}

impl PartitionedTopK {
    #[expect(clippy::too_many_arguments)]
    pub(crate) fn try_new(
        partition_id: usize,
        schema: &SchemaRef,
        partition_exprs: Vec<Arc<dyn PhysicalExpr>>,
        partition_sort_fields: Vec<SortField>,
        order_expr: LexOrdering,
        k: usize,
        batch_size: usize,
        runtime: &Arc<RuntimeEnv>,
        metrics: &ExecutionPlanMetricsSet,
        ranked_schema: Option<SchemaRef>,
    ) -> Result<Self> {
        Ok(Self {
            core: PartitionedTopKCore::try_new(
                "PartitionedTopK",
                partition_id,
                schema,
                partition_exprs,
                partition_sort_fields,
                order_expr,
                k,
                batch_size,
                runtime,
                metrics,
                ranked_schema,
            )?,
        })
    }

    /// Encode the partition and ORDER BY columns once each for the whole batch,
    /// admit every qualifying row into the [`PartitionHeap`] of the partition it
    /// belongs to, then register the admitted rows in the shared store.
    pub(crate) fn insert_batch(&mut self, batch: &RecordBatch) -> Result<()> {
        if batch.num_rows() == 0 {
            // Nothing is admitted, so the reservation stays as it is.
            return Ok(());
        }
        let k = self.core.k;
        self.core
            .insert_batch_with(batch, |heap, key, at, admission| {
                if !heap.qualifies(k, key) {
                    return false;
                }
                let (evicted, grown) = heap.add(k, key, at);
                admission.grown += grown;
                // A full heap hands back the row the admission displaced; one that
                // was not yet full takes the row as a new slot.
                if let Some(evicted) = evicted {
                    admission.release(evicted);
                }
                admission.replacements += 1;
                true
            })?;
        self.core.reservation.try_resize(self.size())?;
        Ok(())
    }

    /// Drain all heaps in partition-key order and return the rows as
    /// a stream of `RecordBatch`es ordered by
    /// `(partition_keys, order_keys)`.
    ///
    /// Retained rows live in the shared store as `(batch_id, row)` references,
    /// so this resolves them to `(array_pos, row)` pairs and interleaves them
    /// out in `batch_size` chunks. Because the chunking happens here the output
    /// batches are already the right size and no coalescing pass is needed.
    ///
    /// Only the ordering is done eagerly; the interleave happens one chunk per
    /// poll, which keeps `P × K` rows' worth of *output* arrays from existing at
    /// once. The store's batches stay pinned for the whole stream either way, so
    /// the reservation is carried into [`EmitState`] and released when the stream
    /// is dropped rather than when this returns.
    pub(crate) fn emit(self) -> Result<SendableRecordBatchStream> {
        // Each heap drains its partition's rows in ORDER BY order, low to
        // high, so a row's `ROW_NUMBER()` is just its 1-based position in that
        // drain.
        self.core.emit_with(|mut heap| {
            heap.drain_sorted()
                .into_iter()
                .zip(1u64..)
                .map(|(slot, row_number)| (slot.at, row_number))
        })
    }

    /// Total memory currently held by this operator, including all
    /// per-partition heaps and every batch the store still pins. O(1), see
    /// [`PartitionedTopKCore::allocated_size`].
    fn size(&self) -> usize {
        size_of::<Self>() + self.core.allocated_size()
    }
}

/// Every retained row's store coordinates and ranking value, in
/// `(partition_keys, order_keys)` order, as [`EmitState`] pulls them.
type EmitSlots = Box<dyn EmitSource>;

/// The rows [`EmitState`] emits, and the bytes pulling them has freed.
trait EmitSource: Iterator<Item = (StoreRef, u64)> + Send {
    /// The bytes freed since the last call, for [`EmitState`] to release from
    /// its reservation.
    fn take_freed(&mut self) -> Result<usize>;
}

/// [`EmitOrder::Collect`]: the collected rows are held until the stream drops.
impl EmitSource for std::vec::IntoIter<(StoreRef, u64)> {
    fn take_freed(&mut self) -> Result<usize> {
        Ok(0)
    }
}

/// [`EmitOrder::Lazy`]: drains one partition at a time as the stream is
/// polled, and counts a partition's key and [`StoreSlots::held_bytes`] as
/// freed once its last row is pulled, by which point `drain` has dropped
/// them.
struct LazyDrain<S, F, I> {
    /// The partitions still to drain, in output order.
    partitions: std::vec::IntoIter<(Vec<u8>, S)>,
    drain: F,
    /// The partition being drained, and what it frees once done.
    current: Option<(I, usize)>,
    /// Freed since the last [`EmitSource::take_freed`].
    freed: usize,
    /// What is still to be freed: the partitions' `index_bytes` and
    /// `state_bytes`, as reserved. The rest of the reservation, `partitions`'
    /// own buffer included, is held until the stream drops.
    releasable: usize,
}

impl<S, F, I> Iterator for LazyDrain<S, F, I::IntoIter>
where
    S: StoreSlots,
    F: FnMut(S) -> I,
    I: IntoIterator<Item = (StoreRef, u64)>,
{
    type Item = (StoreRef, u64);

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some((rows, _)) = &mut self.current {
                if let Some(row) = rows.next() {
                    return Some(row);
                }
                // Dropping the drained iterator frees the last of the
                // partition's state.
                let (_, bytes) = self.current.take().expect("matched above");
                self.freed += bytes;
            }
            let (key, state) = self.partitions.next()?;
            let bytes = key.len() + state.held_bytes();
            self.current = Some(((self.drain)(state).into_iter(), bytes));
        }
    }
}

impl<S, F, I> EmitSource for LazyDrain<S, F, I::IntoIter>
where
    S: StoreSlots + Send,
    F: FnMut(S) -> I + Send,
    I: IntoIterator<Item = (StoreRef, u64)>,
    I::IntoIter: Send,
{
    fn take_freed(&mut self) -> Result<usize> {
        let freed = std::mem::take(&mut self.freed);
        self.releasable = self.releasable.checked_sub(freed).ok_or_else(|| {
            internal_datafusion_err!(
                "{freed} bytes freed by drained partitions, more than the {} \
                 reserved for them",
                self.releasable
            )
        })?;
        Ok(freed)
    }
}

/// How [`PartitionedTopKCore::emit_with`] hands the drained rows to
/// [`EmitState`], fixed per state type by [`StoreSlots::EMIT_ORDER`].
#[derive(Debug, Clone, Copy)]
enum EmitOrder {
    /// Drain every partition up front into one `(StoreRef, u64)` per row,
    /// dropping each partition's state as it goes. For states that hold more
    /// per row than that pair, as a [`PartitionHeap`] slot's key does.
    Collect,
    /// Drain the partitions as the stream is polled, so a partition's state is
    /// held, and its [`StoreSlots::held_bytes`] charged, until its rows are
    /// emitted. For states that hold no more per row than a
    /// [`StoreRef`], where collecting the pairs would allocate more than it
    /// frees.
    Lazy,
}

/// Hands out `batch_size` rows at a time, interleaved out of the store batches
/// the heaps referenced.
struct EmitState {
    /// The input's columns, plus the ranking column when `emit_ranks` is set.
    output_schema: SchemaRef,
    /// Whether each chunk gets the ranking column.
    emit_ranks: bool,
    metrics: TopKMetrics,
    batch_size: usize,
    /// The store's batches, positionally indexed by `positions`.
    batches: Vec<RecordBatch>,
    /// Each store `batch_id`'s index into `batches`.
    positions: HashMap<u32, usize>,
    /// The rows still to emit, pulled one chunk per poll.
    slots: EmitSlots,
    /// The chunk being built, as `(array_pos, row)` pairs into `batches`, and
    /// their ranking values when `emit_ranks` is set. Reused across chunks,
    /// so this bookkeeping is bounded by `batch_size`, not by the rows
    /// retained.
    indices: Vec<(usize, usize)>,
    ranks: Vec<u64>,
    /// Scratch for [`interleave_referenced`], one entry per batch.
    remap: Vec<usize>,
    /// What [`interleave_fitting`] built for the current chunk: one batch,
    /// unless the chunk was split to fit a dictionary key.
    parts: Vec<RecordBatch>,
    /// Finished parts of a split chunk not yet returned, one per poll.
    pending: VecDeque<RecordBatch>,
    /// Covers the pinned batches, what `slots` holds, and the chunk scratch
    /// for as long as they are held.
    ///
    /// Carried here rather than dropped at the end of `emit` so the bytes stay
    /// accounted for until the stream is, and released by this struct's drop.
    /// The store's batches are pinned until the last chunk, so only what
    /// [`EmitSource::take_freed`] reports is handed back as chunks are emitted.
    ///
    /// Declared last so it drops last: fields drop in declaration order,
    /// and releasing it before `batches` and `slots` are freed would
    /// briefly leave their bytes unaccounted.
    reservation: MemoryReservation,
}

impl EmitState {
    /// Return the stream that emits `slots`, `len` rows in output order, out of
    /// `store`. Shared by [`PartitionedTopK::emit`],
    /// [`PartitionedTopKRank::emit`] and [`PartitionedTopKDenseRank::emit`],
    /// which differ only in that order and in how they derive each row's
    /// ranking value, which is kept only when `emit_ranks` is set.
    /// `slots_bytes` is what `slots` holds until it is dropped.
    #[expect(clippy::too_many_arguments)]
    fn stream(
        output_schema: SchemaRef,
        emit_ranks: bool,
        metrics: TopKMetrics,
        reservation: MemoryReservation,
        batch_size: usize,
        store: &RecordBatchStore,
        slots: EmitSlots,
        slots_bytes: usize,
        len: usize,
    ) -> Result<SendableRecordBatchStream> {
        let timer = metrics.baseline.elapsed_compute().timer();
        // Cloned, an `Arc` bump per column, because the batches outlive the
        // store, which the caller drops as `emit` returns.
        let (batches, positions) = store.positional();
        let batches: Vec<RecordBatch> = batches.into_iter().cloned().collect();
        let chunk = batch_size.min(len);
        let indices = Vec::with_capacity(chunk);
        let ranks = Vec::with_capacity(if emit_ranks { chunk } else { 0 });
        drop(timer);

        // What survives this function is the store's batches — pinned until the
        // returned stream is dropped — plus what `slots` holds, one chunk of
        // `indices` and `ranks`, and `positions` and `remap`, one entry each
        // per batch. Everything else the operator held (its scratch buffers,
        // its encoders) is freed by now, so the resize below is normally a
        // shrink. The reservation moves into the stream state rather than being
        // dropped here: releasing it while the store is still pinned would stop
        // accounting for bytes that are still held, which is the one direction
        // that matters.
        reservation.try_resize(
            size_of::<EmitState>()
                + store.batches_size
                + batches.capacity() * size_of::<RecordBatch>()
                + positions.allocation_size()
                + slots_bytes
                + indices.capacity() * size_of::<(usize, usize)>()
                + ranks.capacity() * size_of::<u64>()
                + batches.len() * size_of::<usize>(),
        )?;

        let state = EmitState {
            output_schema: Arc::clone(&output_schema),
            emit_ranks,
            metrics,
            reservation,
            batch_size,
            remap: vec![usize::MAX; batches.len()],
            batches,
            positions,
            slots,
            indices,
            ranks,
            parts: Vec::with_capacity(1),
            pending: VecDeque::new(),
        };

        Ok(Box::pin(RecordBatchStreamAdapter::new(
            output_schema,
            futures::stream::try_unfold(state, |mut state| async move {
                Ok(state.next_batch()?.map(|batch| (batch, state)))
            }),
        )))
    }

    /// Build the next chunk, or `None` once every retained row has been
    /// emitted.
    fn next_batch(&mut self) -> Result<Option<RecordBatch>> {
        if let Some(batch) = self.pending.pop_front() {
            return Ok(Some(batch));
        }
        let _timer = self.metrics.baseline.elapsed_compute().timer();

        self.indices.clear();
        self.ranks.clear();
        // A `DENSE_RANK` group's rows from one batch arrive back to back, so
        // the batch is looked up once per run of them rather than once per row.
        let mut last: Option<(u32, usize)> = None;
        for (slot, rank) in (&mut self.slots).take(self.batch_size) {
            let array_pos = match last {
                Some((batch_id, pos)) if batch_id == slot.batch_id => pos,
                _ => {
                    let pos = *self
                        .positions
                        .get(&slot.batch_id)
                        .expect("a retained slot's batch_id is present in the store");
                    last = Some((slot.batch_id, pos));
                    pos
                }
            };
            self.indices.push((array_pos, slot.row as usize));
            if self.emit_ranks {
                self.ranks.push(rank);
            }
        }
        // Most chunks free nothing (every `Collect` chunk, and every `Lazy`
        // chunk that ends inside a partition), so skip the pool call for them.
        let freed = self.slots.take_freed()?;
        if freed > 0 {
            self.reservation.shrink(freed);
        }
        if self.indices.is_empty() {
            return Ok(None);
        }

        interleave_fitting(
            &self.batches,
            &self.indices,
            &mut self.remap,
            &mut self.parts,
        )?;
        let mut start = 0;
        for part in self.parts.drain(..) {
            let end = start + part.num_rows();
            let ranks = self
                .emit_ranks
                .then(|| self.ranks[start..end].iter().copied());
            self.pending.push_back(finish_chunk(
                part,
                ranks,
                &self.output_schema,
                &self.metrics,
            )?);
            start = end;
        }
        Ok(self.pending.pop_front())
    }
}

/// Finish one output chunk: append `ranks` as its last column under
/// `output_schema` when the operator emits the ranking column, then count the
/// chunk in `output_rows`.
///
/// Each of the three retention policies derives the values differently —
/// see [`PartitionedTopK::emit`], [`PartitionedTopKRank::emit`], and
/// [`PartitionedTopKDenseRank::emit`] — but all three know them by the time
/// they build an output batch, which is what makes the
/// `BoundedWindowAggExec` above the operator removable. `RecordBatch::try_new`
/// rejects a `ranks` whose length differs from the chunk's.
fn finish_chunk(
    batch: RecordBatch,
    ranks: Option<impl IntoIterator<Item = u64>>,
    output_schema: &SchemaRef,
    metrics: &TopKMetrics,
) -> Result<RecordBatch> {
    let batch = match ranks {
        None => batch,
        Some(ranks) => {
            let mut columns = batch.columns().to_vec();
            columns.push(Arc::new(UInt64Array::from_iter_values(ranks)));
            RecordBatch::try_new(Arc::clone(output_schema), columns)?
        }
    };
    (&batch).record_output(&metrics.baseline);
    Ok(batch)
}

/// Per-partition state for `RANK()` semantics.
///
/// `RANK ≤ K` keeps the K best rows by ORDER BY plus every row tied at the
/// K-th-best ORDER BY value — the boundary — so a partition can retain more
/// than K rows when ties straddle it. The K best live in `heap`; the rows
/// tied with its root beyond those K live in `ties`.
///
/// Like [`PartitionHeap`], this holds only store coordinates: the output
/// columns of every retained row, heap or tie, live in the operator's one
/// shared [`RecordBatchStore`].
#[derive(Debug, Default)]
struct RankPartitionState {
    heap: PartitionHeap,
    /// Rows tied with `heap`'s root. They all share its key, so none is stored.
    /// Only ever non-empty while `heap` is full.
    ties: Vec<StoreRef>,
}

impl StoreSlots for RankPartitionState {
    fn store_rows(&self) -> impl Iterator<Item = StoreRef> + '_ {
        self.heap.store_rows().chain(self.ties.iter().copied())
    }

    fn repoint(&mut self, mut moved_to: impl FnMut(StoreRef) -> StoreRef) {
        self.heap.repoint(&mut moved_to);
        for tie in &mut self.ties {
            *tie = moved_to(*tie);
        }
    }
}

/// Sibling to [`PartitionedTopK`] implementing `RANK()` semantics.
///
/// Per partition, retains the K-best rows plus every row tied at the
/// K-th-best ORDER BY value (so `WHERE rk <= K` may keep more than K
/// rows when ties straddle the boundary). Shares everything in
/// [`PartitionedTopKCore`] with [`PartitionedTopK`] and admits rows the same
/// way — decide per row, then gather everything the batch contributed once —
/// with a [`RankPartitionState`] per partition in place of a bare heap.
///
/// # Algorithm (per row)
///
/// Compare the row's encoded ORDER BY bytes against the heap's root — the
/// K-th-best row, which is by definition the admission boundary. There is
/// no boundary until the heap fills to K rows:
///
/// - heap not full → admit to the heap
/// - row's ob `==` boundary → admit to ties
/// - row's ob `>` boundary → drop
/// - row's ob `<` boundary → admit to the heap, evicting the root. If the
///   new root still has the evicted row's key, the evicted row is still tied
///   at the boundary and moves to ties; otherwise the boundary moved up, the
///   old ties no longer satisfy `rk ≤ K`, and they are released along with
///   the evicted row.
pub(crate) struct PartitionedTopKRank {
    core: PartitionedTopKCore<RankPartitionState>,
    /// The key of the row an admission just evicted, so the new boundary can
    /// be compared against it. Trades buffers with the heap root on every
    /// strictly-better admission, so its capacity is counted in
    /// `core.state_bytes`.
    evicted_key: Vec<u8>,
}

impl PartitionedTopKRank {
    #[expect(clippy::too_many_arguments)]
    pub(crate) fn try_new(
        partition_id: usize,
        schema: &SchemaRef,
        partition_exprs: Vec<Arc<dyn PhysicalExpr>>,
        partition_sort_fields: Vec<SortField>,
        order_expr: LexOrdering,
        k: usize,
        batch_size: usize,
        runtime: &Arc<RuntimeEnv>,
        metrics: &ExecutionPlanMetricsSet,
        ranked_schema: Option<SchemaRef>,
    ) -> Result<Self> {
        Ok(Self {
            core: PartitionedTopKCore::try_new(
                "PartitionedTopKRank",
                partition_id,
                schema,
                partition_exprs,
                partition_sort_fields,
                order_expr,
                k,
                batch_size,
                runtime,
                metrics,
                ranked_schema,
            )?,
            evicted_key: Vec::new(),
        })
    }

    /// Encode the partition and ORDER BY columns once each for the whole batch,
    /// run every row through its partition's rank classifier, then register
    /// the admitted rows in the shared store with one gather.
    pub(crate) fn insert_batch(&mut self, batch: &RecordBatch) -> Result<()> {
        if batch.num_rows() == 0 {
            // Nothing is admitted, so the reservation stays as it is.
            return Ok(());
        }
        let k = self.core.k;
        let evicted_key = &mut self.evicted_key;
        self.core
            .insert_batch_with(batch, |state, key, at, admission| {
                match state.heap.classify(k, key) {
                    // Strictly worse than the boundary: drop the row.
                    Some(Ordering::Greater) => return false,
                    Some(Ordering::Equal) => {
                        admission.grown += push_slot(&mut state.ties, at);
                    }
                    None => {
                        let (evicted, grown) = state.heap.add(k, key, at);
                        debug_assert!(
                            evicted.is_none(),
                            "a heap that is not full evicts nothing"
                        );
                        admission.grown += grown;
                    }
                    Some(Ordering::Less) => {
                        // The old root's key comes back in `evicted_key`, to tell
                        // whether the boundary moved.
                        let (evicted, grown) =
                            state.heap.replace_worst(key, at, evicted_key);
                        admission.grown += grown;
                        if state.heap.worst_key() == Some(evicted_key.as_slice()) {
                            // Boundary unchanged: the evicted row is still tied at
                            // it. Its slot moves to the tie list, and its store use
                            // with it — no gather, no release.
                            admission.grown += push_slot(&mut state.ties, evicted);
                        } else {
                            // Boundary moved up: the evicted row and every tie
                            // (from this batch or earlier ones) now rank below K.
                            admission.release(evicted);
                            for &tie in &state.ties {
                                admission.release(tie);
                            }
                            admission.freed +=
                                state.ties.capacity() * size_of::<StoreRef>();
                            state.ties = Vec::new();
                        }
                    }
                }
                // Every arm but `Greater` admitted the row, to the heap or to ties,
                // so each counts, as every admission does in `PartitionedTopK`.
                admission.replacements += 1;
                true
            })?;
        self.core.reservation.try_resize(self.size())?;
        Ok(())
    }

    /// Drain every partition in partition-key order and return the rows as a
    /// stream of `RecordBatch`es ordered by `(partition_keys, order_keys)`.
    /// Within a partition, heap rows come first (sorted by ob), then tie rows
    /// (all sharing the boundary ob).
    pub(crate) fn emit(self) -> Result<SendableRecordBatchStream> {
        self.core.emit_with(|mut state| {
            let heap = state.heap.drain_sorted();
            // `RANK` is `1 + (rows with a strictly smaller ORDER BY value)`.
            // Counting positions is only valid because the retained set is a
            // *complete* order-prefix of the partition: the heap keeps the K
            // smallest keys and the ties only add rows equal to the boundary, so
            // no row with a smaller key than a retained row was ever dropped.
            //
            // The ties all sit at the boundary, the heap's largest key, so they
            // share the rank of the first heap row holding it. Ties exist only
            // while the heap is full, so a heap with no rows has none.
            let boundary_rank = heap.last().map_or(0, |worst| {
                heap.partition_point(|slot| slot.key < worst.key) as u64 + 1
            });
            // Over the sorted heap, a row either ties with its predecessor and
            // repeats its rank or starts a new one at its own 1-based position.
            let mut prev: Option<Vec<u8>> = None;
            let mut rank = 0;
            let heap = heap.into_iter().zip(1u64..).map(move |(slot, position)| {
                if prev.as_ref() != Some(&slot.key) {
                    rank = position;
                }
                prev = Some(slot.key);
                (slot.at, rank)
            });
            heap.chain(state.ties.into_iter().map(move |at| (at, boundary_rank)))
        })
    }

    /// Total memory currently held by this operator, including every
    /// partition's heap and ties and every batch the store still pins. O(1),
    /// see [`PartitionedTopKCore::allocated_size`].
    fn size(&self) -> usize {
        size_of::<Self>() + self.core.allocated_size()
    }
}

/// Per-partition state for `DENSE_RANK()` semantics.
///
/// Every retained row of the partition, grouped by ORDER BY value: `groups`
/// maps each of the at most `k` distinct-smallest values seen so far to where
/// every row holding it lives in the store. Like [`RankPartitionState`], this
/// holds only store coordinates: the output columns of every retained row live
/// in the operator's one shared [`RecordBatchStore`].
#[derive(Debug, Default)]
struct DenseRankPartitionState {
    /// Keyed by the row-encoded ORDER BY bytes, capped at `k` keys. Each
    /// group's rows are in the order they were admitted, which `emit` keeps.
    groups: HashMap<Vec<u8>, Vec<StoreRef>>,
    /// The same keys as `groups`, in a max-heap: the admission boundary
    /// (the largest tracked ob value) is an O(1) `peek()` check, and
    /// admission / removal are O(log K).
    ///
    /// INVARIANT: `keys` and `groups.keys()` hold the same set. Every
    /// insertion into / removal from `groups` must mirror into `keys`.
    keys: BinaryHeap<Vec<u8>>,
}

impl DenseRankPartitionState {
    /// Track the previously unseen ob value `key`, holding the row at `at` as
    /// its only row, and return the bytes this newly allocated.
    ///
    /// `keys` and `groups` each own a copy of the key bytes. The table is
    /// charged through `allocation_size` rather than `capacity`, which a
    /// removal can lower without freeing anything, so the running total stays
    /// exact across evictions.
    fn insert_group(&mut self, key: &[u8], at: StoreRef) -> usize {
        let table_before = self.groups.allocation_size();
        let heap_before = self.keys.capacity();
        let heap_key = key.to_vec();
        let map_key = key.to_vec();
        let rows = vec![at];
        let grown = heap_key.capacity()
            + map_key.capacity()
            + rows.capacity() * size_of::<StoreRef>();
        self.keys.push(heap_key);
        self.groups.insert(map_key, rows);
        grown
            + (self.groups.allocation_size() - table_before)
            + (self.keys.capacity() - heap_before) * size_of::<Vec<u8>>()
    }

    /// Replace the largest tracked ob value with the smaller, previously
    /// unseen `key`, holding the row at `at` as its only row, reusing the old
    /// key buffers (see [`refill_key`]) and letting `PeekMut` sift down, so a
    /// steady-state eviction of fixed-width keys allocates nothing. Every old
    /// row goes back through `admission`.
    fn replace_max(&mut self, key: &[u8], at: StoreRef, admission: &mut Admission<'_>) {
        let table_before = self.groups.allocation_size();
        let mut heap_key = self
            .keys
            .peek_mut()
            .expect("a full partition holds k >= 1 keys");
        let (mut map_key, mut rows) = self
            .groups
            .remove_entry(heap_key.as_slice())
            .expect("keys mirrors groups");
        // A group's rows from one batch sit next to each other, so each run of
        // them drops its uses with one store lookup rather than one per row.
        for run in rows.chunk_by(|a, b| a.batch_id == b.batch_id) {
            admission.release_n(run[0].batch_id, run.len());
        }
        admission.replacements += rows.len();
        admission.freed += heap_key.capacity()
            + map_key.capacity()
            + rows.capacity() * size_of::<StoreRef>();

        refill_key(&mut heap_key, key);
        refill_key(&mut map_key, key);
        if rows.len() == 1 {
            rows[0] = at;
        } else {
            // Do not let a group that was large pin its capacity.
            rows = vec![at];
        }
        admission.grown += heap_key.capacity()
            + map_key.capacity()
            + rows.capacity() * size_of::<StoreRef>();
        drop(heap_key);
        self.groups.insert(map_key, rows);
        admission.grown += self.groups.allocation_size() - table_before;
    }
}

/// Overwrite an evicted key buffer with `key`, reusing it unless it holds
/// more than twice what `key` needs: a variable-width key that was long would
/// otherwise keep its capacity after a short one replaces it, for as long as
/// the slot lives.
fn refill_key(buf: &mut Vec<u8>, key: &[u8]) {
    if buf.capacity() > 2 * key.len() {
        *buf = key.to_vec();
    } else {
        buf.clear();
        buf.extend_from_slice(key);
    }
}

impl StoreSlots for DenseRankPartitionState {
    const ORDER_FREE: bool = true;
    const EMIT_ORDER: EmitOrder = EmitOrder::Lazy;

    /// What [`Self::insert_group`], [`Self::replace_max`] and [`push_slot`]
    /// charge: the table, the heap's buffer, both copies of every key, and
    /// every group's rows.
    fn held_bytes(&self) -> usize {
        self.groups.allocation_size()
            + self.keys.capacity() * size_of::<Vec<u8>>()
            + self.keys.iter().map(Vec::capacity).sum::<usize>()
            + self
                .groups
                .iter()
                .map(|(key, rows)| {
                    key.capacity() + rows.capacity() * size_of::<StoreRef>()
                })
                .sum::<usize>()
    }

    fn store_rows(&self) -> impl Iterator<Item = StoreRef> + '_ {
        self.groups.values().flatten().copied()
    }

    fn repoint(&mut self, mut moved_to: impl FnMut(StoreRef) -> StoreRef) {
        for at in self.groups.values_mut().flatten() {
            *at = moved_to(*at);
        }
    }
}

/// Sibling to [`PartitionedTopK`] / [`PartitionedTopKRank`] implementing
/// `DENSE_RANK()` semantics.
///
/// Per partition, retains every row whose ORDER BY value is among the K
/// distinct-smallest ob values seen for that partition. The total row
/// count kept per partition is unbounded in `rows_per_distinct_value`
/// (unlike `RANK`, which is bounded above by K + boundary ties).
///
/// Shares everything in [`PartitionedTopKCore`] with [`PartitionedTopK`] and
/// admits rows the same way — decide per row, then gather everything the batch
/// contributed once — with a [`DenseRankPartitionState`] per partition in
/// place of a bare heap. So what the store pins is bounded by the rows
/// retained, not by the input batches they arrived in.
///
/// # Algorithm (per row)
///
/// Once a partition holds K distinct ob values, the largest of them, read
/// from the `keys` max-heap in O(1), is the admission boundary:
///
/// - row's ob `>` boundary → drop
/// - row's ob already tracked → admit to its group
/// - row's ob new, fewer than K tracked → admit as a new group
/// - row's ob new, K tracked → it is below the boundary: larger values were
///   dropped above, and an equal one would already be tracked. Evict the
///   entire boundary group — up to many rows, from any number of batches —
///   and admit the row as a new group. The evicted rows are added to the
///   `row_replacements` metric.
pub(crate) struct PartitionedTopKDenseRank {
    core: PartitionedTopKCore<DenseRankPartitionState>,
}

impl PartitionedTopKDenseRank {
    /// `ranked_schema` is as for [`PartitionedTopKCore::try_new`].
    #[expect(clippy::too_many_arguments)]
    pub(crate) fn try_new(
        partition_id: usize,
        schema: &SchemaRef,
        partition_exprs: Vec<Arc<dyn PhysicalExpr>>,
        partition_sort_fields: Vec<SortField>,
        order_expr: LexOrdering,
        k: usize,
        batch_size: usize,
        runtime: &Arc<RuntimeEnv>,
        metrics: &ExecutionPlanMetricsSet,
        ranked_schema: Option<SchemaRef>,
    ) -> Result<Self> {
        Ok(Self {
            core: PartitionedTopKCore::try_new(
                "PartitionedTopKDenseRank",
                partition_id,
                schema,
                partition_exprs,
                partition_sort_fields,
                order_expr,
                k,
                batch_size,
                runtime,
                metrics,
                ranked_schema,
            )?,
        })
    }

    /// Encode the partition and ORDER BY columns once each for the whole batch,
    /// run every row through its partition's group admission, then register
    /// the admitted rows in the shared store with one gather.
    pub(crate) fn insert_batch(&mut self, batch: &RecordBatch) -> Result<()> {
        if batch.num_rows() == 0 {
            // Nothing is admitted, so the reservation stays as it is.
            return Ok(());
        }
        let k = self.core.k;
        self.core
            .insert_batch_with(batch, |state, key, at, admission| {
                // Once the partition holds its full K distinct ob values, the
                // largest of them is the bar a new value must beat, and that bar
                // only ever gets stricter: the only way in from here is to evict
                // that largest and put something strictly smaller in its place. So
                // a row worse than today's bar can never be admitted. Rows *equal*
                // to it must still go through: that value is one of the K being
                // held, so its rows belong to a live group.
                let full = state.groups.len() == k;
                if full && state.keys.peek().is_some_and(|max| key > max.as_slice()) {
                    return false;
                }
                if let Some(rows) = state.groups.get_mut(key) {
                    admission.grown += push_slot(rows, at);
                } else if full {
                    // Every row of the boundary group, from this batch or
                    // earlier ones, now ranks below K.
                    state.replace_max(key, at, admission);
                } else {
                    admission.grown += state.insert_group(key, at);
                }
                true
            })?;
        self.core.reservation.try_resize(self.size())?;
        Ok(())
    }

    /// Drain every partition in partition-key order and return the rows as a
    /// stream of `RecordBatch`es ordered by `(partition_keys, order_keys)`.
    /// Within a partition the distinct ob keys are sorted (byte-comparable
    /// encoding == sort order), and a group's rows keep the order they were
    /// admitted in.
    ///
    /// The partitions are drained as the stream is polled: a group already
    /// holds one 8-byte [`StoreRef`] per row, so collecting `(StoreRef, u64)`
    /// pairs up front would make emit need more memory than accumulating did,
    /// up to every row of one huge tied group at once.
    pub(crate) fn emit(self) -> Result<SendableRecordBatchStream> {
        self.core.emit_with(|state| {
            let mut groups: Vec<(Vec<u8>, Vec<StoreRef>)> =
                state.groups.into_iter().collect();
            groups.sort_unstable_by(|(a, _), (b, _)| a.cmp(b));
            // `DENSE_RANK` is the 1-based index of a row's distinct ob value
            // within its partition, and the state holds exactly the K
            // distinct-smallest values — so the group's position *is* the
            // rank, shared by every row of the group.
            groups
                .into_iter()
                .zip(1u64..)
                .flat_map(|((_key, rows), dense_rank)| {
                    rows.into_iter().map(move |at| (at, dense_rank))
                })
        })
    }

    /// Total memory currently held by this operator, including every
    /// partition's groups and every batch the store still pins. O(1), see
    /// [`PartitionedTopKCore::allocated_size`].
    fn size(&self) -> usize {
        size_of::<Self>() + self.core.allocated_size()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metrics::MetricValue;
    use crate::spill::get_record_batch_memory_size;
    use arrow::array::{
        AsArray, BinaryViewBuilder, BooleanArray, Float64Array, Int32Array, Int64Array,
        StringArray, StringDictionaryBuilder, StringViewArray, StringViewBuilder,
        builder::make_view,
    };
    use arrow::buffer::NullBuffer;
    use arrow::datatypes::{
        DataType, Field, Int8Type, Int32Type, Int64Type, Schema, UInt64Type,
    };
    use arrow_schema::SortOptions;
    use datafusion_common::utils::memory::RecordBatchMemoryCounter;
    use datafusion_common::{DataFusionError, assert_batches_eq, exec_datafusion_err};
    use datafusion_execution::memory_pool::{
        GreedyMemoryPool, MemoryPool, UnboundedMemoryPool,
    };
    use datafusion_execution::runtime_env::RuntimeEnvBuilder;
    use datafusion_physical_expr::{DynamicFilterTracking, expressions::col};
    use futures::TryStreamExt;

    /// This test ensures the size calculation is correct for RecordBatches with multiple columns.
    #[test]
    fn test_record_batch_store_size() {
        // given
        let schema = Arc::new(Schema::new(vec![
            Field::new("ints", DataType::Int32, true),
            Field::new("float64", DataType::Float64, false),
        ]));
        let mut record_batch_store = RecordBatchStore::new();
        let int_array =
            Int32Array::from(vec![Some(1), Some(2), Some(3), Some(4), Some(5)]); // 5 * 4 = 20
        let float64_array = Float64Array::from(vec![1.0, 2.0, 3.0, 4.0, 5.0]); // 5 * 8 = 40

        let record_batch_entry = RecordBatchEntry {
            id: 0,
            batch: RecordBatch::try_new(
                schema,
                vec![Arc::new(int_array), Arc::new(float64_array)],
            )
            .unwrap(),
            uses: 1,
        };

        // when insert record batch entry
        record_batch_store.insert(record_batch_entry);
        assert_eq!(record_batch_store.batches_size, 60);

        // when unuse record batch entry
        record_batch_store.unuse(0);
        assert_eq!(record_batch_store.batches_size, 0);
    }

    fn make_ab_schema() -> SchemaRef {
        make_ab_schema_with_nullable_a(false)
    }

    fn make_ab_schema_with_nullable_a(a_nullable: bool) -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, a_nullable),
            Field::new("b", DataType::Float64, false),
        ]))
    }

    // Local TopK tests use one emitter; shared-filter cases pass the partition count explicitly.
    fn make_topk_filter() -> Arc<RwLock<TopKDynamicFilters>> {
        make_shared_topk_filter(1)
    }

    fn make_shared_topk_filter(
        topk_emitter_count: usize,
    ) -> Arc<RwLock<TopKDynamicFilters>> {
        Arc::new(RwLock::new(
            TopKDynamicFilters::new_with_topk_emitter_count(
                Arc::new(DynamicFilterPhysicalExpr::new(vec![], lit(true))),
                topk_emitter_count,
            ),
        ))
    }

    /// Builds the `(a, b)` fixture used by prefix-completion tests:
    /// full sort `(a, b)`, input prefix `[a]`, `k = 3`, and batch size 2.
    fn make_ab_topk(
        schema: SchemaRef,
        filter: Arc<RwLock<TopKDynamicFilters>>,
    ) -> Result<TopK> {
        make_ab_topk_with_options(0, schema, filter, SortOptions::default())
    }

    fn make_ab_topk_with_options(
        partition_id: usize,
        schema: SchemaRef,
        filter: Arc<RwLock<TopKDynamicFilters>>,
        a_options: SortOptions,
    ) -> Result<TopK> {
        let sort_expr_a = PhysicalSortExpr {
            expr: col("a", schema.as_ref())?,
            options: a_options,
        };
        let sort_expr_b = PhysicalSortExpr {
            expr: col("b", schema.as_ref())?,
            options: SortOptions::default(),
        };

        TopK::try_new(
            partition_id,
            schema,
            vec![sort_expr_a.clone()],
            LexOrdering::from([sort_expr_a, sort_expr_b]),
            3,
            2,
            Arc::new(RuntimeEnv::default()),
            &ExecutionPlanMetricsSet::new(),
            filter,
        )
    }

    #[test]
    fn test_topk_size_common_sort_prefix_converter() -> Result<()> {
        let schema = make_ab_schema();
        let sort_expr = PhysicalSortExpr {
            expr: col("a", schema.as_ref())?,
            options: SortOptions::default(),
        };
        let make_topk = |common_sort_prefix| {
            TopK::try_new(
                0,
                Arc::clone(&schema),
                common_sort_prefix,
                LexOrdering::from([sort_expr.clone()]),
                3,
                2,
                Arc::new(RuntimeEnv::default()),
                &ExecutionPlanMetricsSet::new(),
                make_topk_filter(),
            )
        };
        let without_prefix = make_topk(vec![])?;
        let with_prefix = make_topk(vec![sort_expr.clone()])?;
        let converter_size = with_prefix
            .common_sort_prefix_converter
            .as_ref()
            .expect("common sort prefix converter")
            .size();
        assert!(converter_size > 0);
        assert!(without_prefix.common_sort_prefix_converter.is_none());
        assert_eq!(
            without_prefix.size(),
            size_of::<TopK>()
                + without_prefix.row_converter.size()
                + without_prefix.scratch_rows.size()
                + without_prefix.heap.size()
        );
        assert_eq!(with_prefix.size(), without_prefix.size() + converter_size);

        Ok(())
    }

    /// Reads the `output_batches` and `output_rows` metrics recorded by an emit.
    fn output_batches_and_rows(metrics: &ExecutionPlanMetricsSet) -> (usize, usize) {
        let metrics = metrics.clone_inner();
        let batches = metrics
            .sum(|m| matches!(m.value(), MetricValue::OutputBatches(_)))
            .expect("output_batches metric")
            .as_usize();
        (batches, metrics.output_rows().expect("output_rows metric"))
    }

    /// Regression test for #24468: `emit` splits the heap's single batch into
    /// `batch_size` chunks, so `output_batches` must count each emitted chunk
    /// rather than the one pre-split batch.
    #[tokio::test]
    async fn test_topk_output_batches_metric_counts_emitted_batches() -> Result<()> {
        let schema = make_ab_schema();
        let metrics = ExecutionPlanMetricsSet::new();
        let sort_expr = PhysicalSortExpr {
            expr: col("a", schema.as_ref())?,
            options: SortOptions::default(),
        };
        // k = 5 with batch_size = 2 => emitted batches of [2, 2, 1]
        let mut topk = TopK::try_new(
            0,
            Arc::clone(&schema),
            vec![],
            LexOrdering::from([sort_expr]),
            5,
            2,
            Arc::new(RuntimeEnv::default()),
            &metrics,
            make_topk_filter(),
        )?;

        topk.insert_batch(make_ab_batch(
            Arc::clone(&schema),
            &[Some(5), Some(4), Some(3), Some(2), Some(1), Some(0)],
            &[0.0, 1.0, 2.0, 3.0, 4.0, 5.0],
        )?)?;

        let results: Vec<_> = topk.emit()?.try_collect().await?;
        let row_counts: Vec<usize> = results.iter().map(|b| b.num_rows()).collect();
        assert_eq!(row_counts, vec![2, 2, 1]);
        assert_eq!(output_batches_and_rows(&metrics), (3, 5));

        Ok(())
    }

    fn make_ab_batch(
        schema: SchemaRef,
        a: &[Option<i32>],
        b: &[f64],
    ) -> Result<RecordBatch> {
        Ok(RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(a.to_vec())) as ArrayRef,
                Arc::new(Float64Array::from(b.to_vec())) as ArrayRef,
            ],
        )?)
    }

    type AbRow = (Option<i32>, f64);

    fn make_ab_rows_batch(schema: SchemaRef, rows: &[AbRow]) -> Result<RecordBatch> {
        let (a, b): (Vec<_>, Vec<_>) = rows.iter().copied().unzip();
        make_ab_batch(schema, &a, &b)
    }

    #[tokio::test]
    async fn test_early_completion_marks_finished_with_prefix() -> Result<()> {
        let schema = make_ab_schema();
        let mut topk = make_ab_topk(Arc::clone(&schema), make_topk_filter())?;

        topk.insert_batch(make_ab_batch(
            Arc::clone(&schema),
            &[Some(1), Some(1), Some(2)],
            &[20.0, 15.0, 30.0],
        )?)?;
        assert!(!topk.finished);

        topk.insert_batch(make_ab_batch(
            Arc::clone(&schema),
            &[Some(2), Some(3)],
            &[10.0, 20.0],
        )?)?;
        assert!(topk.finished);

        let results: Vec<_> = topk.emit()?.try_collect().await?;
        assert_batches_eq!(
            &[
                "+---+------+",
                "| a | b    |",
                "+---+------+",
                "| 1 | 15.0 |",
                "| 1 | 20.0 |",
                "| 2 | 10.0 |",
                "+---+------+",
            ],
            &results
        );

        Ok(())
    }

    /// Regression test for #22849: a batch whose rows are entirely rejected by the
    /// heap's dynamic filter must still trigger `attempt_early_completion` when its
    /// last row's prefix is worse than the heap's worst.
    #[tokio::test]
    async fn test_early_completion_fires_when_filter_rejects_entire_batch() -> Result<()>
    {
        let schema = make_ab_schema();
        let mut topk = make_ab_topk(Arc::clone(&schema), make_topk_filter())?;

        topk.insert_batch(make_ab_batch(
            Arc::clone(&schema),
            &[Some(1), Some(1), Some(2)],
            &[20.0, 15.0, 30.0],
        )?)?;
        assert!(!topk.finished);

        topk.insert_batch(make_ab_batch(
            Arc::clone(&schema),
            &[Some(3), Some(3)],
            &[10.0, 20.0],
        )?)?;
        assert!(topk.finished);

        let results: Vec<_> = topk.emit()?.try_collect().await?;
        assert_batches_eq!(
            &[
                "+---+------+",
                "| a | b    |",
                "+---+------+",
                "| 1 | 15.0 |",
                "| 1 | 20.0 |",
                "| 2 | 30.0 |",
                "+---+------+",
            ],
            &results
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_early_completion_fires_when_batch_makes_no_replacements() -> Result<()>
    {
        let schema = make_ab_schema();
        let filter = make_topk_filter();
        let mut topk = make_ab_topk(Arc::clone(&schema), Arc::clone(&filter))?;

        topk.insert_batch(make_ab_batch(
            Arc::clone(&schema),
            &[Some(1), Some(1), Some(2)],
            &[20.0, 15.0, 30.0],
        )?)?;
        assert!(!topk.finished);

        let replacements_before = topk.metrics.row_replacements.value();

        // Keep the dynamic filter permissive so the second batch reaches
        // `find_new_topk_items`; all of its rows are worse than the heap max,
        // so this specifically exercises the `replacements == 0` path.
        filter.read().expr().update(lit(true))?;
        topk.insert_batch(make_ab_batch(
            Arc::clone(&schema),
            &[Some(3), Some(3)],
            &[10.0, 20.0],
        )?)?;
        assert_eq!(topk.metrics.row_replacements.value(), replacements_before);
        assert!(topk.finished);

        let results: Vec<_> = topk.emit()?.try_collect().await?;
        assert_batches_eq!(
            &[
                "+---+------+",
                "| a | b    |",
                "+---+------+",
                "| 1 | 15.0 |",
                "| 1 | 20.0 |",
                "| 2 | 30.0 |",
                "+---+------+",
            ],
            &results
        );

        Ok(())
    }

    /// An empty batch has no last row to prove early completion with, so it
    /// must leave the TopK unchanged, both with an empty heap and a full one.
    #[tokio::test]
    async fn test_empty_batch_with_prefix_does_not_finish() -> Result<()> {
        let schema = make_ab_schema();
        let mut topk = make_ab_topk(Arc::clone(&schema), make_topk_filter())?;
        let empty = RecordBatch::new_empty(Arc::clone(&schema));

        topk.insert_batch(empty.clone())?;
        assert!(!topk.finished);
        assert_eq!(topk.heap.store.len(), 0);

        topk.insert_batch(make_ab_batch(
            Arc::clone(&schema),
            &[Some(1), Some(1), Some(2)],
            &[20.0, 15.0, 30.0],
        )?)?;
        let heap_before = heap_snapshot(&topk);
        let store_len_before = topk.heap.store.len();

        topk.insert_batch(empty)?;
        assert!(!topk.finished);
        assert_eq!(heap_snapshot(&topk), heap_before);
        assert_eq!(topk.heap.store.len(), store_len_before);

        let results: Vec<_> = topk.emit()?.try_collect().await?;
        assert_batches_eq!(
            &[
                "+---+------+",
                "| a | b    |",
                "+---+------+",
                "| 1 | 15.0 |",
                "| 1 | 20.0 |",
                "| 2 | 30.0 |",
                "+---+------+",
            ],
            &results
        );

        Ok(())
    }

    /// Builds a `k = 3` TopK over `(a, b)` sorted by the single key `expr`,
    /// with no input sort prefix.
    fn make_single_key_topk(
        schema: SchemaRef,
        expr: Arc<dyn PhysicalExpr>,
        metrics: &ExecutionPlanMetricsSet,
    ) -> Result<TopK> {
        TopK::try_new(
            0,
            schema,
            vec![],
            LexOrdering::from([PhysicalSortExpr {
                expr,
                options: SortOptions::default(),
            }]),
            3,
            2,
            Arc::new(RuntimeEnv::default()),
            metrics,
            make_topk_filter(),
        )
    }

    fn heap_snapshot(topk: &TopK) -> Vec<(Vec<u8>, u32, usize)> {
        topk.heap
            .inner
            .iter()
            .map(|r| (r.row.clone(), r.batch_id, r.index))
            .collect()
    }

    #[tokio::test]
    async fn test_batch_rejected_by_threshold_leaves_heap_untouched() -> Result<()> {
        let schema = make_ab_schema();
        let metrics = ExecutionPlanMetricsSet::new();
        let mut topk =
            make_single_key_topk(Arc::clone(&schema), col("a", &schema)?, &metrics)?;

        topk.insert_batch(make_ab_batch(
            Arc::clone(&schema),
            &[Some(3), Some(1), Some(2)],
            &[0.0, 1.0, 2.0],
        )?)?;

        let rejected = make_ab_batch(
            Arc::clone(&schema),
            &[Some(7), Some(5), Some(9)],
            &[3.0, 4.0, 5.0],
        )?;
        // The heap is full, so the threshold must now reject every row.
        let threshold = topk.filter.read().expr.current()?;
        let passing = threshold
            .evaluate(&rejected)?
            .into_array(rejected.num_rows())?;
        assert!(!passing.as_boolean().has_true());

        let heap_before = heap_snapshot(&topk);
        let store_len_before = topk.heap.store.len();
        let replacements_before = topk.metrics.row_replacements.value();

        topk.insert_batch(rejected)?;

        assert_eq!(heap_snapshot(&topk), heap_before);
        assert_eq!(topk.heap.store.len(), store_len_before);
        assert_eq!(topk.metrics.row_replacements.value(), replacements_before);

        let results: Vec<_> = topk.emit()?.try_collect().await?;
        assert_batches_eq!(
            &[
                "+---+-----+",
                "| a | b   |",
                "+---+-----+",
                "| 1 | 1.0 |",
                "| 2 | 2.0 |",
                "| 3 | 0.0 |",
                "+---+-----+",
            ],
            &results
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_expression_sort_key_matches_column_sort_key() -> Result<()> {
        let schema = make_ab_schema();
        let column_metrics = ExecutionPlanMetricsSet::new();
        let expr_metrics = ExecutionPlanMetricsSet::new();
        let mut by_column = make_single_key_topk(
            Arc::clone(&schema),
            col("a", &schema)?,
            &column_metrics,
        )?;
        let a_plus_one = Arc::new(BinaryExpr::new(
            col("a", &schema)?,
            Operator::Plus,
            lit(1i32),
        ));
        let mut by_expr =
            make_single_key_topk(Arc::clone(&schema), a_plus_one, &expr_metrics)?;

        let inputs: [&[Option<i32>]; 4] = [
            &[Some(8), Some(5), Some(9)],
            &[Some(4), Some(10), Some(2)],
            &[Some(11), Some(12)],
            &[Some(6), Some(1), Some(7)],
        ];
        for a in inputs {
            let b: Vec<f64> = a.iter().map(|v| f64::from(v.unwrap()) / 2.0).collect();
            let batch = make_ab_batch(Arc::clone(&schema), a, &b)?;
            by_column.insert_batch(batch.clone())?;
            by_expr.insert_batch(batch)?;
            assert_eq!(
                by_expr.metrics.row_replacements.value(),
                by_column.metrics.row_replacements.value()
            );
        }

        let column_results: Vec<_> = by_column.emit()?.try_collect().await?;
        let expr_results: Vec<_> = by_expr.emit()?.try_collect().await?;
        let expected = [
            "+---+-----+",
            "| a | b   |",
            "+---+-----+",
            "| 1 | 0.5 |",
            "| 2 | 1.0 |",
            "| 4 | 2.0 |",
            "+---+-----+",
        ];
        assert_batches_eq!(expected, &column_results);
        assert_batches_eq!(expected, &expr_results);
        assert_eq!(
            output_batches_and_rows(&expr_metrics),
            output_batches_and_rows(&column_metrics)
        );

        Ok(())
    }

    struct SharedPrefixCase {
        name: &'static str,
        a_nullable: bool,
        a_options: SortOptions,
        threshold_source_rows: &'static [AbRow],
        lagging_partition_rows: &'static [AbRow],
        expected_finished: bool,
    }

    fn assert_shared_prefix_case(case: SharedPrefixCase) -> Result<()> {
        let schema = make_ab_schema_with_nullable_a(case.a_nullable);
        let filter = make_shared_topk_filter(2);

        let mut threshold_source = make_ab_topk_with_options(
            0,
            Arc::clone(&schema),
            Arc::clone(&filter),
            case.a_options,
        )?;
        threshold_source.insert_batch(make_ab_rows_batch(
            Arc::clone(&schema),
            case.threshold_source_rows,
        )?)?;
        assert!(
            filter
                .read()
                .shared_threshold
                .as_ref()
                .and_then(TopKThreshold::common_prefix_row)
                .is_some(),
            "{}: threshold-source partition should establish the shared prefix threshold",
            case.name
        );

        let mut lagging_partition = make_ab_topk_with_options(
            1,
            Arc::clone(&schema),
            Arc::clone(&filter),
            case.a_options,
        )?;
        lagging_partition
            .insert_batch(make_ab_rows_batch(schema, case.lagging_partition_rows)?)?;

        assert!(
            lagging_partition.heap.inner.is_empty(),
            "{}: lagging partition's local heap should remain empty",
            case.name
        );
        assert_eq!(
            lagging_partition.finished, case.expected_finished,
            "{}",
            case.name
        );

        Ok(())
    }

    #[test]
    fn test_shared_filter_can_finish_partition_before_local_heap_is_full() -> Result<()> {
        assert_shared_prefix_case(SharedPrefixCase {
            name: "shared threshold should finish lagging partition",
            a_nullable: false,
            a_options: SortOptions::default(),
            threshold_source_rows: &[(Some(1), 20.0), (Some(1), 15.0), (Some(2), 30.0)],
            lagging_partition_rows: &[(Some(3), 10.0), (Some(3), 20.0)],
            expected_finished: true,
        })
    }

    #[test]
    fn test_shared_prefix_threshold_boundary_cases() -> Result<()> {
        for case in [
            SharedPrefixCase {
                name: "equal prefix cannot prove completion",
                a_nullable: false,
                a_options: SortOptions::default(),
                threshold_source_rows: &[
                    (Some(1), 20.0),
                    (Some(1), 15.0),
                    (Some(2), 30.0),
                ],
                lagging_partition_rows: &[(Some(2), 40.0), (Some(2), 50.0)],
                expected_finished: false,
            },
            SharedPrefixCase {
                name: "descending prefix uses sort-order row encoding",
                a_nullable: false,
                a_options: SortOptions {
                    descending: true,
                    nulls_first: true,
                },
                threshold_source_rows: &[
                    (Some(10), 1.0),
                    (Some(10), 2.0),
                    (Some(9), 3.0),
                ],
                lagging_partition_rows: &[(Some(8), 1.0), (Some(8), 2.0)],
                expected_finished: true,
            },
            SharedPrefixCase {
                name: "NULLS LAST prefix uses sort-order row encoding",
                a_nullable: true,
                a_options: SortOptions {
                    descending: false,
                    nulls_first: false,
                },
                threshold_source_rows: &[
                    (Some(1), 20.0),
                    (Some(1), 15.0),
                    (Some(2), 30.0),
                ],
                lagging_partition_rows: &[(None, 10.0), (None, 20.0)],
                expected_finished: true,
            },
        ] {
            assert_shared_prefix_case(case)?;
        }
        Ok(())
    }

    fn make_single_column_topk(
        dynamic_filter: Arc<DynamicFilterPhysicalExpr>,
    ) -> Result<(SchemaRef, TopK)> {
        make_single_column_topk_with_filter(
            0,
            Arc::new(RwLock::new(TopKDynamicFilters::new(dynamic_filter))),
        )
    }

    fn make_single_column_topk_with_filter(
        partition_id: usize,
        filter: Arc<RwLock<TopKDynamicFilters>>,
    ) -> Result<(SchemaRef, TopK)> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let sort_expr = PhysicalSortExpr {
            expr: col("a", schema.as_ref())?,
            options: SortOptions::default(),
        };

        let topk = TopK::try_new(
            partition_id,
            Arc::clone(&schema),
            vec![sort_expr.clone()],
            LexOrdering::from([sort_expr]),
            2,
            10,
            Arc::new(RuntimeEnv::default()),
            &ExecutionPlanMetricsSet::new(),
            filter,
        )?;

        Ok((schema, topk))
    }

    #[tokio::test]
    async fn test_topk_marks_filter_complete() -> Result<()> {
        let dynamic_filter = Arc::new(DynamicFilterPhysicalExpr::new(vec![], lit(true)));
        let dynamic_filter_clone = Arc::clone(&dynamic_filter);
        let (schema, mut topk) = make_single_column_topk(dynamic_filter)?;

        let array: ArrayRef = Arc::new(Int32Array::from(vec![Some(3), Some(1), Some(2)]));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![array])?;
        topk.insert_batch(batch)?;

        let _results: Vec<_> = topk.emit()?.try_collect().await?;

        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            dynamic_filter_clone.wait_complete(),
        )
        .await
        .expect("single-emitter TopK should mark the dynamic filter complete");

        Ok(())
    }

    /// A cancelled TopK can still be processing a batch when the filter is
    /// reset for the next execution. It must not publish its bound there, while
    /// a TopK built after the reset still does.
    #[test]
    fn test_topk_does_not_publish_after_filter_reset() -> Result<()> {
        let expr = Arc::new(DynamicFilterPhysicalExpr::new(vec![], lit(true)));
        let dyn_expr: Arc<dyn PhysicalExpr> = Arc::clone(&expr) as _;
        let array: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3]));

        let (schema, mut cancelled) = make_single_column_topk(Arc::clone(&expr))?;
        expr.reset();
        cancelled.insert_batch(RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::clone(&array)],
        )?)?;
        assert!(expr.current()?.eq(&lit(true)));

        let _stream = cancelled.emit()?;
        assert!(matches!(
            DynamicFilterTracking::classify(&dyn_expr),
            DynamicFilterTracking::Watching(_)
        ));

        let (schema, mut current) = make_single_column_topk(Arc::clone(&expr))?;
        current.insert_batch(RecordBatch::try_new(schema, vec![array])?)?;
        assert!(!expr.current()?.eq(&lit(true)));

        let _stream = current.emit()?;
        assert!(matches!(
            DynamicFilterTracking::classify(&dyn_expr),
            DynamicFilterTracking::AllComplete
        ));
        Ok(())
    }

    #[tokio::test]
    async fn test_shared_topk_filter_completes_after_last_emitter() -> Result<()> {
        let dynamic_filter = Arc::new(DynamicFilterPhysicalExpr::new(vec![], lit(true)));
        let dynamic_filter_clone = Arc::clone(&dynamic_filter);
        let shared_filter = Arc::new(RwLock::new(
            TopKDynamicFilters::new_with_topk_emitter_count(dynamic_filter, 2),
        ));

        let (schema, mut topk_0) =
            make_single_column_topk_with_filter(0, Arc::clone(&shared_filter))?;
        let (_, mut topk_1) =
            make_single_column_topk_with_filter(1, Arc::clone(&shared_filter))?;

        let array: ArrayRef = Arc::new(Int32Array::from(vec![Some(3), Some(1), Some(2)]));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![array])?;
        topk_0.insert_batch(batch)?;
        let _results: Vec<_> = topk_0.emit()?.try_collect().await?;

        let dynamic_filter_expr: Arc<dyn PhysicalExpr> =
            Arc::<DynamicFilterPhysicalExpr>::clone(&dynamic_filter_clone);
        assert!(
            matches!(
                DynamicFilterTracking::classify(&dynamic_filter_expr),
                DynamicFilterTracking::Watching(_)
            ),
            "the shared filter should remain watchable until every TopK emits"
        );

        let array: ArrayRef = Arc::new(Int32Array::from(vec![Some(6), Some(4), Some(5)]));
        let batch = RecordBatch::try_new(schema, vec![array])?;
        topk_1.insert_batch(batch)?;
        let _results: Vec<_> = topk_1.emit()?.try_collect().await?;

        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            dynamic_filter_clone.wait_complete(),
        )
        .await
        .expect("the final shared TopK emitter should mark the dynamic filter complete");

        Ok(())
    }

    /// Schema for the `UNION ALL` fixture: `c0` is constant within each
    /// partition but differs between partitions, and `c1` orders the rows.
    fn make_c0_c1_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("c0", DataType::Int64, false),
            Field::new("c1", DataType::Int64, false),
        ]))
    }

    fn make_c0_c1_batch(schema: SchemaRef, rows: &[(i64, i64)]) -> Result<RecordBatch> {
        let c0: ArrayRef =
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0)));
        let c1: ArrayRef =
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.1)));
        Ok(RecordBatch::try_new(schema, vec![c0, c1])?)
    }

    fn c0_c1_sort_exprs(
        schema: &SchemaRef,
    ) -> Result<(PhysicalSortExpr, PhysicalSortExpr)> {
        Ok((
            PhysicalSortExpr {
                expr: col("c0", schema.as_ref())?,
                options: SortOptions::default(),
            },
            PhysicalSortExpr {
                expr: col("c1", schema.as_ref())?,
                options: SortOptions::default(),
            },
        ))
    }

    fn make_c0_c1_topk(
        partition_id: usize,
        schema: SchemaRef,
        common_sort_prefix: Vec<PhysicalSortExpr>,
        expr: LexOrdering,
        filter: Arc<RwLock<TopKDynamicFilters>>,
    ) -> Result<TopK> {
        TopK::try_new(
            partition_id,
            schema,
            common_sort_prefix,
            expr,
            2,
            8192,
            Arc::new(RuntimeEnv::default()),
            &ExecutionPlanMetricsSet::new(),
            filter,
        )
    }

    /// Inserts the `c0 = 5` and `c0 = 1` partitions into two TopKs that share
    /// `filter`, in the requested order, then returns the top 2 rows after
    /// merging the partition outputs on the full `[c0, c1]` key (what the
    /// `SortPreservingMergeExec` above the TopK does).
    async fn merged_c0_c1_top2(
        schema: &SchemaRef,
        topk_ordering: LexOrdering,
        common_sort_prefix: Vec<PhysicalSortExpr>,
        five_first: bool,
    ) -> Result<Vec<(i64, i64)>> {
        let filter = make_shared_topk_filter(2);
        let mut five = make_c0_c1_topk(
            0,
            Arc::clone(schema),
            common_sort_prefix.clone(),
            topk_ordering.clone(),
            Arc::clone(&filter),
        )?;
        let mut one = make_c0_c1_topk(
            1,
            Arc::clone(schema),
            common_sort_prefix,
            topk_ordering,
            filter,
        )?;

        let five_batch = make_c0_c1_batch(Arc::clone(schema), &[(5, 0), (5, 1)])?;
        let one_batch = make_c0_c1_batch(Arc::clone(schema), &[(1, 0), (1, 1)])?;
        if five_first {
            five.insert_batch(five_batch)?;
            one.insert_batch(one_batch)?;
        } else {
            one.insert_batch(one_batch)?;
            five.insert_batch(five_batch)?;
        }

        collect_c0_c1_top2([five, one]).await
    }

    async fn collect_c0_c1_top2(topks: [TopK; 2]) -> Result<Vec<(i64, i64)>> {
        let mut rows = Vec::new();
        for topk in topks {
            let batches: Vec<RecordBatch> = topk.emit()?.try_collect().await?;
            for batch in batches {
                let c0 = batch.column(0).as_primitive::<Int64Type>();
                let c1 = batch.column(1).as_primitive::<Int64Type>();
                rows.extend((0..batch.num_rows()).map(|i| (c0.value(i), c1.value(i))));
            }
        }
        // `SortPreservingMergeExec` merges on the full `[c0, c1]` key. With
        // four rows, sorting and truncating is equivalent.
        rows.sort_unstable();
        rows.truncate(2);
        Ok(rows)
    }

    /// The shared TopK threshold is comparable across partitions only when the
    /// sort key covers the constant that differs between them. With `[c0, c1]`
    /// as the TopK key and `[c0]` as the input sort prefix, both feeding orders
    /// keep both rows of the `c0 = 1` partition that the top 2 needs.
    #[tokio::test]
    async fn test_shared_filter_keeps_heterogeneous_constant_in_key() -> Result<()> {
        let schema = make_c0_c1_schema();
        let (sort_c0, sort_c1) = c0_c1_sort_exprs(&schema)?;

        for five_first in [true, false] {
            let rows = merged_c0_c1_top2(
                &schema,
                LexOrdering::from([sort_c0.clone(), sort_c1.clone()]),
                vec![sort_c0.clone()],
                five_first,
            )
            .await?;
            assert_eq!(rows, vec![(1, 0), (1, 1)], "five_first={five_first}");
        }

        Ok(())
    }

    /// A better partition must keep reading until it has enough rows, while a
    /// worse partition can stop once the shared prefix threshold passes it.
    #[tokio::test]
    async fn test_shared_filter_heterogeneous_prefix_across_batches() -> Result<()> {
        let schema = make_c0_c1_schema();
        let (sort_c0, sort_c1) = c0_c1_sort_exprs(&schema)?;
        let ordering = LexOrdering::from([sort_c0.clone(), sort_c1]);
        let filter = make_shared_topk_filter(2);
        let mut five = make_c0_c1_topk(
            0,
            Arc::clone(&schema),
            vec![sort_c0.clone()],
            ordering.clone(),
            Arc::clone(&filter),
        )?;
        let mut one = make_c0_c1_topk(
            1,
            Arc::clone(&schema),
            vec![sort_c0],
            ordering,
            Arc::clone(&filter),
        )?;

        five.insert_batch(make_c0_c1_batch(Arc::clone(&schema), &[(5, 0), (5, 1)])?)?;
        assert!(filter.read().shared_threshold.is_some());
        assert!(!five.finished);

        one.insert_batch(make_c0_c1_batch(Arc::clone(&schema), &[(1, 0)])?)?;
        assert!(!one.finished);
        assert_eq!(one.heap.inner.len(), 1);

        // The first batch must not stop this partition before its second row.
        one.insert_batch(make_c0_c1_batch(Arc::clone(&schema), &[(1, 1)])?)?;
        assert!(!one.finished);
        assert_eq!(one.heap.inner.len(), 2);

        // The better partition now has k rows, so the worse one may stop.
        five.insert_batch(make_c0_c1_batch(schema, &[(5, 2)])?)?;
        assert!(five.finished);
        assert_eq!(five.metrics.row_replacements.value(), 2);
        assert_eq!(collect_c0_c1_top2([five, one]).await?, vec![(1, 0), (1, 1)]);
        Ok(())
    }

    /// Tests that memory-based compaction triggers when a large batch
    /// has very few rows referenced by the top-k heap.
    #[tokio::test]
    async fn test_topk_memory_compaction() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));

        let sort_expr = PhysicalSortExpr {
            expr: col("a", schema.as_ref())?,
            options: SortOptions::default(),
        };

        let full_expr = LexOrdering::from([sort_expr.clone()]);
        let prefix = vec![sort_expr];

        let runtime = Arc::new(RuntimeEnv::default());
        let metrics = ExecutionPlanMetricsSet::new();

        let k = 5;
        let mut topk = TopK::try_new(
            0,
            Arc::clone(&schema),
            prefix,
            full_expr,
            k,
            8192,
            runtime,
            &metrics,
            Arc::new(RwLock::new(TopKDynamicFilters::new(Arc::new(
                DynamicFilterPhysicalExpr::new(vec![], lit(true)),
            )))),
        )?;

        // Insert a large batch (100,000 rows) with values 1..=100_000.
        // Only the smallest 5 values (1..=5) will end up in the heap.
        let large_values: Vec<i32> = (1..=100_000).collect();
        let array1: ArrayRef = Arc::new(Int32Array::from(large_values));
        let batch1 = RecordBatch::try_new(Arc::clone(&schema), vec![array1])?;
        topk.insert_batch(batch1)?;

        // After the first batch, store has 1 batch — compaction should
        // not trigger (guard: store.len() <= 1).
        assert_eq!(
            topk.heap.store.len(),
            1,
            "should have 1 batch before second insert"
        );

        // Insert a second batch whose values displace entries in the heap.
        // -1 and 0 are smaller than the current top-5 (1..=5), so they
        // produce 2 replacements. With replacements > 0, `insert_batch`
        // calls `insert_batch_entry` (briefly making store.len() == 2)
        // and then `maybe_compact`, which should collapse it back to 1.
        let array2: ArrayRef = Arc::new(Int32Array::from(vec![-1, 0]));
        let batch2 = RecordBatch::try_new(Arc::clone(&schema), vec![array2])?;
        let replacements_before = topk.metrics.row_replacements.value();
        topk.insert_batch(batch2)?;

        // Sanity check: batch2 was actually integrated. Without
        // replacements, `maybe_compact` is never called and the
        // store-length assertion below would pass vacuously.
        assert!(
            topk.metrics.row_replacements.value() > replacements_before,
            "batch2 must produce replacements so compaction is exercised"
        );

        // The compacted-estimate guard is `total_rows <= num_rows * 2`,
        // i.e. 100_002 <= 10, which is false, so compaction fires and
        // collapses the two stored batches back into one.
        assert_eq!(
            topk.heap.store.len(),
            1,
            "store should be compacted to 1 batch"
        );

        // Verify the emitted results are correct (top 5 ascending).
        let results: Vec<_> = topk.emit()?.try_collect().await?;
        assert_batches_eq!(
            &[
                "+----+", "| a  |", "+----+", "| -1 |", "| 0  |", "| 1  |", "| 2  |",
                "| 3  |", "+----+",
            ],
            &results
        );

        Ok(())
    }

    /// Negative path: when stored rows are close to the heap size,
    /// compaction must NOT fire even with multiple batches present,
    /// because the savings would be marginal
    /// (guard: `total_rows <= num_rows * 2`).
    ///
    /// Uses a bit-packed `BooleanArray` so that future changes to the
    /// compaction heuristic that reintroduce a per-byte estimate
    /// (where integer truncation could misbehave on sub-byte types)
    /// are caught here.
    #[tokio::test]
    async fn test_topk_memory_compaction_skipped_when_marginal() -> Result<()> {
        let schema =
            Arc::new(Schema::new(vec![Field::new("a", DataType::Boolean, false)]));

        let sort_expr = PhysicalSortExpr {
            expr: col("a", schema.as_ref())?,
            options: SortOptions::default(),
        };
        let full_expr = LexOrdering::from([sort_expr.clone()]);
        let prefix = vec![sort_expr];

        let runtime = Arc::new(RuntimeEnv::default());
        let metrics = ExecutionPlanMetricsSet::new();

        let k = 10;
        let mut topk = TopK::try_new(
            0,
            Arc::clone(&schema),
            prefix,
            full_expr,
            k,
            8192,
            runtime,
            &metrics,
            Arc::new(RwLock::new(TopKDynamicFilters::new(Arc::new(
                DynamicFilterPhysicalExpr::new(vec![], lit(true)),
            )))),
        )?;

        // Two small batches; every row from both batches ends up referenced
        // by the heap, so total_rows == num_rows == 10.
        let batch1 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(BooleanArray::from(vec![false, false, true, true, true]))
                    as ArrayRef,
            ],
        )?;
        topk.insert_batch(batch1)?;

        let batch2 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(BooleanArray::from(vec![false, false, false, true, true]))
                    as ArrayRef,
            ],
        )?;
        topk.insert_batch(batch2)?;

        // Guard `total_rows <= num_rows * 2` should hold (10 <= 20),
        // so compaction is skipped and BOTH batches remain in the store.
        assert_eq!(
            topk.heap.store.len(),
            2,
            "store must keep 2 batches when savings would be marginal"
        );
        assert_eq!(topk.heap.inner.len(), 10, "heap should hold all 10 rows");

        // Output is still correct (5 falses then 5 trues ascending).
        let results: Vec<_> = topk.emit()?.try_collect().await?;
        assert_batches_eq!(
            &[
                "+-------+",
                "| a     |",
                "+-------+",
                "| false |",
                "| false |",
                "| false |",
                "| false |",
                "| false |",
                "| true  |",
                "| true  |",
                "| true  |",
                "| true  |",
                "| true  |",
                "+-------+",
            ],
            &results
        );

        Ok(())
    }

    /// Builds a `(pk Int32, val Int32)` schema and a `PartitionedTopK`
    /// partitioned by `pk` with order `val ASC`. Helper for the
    /// `PartitionedTopK` tests below.
    fn build_partitioned_topk(k: usize) -> Result<(Arc<Schema>, PartitionedTopK)> {
        build_partitioned_topk_with_opts(k, SortOptions::default(), false)
    }

    /// Variant of [`build_partitioned_topk`] that lets the test pick the
    /// `val` column's `SortOptions` (direction, null ordering) and
    /// nullability. Used by tests that exercise the shared encoder
    /// across `ASC`/`DESC` and `NULLS FIRST/LAST` paths.
    fn build_partitioned_topk_with_opts(
        k: usize,
        val_sort_options: SortOptions,
        val_nullable: bool,
    ) -> Result<(Arc<Schema>, PartitionedTopK)> {
        build_pk_val_state(
            PartitionedTopK::try_new,
            k,
            val_sort_options,
            val_nullable,
            &Arc::new(RuntimeEnv::default()),
            None,
        )
    }

    /// Variant of [`build_partitioned_topk`] that runs against a caller-supplied
    /// [`RuntimeEnv`], so a test can bound the memory pool.
    fn build_partitioned_topk_with_runtime(
        k: usize,
        runtime: &Arc<RuntimeEnv>,
    ) -> Result<(Arc<Schema>, PartitionedTopK)> {
        build_pk_val_state(
            PartitionedTopK::try_new,
            k,
            SortOptions::default(),
            false,
            runtime,
            None,
        )
    }

    /// The signature all three policies' `try_new` share, so one builder can
    /// construct any of them.
    type StateCtor<T> = fn(
        usize,
        &SchemaRef,
        Vec<Arc<dyn PhysicalExpr>>,
        Vec<SortField>,
        LexOrdering,
        usize,
        usize,
        &Arc<RuntimeEnv>,
        &ExecutionPlanMetricsSet,
        Option<SchemaRef>,
    ) -> Result<T>;

    /// Builds a `(pk Int32, val Int32)` schema and a state built by `ctor`,
    /// partitioned by `pk ASC` and ordered by `val` under `val_sort_options`,
    /// with batch size 8. With a `ranking_field` the state appends it, as the
    /// exec would. Shared by every policy's builders.
    fn build_pk_val_state<T>(
        ctor: StateCtor<T>,
        k: usize,
        val_sort_options: SortOptions,
        val_nullable: bool,
        runtime: &Arc<RuntimeEnv>,
        ranking_field: Option<FieldRef>,
    ) -> Result<(Arc<Schema>, T)> {
        let schema = pk_val_schema(val_nullable);

        let pk_expr: Arc<dyn PhysicalExpr> = col("pk", schema.as_ref())?;
        let pk_sort_expr = PhysicalSortExpr {
            expr: Arc::clone(&pk_expr),
            options: SortOptions::default(),
        };
        let val_sort_expr = PhysicalSortExpr {
            expr: col("val", schema.as_ref())?,
            options: val_sort_options,
        };

        let ranked_schema = ranking_field
            .map(|field| partitioned_topk_output_schema(&schema, Some(&field)));
        let state = ctor(
            0,
            &schema,
            vec![pk_expr],
            build_sort_fields(&[pk_sort_expr], &schema)?,
            LexOrdering::from([val_sort_expr]),
            k,
            8, // batch_size
            runtime,
            &ExecutionPlanMetricsSet::new(),
            ranked_schema,
        )?;
        Ok((schema, state))
    }

    /// A state built by `ctor` with [`build_pk_val_state`]'s defaults that
    /// emits `ranking_field`.
    fn build_emitting<T>(
        ctor: StateCtor<T>,
        k: usize,
        ranking_field: FieldRef,
    ) -> Result<(Arc<Schema>, T)> {
        build_pk_val_state(
            ctor,
            k,
            SortOptions::default(),
            false,
            &Arc::new(RuntimeEnv::default()),
            Some(ranking_field),
        )
    }

    /// Partition-key nullability is a distinct concern from ORDER BY
    /// nullability: the key layer decides whether NULL keys collapse
    /// into one partition, and emit-time ordering decides where that
    /// partition lands relative to the non-NULL ones.
    fn build_partitioned_topk_nullable_pk(
        k: usize,
        pk_sort_options: SortOptions,
    ) -> Result<(Arc<Schema>, PartitionedTopK)> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("pk", DataType::Int32, true),
            Field::new("val", DataType::Int32, false),
        ]));

        let pk_expr: Arc<dyn PhysicalExpr> = col("pk", schema.as_ref())?;
        let partition_ordering = [PhysicalSortExpr {
            expr: Arc::clone(&pk_expr),
            options: pk_sort_options,
        }];
        let order_expr = LexOrdering::from([PhysicalSortExpr {
            expr: col("val", schema.as_ref())?,
            options: SortOptions::default(),
        }]);

        let state = PartitionedTopK::try_new(
            0,
            &schema,
            vec![pk_expr],
            build_sort_fields(&partition_ordering, &schema)?,
            order_expr,
            k,
            8, // batch_size
            &Arc::new(RuntimeEnv::default()),
            &ExecutionPlanMetricsSet::new(),
            None,
        )?;
        Ok((schema, state))
    }

    fn nullable_pk_batch(
        schema: &Arc<Schema>,
        pks: Vec<Option<i32>>,
        vals: Vec<i32>,
    ) -> Result<RecordBatch> {
        Ok(RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                Arc::new(Int32Array::from(pks)),
                Arc::new(Int32Array::from(vals)),
            ],
        )?)
    }

    /// A NULL partition key is a partition like any other: every NULL-keyed
    /// row belongs to the *same* partition, and that partition gets its own
    /// K-row heap. With `NULLS LAST` on the partition key it emits after
    /// every non-NULL partition.
    #[tokio::test]
    async fn test_partitioned_topk_null_partition_key_nulls_last() -> Result<()> {
        let (schema, mut state) = build_partitioned_topk_nullable_pk(
            2,
            SortOptions {
                descending: false,
                nulls_first: false,
            },
        )?;

        // pk=NULL vals: 9, 3, 5 → top-2 ASC = [3, 5]   (one partition, not three)
        // pk=1    vals: 4, 2    → top-2      = [2, 4]
        // pk=2    vals: 8       → top-2      = [8]
        let batch = nullable_pk_batch(
            &schema,
            vec![None, Some(1), None, Some(2), None, Some(1)],
            vec![9, 4, 3, 8, 5, 2],
        )?;
        state.insert_batch(&batch)?;

        let results: Vec<_> = state.emit()?.try_collect().await?;
        assert_batches_eq!(
            &[
                "+----+-----+",
                "| pk | val |",
                "+----+-----+",
                "| 1  | 2   |",
                "| 1  | 4   |",
                "| 2  | 8   |",
                "|    | 3   |",
                "|    | 5   |",
                "+----+-----+",
            ],
            &results
        );
        Ok(())
    }

    /// Companion to [`test_partitioned_topk_null_partition_key_nulls_last`]
    /// with `NULLS FIRST` on the partition key: the same NULL partition must
    /// now emit *before* every non-NULL one. Also splits the NULL key across
    /// two batches to prove it interns to a stable group.
    #[tokio::test]
    async fn test_partitioned_topk_null_partition_key_nulls_first() -> Result<()> {
        let (schema, mut state) = build_partitioned_topk_nullable_pk(
            2,
            SortOptions {
                descending: false,
                nulls_first: true,
            },
        )?;

        // First batch sees pk=1 before any NULL, so the NULL partition is
        // interned second — emit must still place it first.
        state.insert_batch(&nullable_pk_batch(
            &schema,
            vec![Some(1), None, Some(1)],
            vec![4, 9, 2],
        )?)?;
        // Second batch must land in the *same* NULL partition and evict 9.
        state.insert_batch(&nullable_pk_batch(
            &schema,
            vec![None, None, Some(2)],
            vec![3, 5, 8],
        )?)?;

        let results: Vec<_> = state.emit()?.try_collect().await?;
        assert_batches_eq!(
            &[
                "+----+-----+",
                "| pk | val |",
                "+----+-----+",
                "|    | 3   |",
                "|    | 5   |",
                "| 1  | 2   |",
                "| 1  | 4   |",
                "| 2  | 8   |",
                "+----+-----+",
            ],
            &results
        );
        Ok(())
    }

    /// A `DESC` partition key must emit partitions in descending key order.
    /// Group indices are assigned in first-seen order, so this pins the
    /// partition key's `SortOptions` really being folded into the encoding
    /// the emit-time sort reads, rather than defaulting to ascending.
    #[tokio::test]
    async fn test_partitioned_topk_desc_partition_key_ordering() -> Result<()> {
        let (schema, mut state) = build_partitioned_topk_nullable_pk(
            1,
            SortOptions {
                descending: true,
                nulls_first: false,
            },
        )?;

        let batch = nullable_pk_batch(
            &schema,
            vec![Some(1), Some(3), Some(2), Some(3)],
            vec![10, 30, 20, 31],
        )?;
        state.insert_batch(&batch)?;

        let results: Vec<_> = state.emit()?.try_collect().await?;
        assert_batches_eq!(
            &[
                "+----+-----+",
                "| pk | val |",
                "+----+-----+",
                "| 3  | 30  |",
                "| 2  | 20  |",
                "| 1  | 10  |",
                "+----+-----+",
            ],
            &results
        );
        Ok(())
    }

    /// A multi-column partition key is encoded as one concatenated byte
    /// string, so emit ordering becomes a lexicographic comparison of those
    /// bytes across both columns rather than of a single column's.
    #[tokio::test]
    async fn test_partitioned_topk_multi_column_partition_key() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("pk_a", DataType::Int32, false),
            Field::new("pk_b", DataType::Utf8, false),
            Field::new("val", DataType::Int32, false),
        ]));

        let pk_a: Arc<dyn PhysicalExpr> = col("pk_a", schema.as_ref())?;
        let pk_b: Arc<dyn PhysicalExpr> = col("pk_b", schema.as_ref())?;
        let partition_ordering = [
            PhysicalSortExpr {
                expr: Arc::clone(&pk_a),
                options: SortOptions::default(),
            },
            PhysicalSortExpr {
                expr: Arc::clone(&pk_b),
                options: SortOptions::default(),
            },
        ];
        let order_expr = LexOrdering::from([PhysicalSortExpr {
            expr: col("val", schema.as_ref())?,
            options: SortOptions::default(),
        }]);

        let mut state = PartitionedTopK::try_new(
            0,
            &schema,
            vec![pk_a, pk_b],
            build_sort_fields(&partition_ordering, &schema)?,
            order_expr,
            1,
            8,
            &Arc::new(RuntimeEnv::default()),
            &ExecutionPlanMetricsSet::new(),
            None,
        )?;

        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(vec![2, 1, 2, 1, 1])),
                Arc::new(StringArray::from(vec!["b", "b", "a", "a", "a"])),
                Arc::new(Int32Array::from(vec![20, 15, 25, 11, 10])),
            ],
        )?;
        state.insert_batch(&batch)?;

        let results: Vec<_> = state.emit()?.try_collect().await?;
        assert_batches_eq!(
            &[
                "+------+------+-----+",
                "| pk_a | pk_b | val |",
                "+------+------+-----+",
                "| 1    | a    | 10  |",
                "| 1    | b    | 15  |",
                "| 2    | a    | 25  |",
                "| 2    | b    | 20  |",
                "+------+------+-----+",
            ],
            &results
        );
        Ok(())
    }

    /// `PartitionedTopK` must run under a memory pool sized from `K` and the
    /// partition count, not from the input.
    ///
    /// Retained rows reference batches in the shared store, so what stays
    /// pinned is data-dependent in a way that `K` alone does not bound — this
    /// is the test that holds it down. A store entry keeps only the rows that
    /// batch contributed and is freed when its last row is evicted, so pinning
    /// converges instead of tracking the input; feeding 16 fully-admitted
    /// batches and asserting the total stays flat is what pins that.
    ///
    /// Sibling of `test_partitioned_topk_rank_runs_under_bounded_memory_pool`
    /// for the `ROW_NUMBER` path, which had no bounded-pool coverage.
    #[tokio::test]
    async fn test_partitioned_topk_runs_under_bounded_memory_pool() -> Result<()> {
        const P: i32 = 256;
        const ROWS_PER_PARTITION: i32 = 32;
        const ROWS: i32 = P * ROWS_PER_PARTITION;
        const BATCHES: i32 = 16;
        const K: usize = 2;

        let schema = pk_val_schema(false);
        let pks: Vec<i32> = (0..ROWS).map(|i| i % P).collect();
        // Batch b's values all beat batch b-1's, so every row of every batch is
        // admitted and every admission evicts. That is the maximum churn this
        // design can be put under -- a gather of the whole batch 16 times over,
        // every one of which must be handed back to the allocator as the next
        // batch supersedes it -- and it is the case where pinning that tracked
        // the input rather than converging would be obvious.
        let vals = |b: i32| -> Vec<i32> {
            (0..ROWS)
                .map(|i| (BATCHES - b) * ROWS_PER_PARTITION + i / P)
                .collect()
        };

        // Derived from the data so no byte constant here goes stale. The
        // operator needs a little over 4x the batch, most of it the two
        // row-encoding scratch buffers (partition key, ORDER BY key) sized to
        // hold a whole batch plus the one gathered batch the store pins; 4x
        // fails, so this bound is tight rather than slack. Charging a whole
        // batch per partition, as a per-partition store would, needs ~P = 256x.
        let batch_bytes =
            get_record_batch_memory_size(&pk_val_batch(&schema, pks.clone(), vals(0))?);
        let limit = 5 * batch_bytes;
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(limit)))
            .build_arc()?;

        let (schema, mut state) = build_partitioned_topk_with_runtime(K, &runtime)?;

        let mut after_first = 0;
        for b in 0..BATCHES {
            let batch = pk_val_batch(&schema, pks.clone(), vals(b))?;
            state.insert_batch(&batch).map_err(|e| {
                exec_datafusion_err!(
                    "batch {b} of {BATCHES} failed under a {limit}-byte pool: {e}"
                )
            })?;
            if b == 0 {
                after_first = state.size();
            }
        }

        // Flat, not merely under the limit. Every batch was fully admitted, so
        // a store that failed to release a superseded entry would grow linearly
        // in the batch count here; the 2x slack absorbs hash-map and buffer
        // capacity growth but not a batch's worth of pinned rows.
        assert!(
            state.size() <= after_first * 2,
            "retention grew from {after_first} to {} bytes across {BATCHES} \
             batches; it tracks the input rather than K per partition",
            state.size()
        );

        // A pool that was never pressed proves nothing, so pin down the output:
        // K rows per partition, drawn from the last batch, whose values are the
        // smallest seen.
        let expected: Vec<(i32, i32)> = (0..P)
            .flat_map(|pk| [(pk, ROWS_PER_PARTITION), (pk, ROWS_PER_PARTITION + 1)])
            .collect();
        assert_eq!(pk_val_rows(state.emit()?).await?, expected);
        Ok(())
    }

    /// The bytes `emit` leaves pinned must stay accounted for until the stream
    /// is dropped.
    ///
    /// Retained rows reference batches in the shared store, so those batches are
    /// still held after `emit` returns, for as long as the stream lives. An
    /// `emit` that dropped its reservation instead would report zero while
    /// holding all of it — the one direction of accounting error that lets a
    /// pool overcommit. Asserting both sides catches the opposite mistake too:
    /// carrying the reservation but never releasing it.
    #[tokio::test]
    async fn test_partitioned_topk_emit_keeps_pinned_bytes_reserved() -> Result<()> {
        use datafusion_execution::memory_pool::MemoryPool;

        let pool = Arc::new(GreedyMemoryPool::new(16 * 1024 * 1024));
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::clone(&pool) as Arc<dyn MemoryPool>)
            .build_arc()?;

        let (schema, mut state) = build_partitioned_topk_with_runtime(2, &runtime)?;
        let pks: Vec<i32> = (0..64).map(|i| i % 8).collect();
        let vals: Vec<i32> = (0..64).collect();
        state.insert_batch(&pk_val_batch(&schema, pks, vals)?)?;
        assert!(pool.reserved() > 0, "insert_batch must reserve");

        let stream = state.emit()?;
        assert!(
            pool.reserved() > 0,
            "emit released its reservation while the store's batches are still \
             pinned by the stream it returned"
        );

        // Consumes the stream, so it is dropped by the time this returns.
        let results: Vec<RecordBatch> = stream.try_collect().await?;
        assert_eq!(
            pool.reserved(),
            0,
            "the reservation must be released once the stream is dropped"
        );

        let rows: usize = results.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, 16, "K = 2 for each of 8 partitions");
        Ok(())
    }

    /// `DENSE_RANK` drains its partitions as the stream is polled, so each
    /// partition's key and groups leave the reservation once its rows are out:
    /// it shrinks before the last chunk and never grows. By the last chunk it
    /// has released exactly the `index_bytes + state_bytes` reserved for every
    /// partition but the last, whose rows are pulled but which is only seen to
    /// end on the next poll; that poll ends the stream and releases the rest.
    #[tokio::test]
    async fn test_partitioned_topk_dense_rank_emit_releases_drained_state() -> Result<()>
    {
        use datafusion_execution::memory_pool::MemoryPool;

        let pool = Arc::new(GreedyMemoryPool::new(16 * 1024 * 1024));
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::clone(&pool) as Arc<dyn MemoryPool>)
            .build_arc()?;
        let (schema, mut state) =
            build_partitioned_topk_dense_rank_with_runtime(3, &runtime)?;
        // 8 partitions, each 6 values twice: K = 3 keeps 3 groups of 2 tied rows
        // per partition, 48 rows in 6 chunks of 8, so partitions finish
        // mid-stream.
        let (mut pks, mut vals) = (vec![], vec![]);
        for p in 0..8 {
            for v in (0..6).chain(0..6) {
                pks.push(p);
                vals.push(v);
            }
        }
        state.insert_batch(&pk_val_batch(&schema, pks, vals)?)?;
        let releasable = state.core.state_bytes + state.core.index_bytes;
        let (last_pk, last) = state
            .core
            .partitions
            .iter()
            .max_by_key(|(pk, _)| *pk)
            .unwrap();
        let last_share = last_pk.len() + dense_rank_partition_bytes(last);
        assert!(releasable > last_share);

        let mut stream = state.emit()?;
        let at_emit = pool.reserved();
        let (mut prev, mut rows, mut shrank_mid_stream) = (at_emit, 0, false);
        while let Some(batch) = stream.try_next().await? {
            rows += batch.num_rows();
            let now = pool.reserved();
            assert!(now <= prev, "the reservation grew from {prev} to {now}");
            shrank_mid_stream |= now < prev && rows < 48;
            prev = now;
        }
        assert_eq!(rows, 48);
        assert!(
            shrank_mid_stream,
            "a partition drained before the last chunk must be released then"
        );
        assert_eq!(at_emit - prev, releasable - last_share);
        assert_eq!(pool.reserved(), 0, "the stream ended, so nothing is held");
        Ok(())
    }

    /// `PartitionedTopKRank` must not charge (or pin) a whole input batch
    /// once per partition key that batch touches.
    ///
    /// Regression: the heap used to be handed `batch.clone()` — the full
    /// input batch — rather than a gather of just that partition's rows,
    /// so a batch spanning P partitions was counted P times over. With 500
    /// partitions in one batch that reported ~516x the batch size.
    ///
    /// Measured against the input batch's own size rather than against the
    /// `ROW_NUMBER` state on the same input: the two operators hold their
    /// retained rows differently, so a ratio between them tracks changes to
    /// either one and this test is about `RANK` alone.
    #[tokio::test]
    async fn test_partitioned_topk_rank_size_is_not_per_partition_batch() -> Result<()> {
        // The over-count factor was exactly the number of partitions sharing
        // a batch, so P is what makes the bug visible at all.
        const P: i32 = 500;
        // 8 rows per partition: enough for every partition's k=2 heap to fill
        // and then evict, so the heaps hold real state rather than sitting
        // half-empty in the fill phase.
        const ROWS: i32 = 4000;

        // Distinct values throughout: no ties, so RANK retains exactly K per
        // partition and nothing is held by the tie list. k=2 is the smallest k
        // with a distinct fill phase before eviction begins.
        let pks: Vec<i32> = (0..ROWS).map(|i| i % P).collect();
        let vals: Vec<i32> = (0..ROWS).map(|i| i / P).collect();

        let (schema, mut rk) = build_partitioned_topk_rank(2)?;
        let batch = pk_val_batch(&schema, pks, vals)?;
        let batch_size = get_record_batch_memory_size(&batch);
        rk.insert_batch(&batch)?;
        let rk_size = rk.size();

        // Just under 19x the input batch measured here, against ~516x for the bug:
        // the per-partition scratch buffers and heap headers at P=500 dominate
        // what is retained, which is why the correct figure is a double-digit
        // multiple at all. A 100x bar sits ~5x clear of both, so it neither
        // flakes when the size calculation is legitimately adjusted nor misses a
        // reintroduced per-partition batch charge.
        assert!(
            rk_size <= batch_size * 100,
            "RANK reported {rk_size} bytes holding K=2 rows from each of {P} \
             partitions of a {batch_size}-byte batch; a per-partition batch \
             charge has crept back in"
        );
        Ok(())
    }

    /// A boundary tie must retain only the tied rows, not the batch they
    /// arrived in.
    ///
    /// Regression: `TieEntry` used to hold the source `RecordBatch` plus
    /// indices, so one tied row pinned — and was charged for — a whole
    /// input batch, for as long as the boundary held. Across a stream of
    /// batches that made retained memory grow with the *input* size rather
    /// than with `K + ties`.
    #[tokio::test]
    async fn test_partitioned_topk_rank_ties_do_not_pin_input_batches() -> Result<()> {
        // k=1 makes every retained row after the very first one a boundary
        // tie, which is the state under test.
        let (schema, mut rk) = build_partitioned_topk_rank(1)?;

        // Each batch carries exactly one row tied at the boundary and 999
        // rows that are strictly worse and must be dropped. The 1000:1 ratio
        // is the point: holding the tied row costs a few bytes, holding the
        // batch it arrived in costs ~8 KB, so the two outcomes cannot be
        // confused.
        let mut vals = vec![100; 1000];
        vals[0] = 7;
        let batch = pk_val_batch(&schema, vec![1; 1000], vals)?;

        rk.insert_batch(&batch)?;
        let after_first = rk.size();
        for _ in 0..7 {
            rk.insert_batch(&batch)?;
        }
        let after_eight = rk.size();

        // Seven more batches retain seven more single rows. Correct growth is
        // ~8 bytes per batch (~56 total, just the tie-list slots); the bug grew
        // by a whole ~8 KB batch each time (~56 KB total). A 2000-byte bar sits
        // between the two with more than an order of magnitude of clearance on
        // each side.
        let growth = after_eight - after_first;
        assert!(
            growth < 2000,
            "tie list grew {growth} bytes over 7 batches that contributed \
             1 row each; it is holding the source batches"
        );
        Ok(())
    }

    /// The reservation must clear a *bounded* memory pool, not merely
    /// report a plausible `size()`.
    ///
    /// The two tests above check what `size()` computes; this one checks
    /// how that number is actually spent — `try_resize` against a real
    /// pool, which is what returned `ResourcesExhausted` to the user.
    ///
    /// No byte constant is asserted. The limit is derived from the input
    /// at run time, because the property under test is a ratio: retention
    /// must be a small multiple of *one* input batch no matter how many
    /// batches stream through, where whole-batch retention was
    /// (partitions x batch) and needed ~P times as much. Only the ratio
    /// has to hold as the size accounting is legitimately adjusted.
    #[tokio::test]
    async fn test_partitioned_topk_rank_runs_under_bounded_memory_pool() -> Result<()> {
        // P is the whole point: the old code pinned and charged one copy of
        // each batch per partition that batch touched, so it needed ~P x the
        // batch where the fix needs a constant multiple of it.
        const P: i32 = 256;
        const ROWS_PER_PARTITION: i32 = 32;
        const ROWS: i32 = P * ROWS_PER_PARTITION;
        const BATCHES: i32 = 16;
        const K: usize = 2;

        let schema = pk_val_schema(false);
        let pks: Vec<i32> = (0..ROWS).map(|i| i % P).collect();
        // Batch b's values all beat batch b-1's, so every batch is admitted
        // by every partition and the batch it displaces must be released —
        // the case that separates "charged once per batch" from "charged
        // once per partition per batch". Within a batch a partition's
        // values are distinct, so nothing ties at the boundary and each
        // partition keeps exactly K rows throughout.
        let vals = |b: i32| -> Vec<i32> {
            (0..ROWS)
                .map(|i| (BATCHES - b) * ROWS_PER_PARTITION + i / P)
                .collect()
        };

        // A budget of 32 batches, derived from the data so no byte constant
        // here goes stale. The operator legitimately holds ~8x the batch
        // (row-encoding scratch for one batch, plus per-partition heap and
        // map overhead), so this clears it ~4x over; the old whole-batch
        // retention needed ~P = 256x the batch, which is 8x past the limit.
        let batch_bytes =
            get_record_batch_memory_size(&pk_val_batch(&schema, pks.clone(), vals(0))?);
        let limit = 32 * batch_bytes;
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(limit)))
            .build_arc()?;

        let (schema, mut rk) = build_partitioned_topk_rank_with_runtime(K, &runtime)?;

        let mut after_first = 0;
        for b in 0..BATCHES {
            let batch = pk_val_batch(&schema, pks.clone(), vals(b))?;
            rk.insert_batch(&batch).map_err(|e| {
                exec_datafusion_err!(
                    "batch {b} of {BATCHES} failed under a {limit}-byte pool: {e}"
                )
            })?;
            if b == 0 {
                after_first = rk.size();
            }
        }

        // Flat, not merely under the limit: the last 15 batches must not
        // have added retention (in practice this is exactly equal). The 2x
        // slack absorbs map and tie-list capacity growth, but not a batch's
        // worth of pinned rows.
        assert!(
            rk.size() <= after_first * 2,
            "retention grew from {after_first} to {} bytes across {BATCHES} \
             batches; it tracks the input rather than a bounded window of it",
            rk.size()
        );

        // A pool that was never pressed proves nothing, so pin down what the
        // operator produced: K rows per partition, drawn from the last batch,
        // whose values are the smallest seen.
        let expected: Vec<(i32, i32)> = (0..P)
            .flat_map(|pk| [(pk, ROWS_PER_PARTITION), (pk, ROWS_PER_PARTITION + 1)])
            .collect();
        assert_eq!(sorted_pk_val(rk.emit()?).await?, expected);
        Ok(())
    }

    /// One deterministic pseudo-random input shape for the differential
    /// tests below: a `k`, and the `(pks, vals)` batches to feed in.
    ///
    /// Shapes are deliberately tiny. These bugs live in how ties, partitions
    /// and batch boundaries interleave, not in volume, so many small shapes
    /// cover far more of that space than a few large ones — and they keep the
    /// O(n^2) brute-force reference cheap.
    struct DiffShape {
        seed: u64,
        k: usize,
        n_partitions: i32,
        n_values: i32,
        batches: Vec<(Vec<i32>, Vec<i32>)>,
    }

    impl std::fmt::Display for DiffShape {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(
                f,
                "seed={} k={} partitions={} values={} batches={}",
                self.seed,
                self.k,
                self.n_partitions,
                self.n_values,
                self.batches.len()
            )
        }
    }

    impl DiffShape {
        /// `max_values` caps the ORDER BY value domain. Keep it near `k` so
        /// rows tie above, at, and below the boundary frequently rather than
        /// by chance; raise it for an operator that bounds *distinct* values
        /// and so needs more than `k` of them before it will evict anything.
        fn new(seed: u64, max_values: i32) -> Self {
            use rand::rngs::StdRng;
            use rand::{Rng, SeedableRng};

            let mut rng = StdRng::seed_from_u64(seed);
            let k = rng.random_range(1..5usize);
            let n_partitions = rng.random_range(1..4i32);
            let n_values = rng.random_range(1..max_values);
            let n_batches = rng.random_range(1..5usize);

            let batches = (0..n_batches)
                .map(|_| {
                    let rows = rng.random_range(1..12usize);
                    let pks = (0..rows)
                        .map(|_| rng.random_range(0..n_partitions))
                        .collect();
                    let vals = (0..rows).map(|_| rng.random_range(0..n_values)).collect();
                    (pks, vals)
                })
                .collect();

            Self {
                seed,
                k,
                n_partitions,
                n_values,
                batches,
            }
        }

        /// Every `(pk, val)` fed in, across all batches.
        fn all_rows(&self) -> Vec<(i32, i32)> {
            self.batches
                .iter()
                .flat_map(|(pks, vals)| pks.iter().copied().zip(vals.iter().copied()))
                .collect()
        }

        /// Brute-force reference for `ROW_NUMBER`: per partition, the `k`
        /// smallest values by the ORDER BY key.
        ///
        /// Deliberately not expressed through [`Self::expected`]. That ranks a
        /// row by how many rows precede it, so with `k = 2` and values
        /// `[5, 5, 5]` every row ranks 1 and a `<= k` filter keeps all three —
        /// `RANK` semantics, not `ROW_NUMBER`, which keeps exactly two.
        ///
        /// Comparing `(pk, val)` pairs makes *which* of a tied group is kept
        /// unobservable, so this reference stays deterministic despite
        /// `DiffShape` generating ties on purpose.
        ///
        /// Built in emit order rather than sorted at the end: the `BTreeMap`
        /// walks partitions ascending and each partition's values are sorted
        /// ascending, which is exactly `(partition_key, order_key)` for the
        /// ASC/ASC sort options `build_partitioned_topk` uses. That makes this
        /// usable with [`pk_val_rows`], so the differential test checks the
        /// emitted order and not just the set.
        fn expected_row_number(&self) -> Vec<(i32, i32)> {
            let mut by_pk: std::collections::BTreeMap<i32, Vec<i32>> =
                std::collections::BTreeMap::new();
            for (pk, val) in self.all_rows() {
                by_pk.entry(pk).or_default().push(val);
            }
            let mut kept: Vec<(i32, i32)> = Vec::new();
            for (pk, mut vals) in by_pk {
                vals.sort_unstable();
                kept.extend(vals.into_iter().take(self.k).map(|v| (pk, v)));
            }
            kept
        }

        /// Brute-force reference: the sorted rows a `<= k` filter keeps, given
        /// `rank_of(all_rows, pk, val)` for the ranking function under test.
        fn expected(
            &self,
            rank_of: impl Fn(&[(i32, i32)], i32, i32) -> usize,
        ) -> Vec<(i32, i32)> {
            let all = self.all_rows();
            let mut kept: Vec<(i32, i32)> = all
                .iter()
                .copied()
                .filter(|&(pk, val)| rank_of(&all, pk, val) <= self.k)
                .collect();
            kept.sort_unstable();
            kept
        }
    }

    /// Drain an operator's output into `(pk, val)` pairs **in emit order**.
    ///
    /// Preferred over [`sorted_pk_val`] wherever the expected rows can be
    /// written in `(partition_key, order_key)` order, because emitting them in
    /// the wrong order is a real failure this then catches. Sorting here would
    /// hide it: a reversed `emit` passes a sorted comparison on every shape.
    async fn pk_val_rows(stream: SendableRecordBatchStream) -> Result<Vec<(i32, i32)>> {
        let batches: Vec<RecordBatch> = stream.try_collect().await?;
        let mut rows: Vec<(i32, i32)> = Vec::new();
        for b in &batches {
            let pk = b.column(0).as_primitive::<Int32Type>();
            let val = b.column(1).as_primitive::<Int32Type>();
            for i in 0..b.num_rows() {
                rows.push((pk.value(i), val.value(i)));
            }
        }
        Ok(rows)
    }

    /// [`pk_val_rows`] sorted, ready to compare against
    /// [`DiffShape::expected`].
    ///
    /// Asserts the rows arrived already in `(pk ASC, val ASC)` order before
    /// sorting them. That order is load-bearing rather than cosmetic — it is
    /// what `PartitionedTopKExec::compute_properties` advertises, and so what
    /// lets the window above it run `mode=Sorted` with no `SortExec` — and
    /// the content comparison this feeds would otherwise sort it away.
    async fn sorted_pk_val(stream: SendableRecordBatchStream) -> Result<Vec<(i32, i32)>> {
        let mut rows = pk_val_rows(stream).await?;
        assert!(
            rows.array_windows().all(|[a, b]| a <= b),
            "emitted rows are not in (pk, val) order: {rows:?}"
        );
        rows.sort_unstable();
        Ok(rows)
    }

    /// Randomized differential test for the plain `ROW_NUMBER` path.
    ///
    /// `PartitionedTopKRank` and `PartitionedTopKDenseRank` each had one of
    /// these; `ROW_NUMBER` did not, which left its retained-row storage
    /// without a randomized net.
    ///
    /// Compares in emit order, via [`pk_val_rows`] rather than
    /// [`sorted_pk_val`]: `(partition_key, order_key)` ordering is the
    /// operator's output contract, and a sorted comparison cannot see it —
    /// reversing both the partition sort and the within-partition order in
    /// `emit` leaves a sorted version of this test green on all 64 seeds.
    #[tokio::test]
    async fn test_partitioned_topk_matches_bruteforce() -> Result<()> {
        for seed in 0..64u64 {
            let shape = DiffShape::new(seed, 6);
            let (schema, mut state) = build_partitioned_topk(shape.k)?;
            for (pks, vals) in &shape.batches {
                state.insert_batch(&pk_val_batch(&schema, pks.clone(), vals.clone())?)?;
            }

            assert_eq!(
                pk_val_rows(state.emit()?).await?,
                shape.expected_row_number(),
                "{shape}"
            );
        }
        Ok(())
    }

    /// A row can be admitted and then superseded by a better row from the
    /// *same* batch, before that batch has been registered in the store.
    ///
    /// This is the case the use count has to get right: the superseded row's
    /// use is dropped on the in-flight count rather than through `unuse`, which
    /// would panic on an id the store has never seen. Every such row still ends
    /// up in the gather, so the surviving slot's row index has to account for
    /// admissions that no longer survive.
    ///
    /// Interleaving two partitions is what makes a slot pointing at the wrong
    /// gathered row visible: crossing them yields `(0, 2)` / `(1, 1)` instead
    /// of `(0, 1)` / `(1, 2)`, which a single-partition case could not tell
    /// apart from correct behaviour.
    #[tokio::test]
    async fn test_partitioned_topk_payload_survives_supersession() -> Result<()> {
        // pk 0 admits 9, then 3 supersedes it, then 1 supersedes that.
        // pk 1 admits 8, then 2 supersedes it.
        let (schema, mut state) = build_partitioned_topk(1)?;
        state.insert_batch(&pk_val_batch(
            &schema,
            vec![0, 1, 0, 1, 0],
            vec![9, 8, 3, 2, 1],
        )?)?;

        assert_eq!(pk_val_rows(state.emit()?).await?, vec![(0, 1), (1, 2)]);

        // With K = 2 a supersession replaces only the worst slot, so the
        // other retained row must keep pointing at its own gathered row.
        let (schema, mut state) = build_partitioned_topk(2)?;
        state.insert_batch(&pk_val_batch(&schema, vec![0, 0, 0], vec![4, 7, 5])?)?;

        assert_eq!(pk_val_rows(state.emit()?).await?, vec![(0, 4), (0, 5)]);
        Ok(())
    }

    /// The store must release a gathered batch the moment its last referencing
    /// slot is evicted, and must never register a batch nothing references.
    ///
    /// This is the property that makes pinning converge rather than track the
    /// input. The bounded-pool test above asserts the *consequence* (total size
    /// stays flat); this asserts the mechanism directly, because a leak that
    /// happened to be offset by a shrinking buffer elsewhere would satisfy a
    /// total-size bound while still holding batches forever.
    #[tokio::test]
    async fn test_partitioned_topk_store_releases_superseded_batches() -> Result<()> {
        const K: usize = 2;
        let (schema, mut state) = build_partitioned_topk(K)?;

        // Batch 0 fills the single partition's heap, so it is referenced and
        // must be pinned.
        state.insert_batch(&pk_val_batch(&schema, vec![0, 0], vec![50, 60])?)?;
        assert_eq!(state.core.store.len(), 1, "the batch every slot points at");
        let first_id = *state.core.store.batches.keys().next().expect("one entry");

        // Batch 1 is entirely worse, so nothing is admitted and nothing may be
        // registered — a store that registered unconditionally would grow here.
        state.insert_batch(&pk_val_batch(&schema, vec![0, 0], vec![70, 80])?)?;
        assert_eq!(
            state.core.store.len(),
            1,
            "a fully-rejected batch must not be registered"
        );

        // Batch 2 supersedes both retained rows, so batch 0 loses its last
        // reference and must be dropped as batch 2 takes its place.
        state.insert_batch(&pk_val_batch(&schema, vec![0, 0], vec![10, 20])?)?;
        assert_eq!(
            state.core.store.len(),
            1,
            "superseded batch 0 must be released, not accumulated"
        );
        assert!(
            !state.core.store.batches.contains_key(&first_id),
            "the released entry must be the superseded one"
        );

        // Partial supersession: one of the two retained rows is replaced, so
        // both the old and the new batch are legitimately referenced.
        state.insert_batch(&pk_val_batch(&schema, vec![0], vec![5])?)?;
        assert_eq!(
            state.core.store.len(),
            2,
            "a batch still holding one live row must stay pinned"
        );

        assert_eq!(pk_val_rows(state.emit()?).await?, vec![(0, 5), (0, 10)]);
        Ok(())
    }

    /// Pinned rows must stay proportional to the rows the heaps hold, even when
    /// releasing superseded batches alone cannot manage it.
    ///
    /// The sibling test above covers the easy shape: every batch supersedes the
    /// last one whole, so every entry's use count reaches zero and the store
    /// converges to one entry on its own. This is the shape where it does not.
    /// `val = |batch - partition|` makes batch `j` the owner of partition `j`'s
    /// winner, so all `B` entries keep exactly one live row and each stays
    /// resident holding every row it admitted. Releasing is powerless here —
    /// nothing is ever fully superseded — and without compaction the store
    /// pins `B(B+1)/2` rows (131,328 at `B = 512`, half the whole input) to
    /// retain `B`. That is the unbounded case: over-retention grows with `B`.
    #[tokio::test]
    async fn test_partitioned_topk_store_compacts_when_survivors_spread() -> Result<()> {
        const B: i32 = 512;

        let (schema, mut state) = build_partitioned_topk(1)?;
        for j in 0..B {
            let pks: Vec<i32> = (0..B).collect();
            let vals: Vec<i32> = (0..B).map(|p| (j - p).abs()).collect();
            state.insert_batch(&pk_val_batch(&schema, pks, vals)?)?;
        }

        // Every partition holds its K = 1 row, so the ratio's denominator is B.
        assert_eq!(state.core.live_slots, B as usize);
        let pinned: usize = state
            .core
            .store
            .batches
            .values()
            .map(|e| e.batch.num_rows())
            .sum();
        assert_eq!(
            pinned, state.core.store.total_rows,
            "store row count is exact"
        );
        // An invariant, not a measurement: compaction runs at the end of
        // every `insert_batch`, so on return the store either never tripped the
        // guard or was just rewritten down to `live_slots`. Expressed through
        // the constant so tuning it cannot leave this stale. Measured 977 here
        // against 131,328 unfixed, so the bar bites by two orders of magnitude
        // at this B and the gap widens with it.
        let bound = B as usize * STORE_COMPACTION_RATIO;
        assert!(
            pinned <= bound,
            "{pinned} rows pinned to retain {} — above the {bound}-row bound, so \
             retention tracks the input rather than the rows held",
            state.core.live_slots
        );

        // Compaction rewrote every slot's coordinates, so the rows it resolves
        // at emit are the check that it repointed them correctly: partition p's
        // single retained row is the one whose value is 0, contributed by batch
        // p — a slot left pointing at a pre-compaction coordinate would surface
        // some other partition's row here. Compared in emit order, so this also
        // covers the ordering of a compacted, multi-chunk emit; no other test
        // reaches that path at all.
        let expected: Vec<(i32, i32)> = (0..B).map(|pk| (pk, 0)).collect();
        assert_eq!(pk_val_rows(state.emit()?).await?, expected);
        Ok(())
    }

    /// A store holding a *single* entry must still be compacted when that entry
    /// is mostly dead rows.
    ///
    /// Regression: compaction used to bail on `store.len() <= 1`, on the
    /// reasoning that one entry cannot compact to anything smaller. It can. An
    /// entry holds every row *admitted* from its batch, and a row admitted and
    /// then superseded within that same pass stays in the gather with nothing
    /// pointing at it — so a single entry is bounded by the input batch, not by
    /// `live_slots`.
    ///
    /// Descending values in one batch is the worst case and not an exotic one:
    /// every row beats the current worst, so all of them are admitted and `K`
    /// survive. `store.len() == 1` is also the state right after every
    /// compaction and on the first batch, so the old guard was live for the
    /// whole of a single-batch query.
    #[tokio::test]
    async fn test_partitioned_topk_store_compacts_a_single_oversized_entry() -> Result<()>
    {
        const ROWS: i32 = 200;

        let (schema, mut state) = build_partitioned_topk(1)?;
        state.insert_batch(&pk_val_batch(
            &schema,
            vec![0; ROWS as usize],
            (0..ROWS).map(|i| ROWS - i).collect(),
        )?)?;

        assert_eq!(state.core.live_slots, 1, "K = 1 in a single partition");
        assert_eq!(
            state.core.store.len(),
            1,
            "one input batch, one gathered entry"
        );
        // The bound the ratio promises, which the old guard exempted this shape
        // from entirely: 200 rows stayed pinned to retain 1.
        assert!(
            state.core.store.total_rows <= state.core.live_slots * STORE_COMPACTION_RATIO,
            "{} rows pinned to retain {}; a single entry escaped compaction",
            state.core.store.total_rows,
            state.core.live_slots
        );

        // Compaction repointed the surviving slot, so emit still resolves it.
        assert_eq!(pk_val_rows(state.emit()?).await?, vec![(0, 1)]);
        Ok(())
    }

    /// Every invariant the shared store's bookkeeping rests on, checked against
    /// a full recount of the heaps.
    ///
    /// The running totals (`live_slots`, `store.total_rows`,
    /// `store.batches_size`, each entry's `uses`) are maintained incrementally
    /// precisely so that neither `size()` nor compaction's guard has to
    /// walk the partitions. Nothing else re-derives them, so a drift in any one
    /// is invisible: an over-counted `uses` leaks an entry forever, an
    /// under-counted one drops a batch rows still point at, and a wrong
    /// `live_slots` silently disables the pinning bound.
    fn assert_store_invariants(state: &PartitionedTopK, label: &str) {
        let slots: Vec<StoreRef> = state
            .core
            .partitions
            .values()
            .flat_map(PartitionHeap::store_rows)
            .collect();
        assert_store_matches_slots(
            &state.core.store,
            state.core.live_slots,
            &slots,
            label,
        );

        // 5. What the operator reported to the pool is what it computes now.
        assert_eq!(
            state.core.reservation.size(),
            state.size(),
            "{label}: the reservation does not match size()"
        );
    }

    /// Sections 1–4 of [`assert_store_invariants`], for any operator on the
    /// shared store: `slots` is every retained row's store coordinates, heap
    /// or tie.
    fn assert_store_matches_slots(
        store: &RecordBatchStore,
        live_slots: usize,
        slots: &[StoreRef],
        label: &str,
    ) {
        assert_store_refs_exact(store, live_slots, slots, label);

        // 4. The bound compaction exists to enforce. Without it, what stays
        //    pinned tracks the *input* rather than `partitions × K`.
        assert!(
            store.total_rows <= live_slots * STORE_COMPACTION_RATIO,
            "{label}: {} rows pinned to retain {live_slots}",
            store.total_rows
        );
    }

    /// Sections 1–3 of [`assert_store_matches_slots`]: every slot resolves and
    /// the store's counts are exact, whether or not it has compacted.
    fn assert_store_refs_exact(
        store: &RecordBatchStore,
        live_slots: usize,
        slots: &[StoreRef],
        label: &str,
    ) {
        // 1. `live_slots` is the number of slots actually held.
        assert_eq!(
            slots.len(),
            live_slots,
            "{label}: live_slots disagrees with the slots held"
        );

        // 2. Every slot points at a live entry and a row inside it, and each
        //    entry's `uses` is exactly the number of slots pointing into it.
        let mut refs: HashMap<u32, usize> = HashMap::new();
        for slot in slots {
            let entry = store.get(slot.batch_id).unwrap_or_else(|| {
                panic!(
                    "{label}: slot points at batch {} which the store does not hold",
                    slot.batch_id
                )
            });
            // Out of range, emit's interleave would read out of bounds (or
            // silently pick a different row).
            assert!(
                (slot.row as usize) < entry.batch.num_rows(),
                "{label}: slot row {} is outside entry {} ({} rows)",
                slot.row,
                slot.batch_id,
                entry.batch.num_rows()
            );
            *refs.entry(slot.batch_id).or_default() += 1;
        }
        assert_eq!(
            refs.len(),
            store.len(),
            "{label}: the store holds entries nothing points at"
        );
        for (id, entry) in &store.batches {
            let expected = refs.get(id).copied().unwrap_or(0);
            assert_eq!(
                entry.uses, expected,
                "{label}: entry {id} has uses={} but {expected} slots point at it",
                entry.uses
            );
        }

        // 3. The store's two running totals are exact, not estimates.
        let rows: usize = store.batches.values().map(|e| e.batch.num_rows()).sum();
        assert_eq!(rows, store.total_rows, "{label}: store.total_rows drifted");
        let mut counter = RecordBatchMemoryCounter::new();
        let bytes: usize = store
            .batches
            .values()
            .map(|e| counter.count_batch(&e.batch))
            .sum();
        assert_eq!(
            bytes, store.batches_size,
            "{label}: store.batches_size drifted"
        );
    }

    /// Feed shapes designed to break the store's bookkeeping, checking every
    /// invariant after every batch and the output against brute force at the
    /// end.
    ///
    /// The shapes matter more than the count. `K = 1` with one partition per
    /// batch is the sparse-survivor case that makes a live row pin a whole
    /// gathered entry; a descending run at `K = 1` admits every row and keeps
    /// one, so the gather is nearly all dead on arrival and the pre-assigned
    /// batch id churns down to `uses == 1`; an all-ties batch admits nothing
    /// after the first `k` rows, so `uses == 0` and the id must go back to the
    /// next batch unconsumed.
    #[tokio::test]
    async fn test_partitioned_topk_store_bookkeeping_holds_under_stress() -> Result<()> {
        use rand::rngs::StdRng;
        use rand::{Rng, SeedableRng};

        struct Case {
            name: &'static str,
            k: usize,
            partitions: i32,
            values: i32,
            batches: usize,
            rows: usize,
            /// Sort each batch's values descending, so every row is an
            /// admission that the next row supersedes.
            descending: bool,
            /// Give each batch a single partition, so survivors spread one per
            /// gathered entry.
            one_partition_per_batch: bool,
        }

        let cases = [
            Case {
                name: "k1_one_partition_per_batch",
                k: 1,
                partitions: 64,
                values: 1_000,
                batches: 64,
                rows: 16,
                descending: false,
                one_partition_per_batch: true,
            },
            Case {
                name: "k1_descending_runs",
                k: 1,
                partitions: 3,
                values: 1_000,
                batches: 20,
                rows: 50,
                descending: true,
                one_partition_per_batch: false,
            },
            Case {
                name: "all_ties_uses_zero",
                k: 2,
                partitions: 1,
                values: 1,
                batches: 20,
                rows: 30,
                descending: false,
                one_partition_per_batch: false,
            },
            Case {
                name: "k_exceeds_partition_size",
                k: 40,
                partitions: 50,
                values: 1_000,
                batches: 30,
                rows: 10,
                descending: false,
                one_partition_per_batch: false,
            },
            Case {
                name: "wide_churn",
                k: 3,
                partitions: 12,
                values: 20,
                batches: 40,
                rows: 64,
                descending: false,
                one_partition_per_batch: false,
            },
        ];

        for case in cases {
            for seed in 0..4u64 {
                let mut rng = StdRng::seed_from_u64(seed);
                let (schema, mut state) = build_partitioned_topk(case.k)?;
                let mut all_rows: Vec<(i32, i32)> = Vec::new();

                for b in 0..case.batches {
                    let pks: Vec<i32> = if case.one_partition_per_batch {
                        vec![(b as i32) % case.partitions; case.rows]
                    } else {
                        (0..case.rows)
                            .map(|_| rng.random_range(0..case.partitions))
                            .collect()
                    };
                    let mut vals: Vec<i32> = (0..case.rows)
                        .map(|_| rng.random_range(0..case.values))
                        .collect();
                    if case.descending {
                        vals.sort_unstable_by(|a, b| b.cmp(a));
                    }
                    all_rows.extend(pks.iter().copied().zip(vals.iter().copied()));

                    state.insert_batch(&pk_val_batch(&schema, pks, vals)?)?;
                    assert_store_invariants(
                        &state,
                        &format!("{} seed {seed} batch {b}", case.name),
                    );
                }

                // Brute force: per partition, the k smallest values, emitted in
                // (pk, val) ascending order.
                let mut expected: Vec<(i32, i32)> = Vec::new();
                let mut pks: Vec<i32> = all_rows.iter().map(|&(p, _)| p).collect();
                pks.sort_unstable();
                pks.dedup();
                for pk in pks {
                    let mut vals: Vec<i32> = all_rows
                        .iter()
                        .filter(|&&(p, _)| p == pk)
                        .map(|&(_, v)| v)
                        .collect();
                    vals.sort_unstable();
                    vals.truncate(case.k);
                    expected.extend(vals.into_iter().map(|v| (pk, v)));
                }

                assert_eq!(
                    pk_val_rows(state.emit()?).await?,
                    expected,
                    "{} seed {seed}",
                    case.name
                );
            }
        }
        Ok(())
    }

    /// A batch whose every admission is superseded before the pass ends must
    /// not consume the batch id `next_batch_id` handed the slots.
    ///
    /// `insert_batch` points slots at an id before the gather exists, and skips
    /// `register` entirely when `uses` falls back to 0. If the id were consumed
    /// anyway the sequence would gap harmlessly, but if `register` ran with
    /// `uses == 0` the store would keep an entry nothing references — and
    /// `RecordBatchStore::compact`'s `first_id` would then collide with it.
    #[tokio::test]
    async fn test_partitioned_topk_unused_gather_id_is_reused() -> Result<()> {
        let (schema, mut state) = build_partitioned_topk(1)?;

        // Batch 0: one partition, one row. Consumes id 0.
        state.insert_batch(&pk_val_batch(&schema, vec![0], vec![5])?)?;
        assert_eq!(
            state.core.store.next_batch_id(),
            1,
            "batch 0 consumed its id"
        );

        // Batch 1: every value is worse than the retained 5, so nothing is
        // admitted at all — `uses` never rises and the id is untouched. No
        // compaction either: neither total_rows nor live_slots moved, and the
        // guard already held when the previous call returned.
        state.insert_batch(&pk_val_batch(&schema, vec![0, 0, 0], vec![7, 8, 9])?)?;
        assert_eq!(state.core.store.next_batch_id(), 1, "no admission, no id");
        assert_eq!(state.core.store.len(), 1);
        assert_store_invariants(&state, "after a batch with no admissions");

        // Batch 2: rows are admitted but each is superseded by a later row of
        // the *same* batch, and the first evicts the row from batch 0. The
        // gather therefore holds 3 rows for 1 live slot, which trips
        // compaction — so this consumes two ids, the gather's and the
        // compacted chunk's.
        state.insert_batch(&pk_val_batch(&schema, vec![0, 0, 0], vec![4, 3, 2])?)?;
        assert_store_invariants(&state, "after a self-superseding batch");
        assert_eq!(state.core.store.len(), 1, "batch 0's entry was released");
        assert_eq!(
            state.core.store.total_rows, 1,
            "compaction dropped the dead rows"
        );
        let after_compaction = state.core.store.next_batch_id();

        // Batch 3: admitted then superseded within the batch, ending worse than
        // the retained 2 — so `uses` returns to 0 and the id is handed back.
        state.insert_batch(&pk_val_batch(&schema, vec![0, 0], vec![3, 6])?)?;
        assert_eq!(
            state.core.store.next_batch_id(),
            after_compaction,
            "every admission was superseded, so the id must be reusable"
        );
        assert_store_invariants(&state, "after a fully superseded batch");

        assert_eq!(pk_val_rows(state.emit()?).await?, vec![(0, 2)]);
        Ok(())
    }

    /// `size()` must account for the ORDER BY keys the heaps hold by value.
    ///
    /// Every other term of `size()` is either a fixed struct, a `RowConverter`,
    /// or the store — all of which exist whatever the key width. `state_bytes`
    /// is the only term that grows with `partitions × K × key_width`, and with
    /// an `Int32` key it is a rounding error, so a test on the narrow schema
    /// cannot see it go missing. With a wide string key it is the dominant
    /// per-partition term: dropping the `state_bytes` fold leaves the operator
    /// under-reporting megabytes to the pool.
    #[tokio::test]
    async fn test_partitioned_topk_size_accounts_for_retained_keys() -> Result<()> {
        const PARTITIONS: usize = 200;
        const K: usize = 4;
        const KEY_WIDTH: usize = 512;

        let schema = Arc::new(Schema::new(vec![
            Field::new("pk", DataType::Int32, false),
            Field::new("val", DataType::Utf8, false),
        ]));
        let pk_expr: Arc<dyn PhysicalExpr> = col("pk", schema.as_ref())?;
        let partition_ordering = [PhysicalSortExpr {
            expr: Arc::clone(&pk_expr),
            options: SortOptions::default(),
        }];
        let order_expr = LexOrdering::from([PhysicalSortExpr {
            expr: col("val", schema.as_ref())?,
            options: SortOptions::default(),
        }]);
        let mut state = PartitionedTopK::try_new(
            0,
            &schema,
            vec![pk_expr],
            build_sort_fields(&partition_ordering, &schema)?,
            order_expr,
            K,
            8,
            &Arc::new(RuntimeEnv::default()),
            &ExecutionPlanMetricsSet::new(),
            None,
        )?;

        let empty = state.size();

        // Feed K rows for each partition, all retained, each key KEY_WIDTH wide.
        let mut pks: Vec<i32> = Vec::new();
        let mut vals: Vec<String> = Vec::new();
        for p in 0..PARTITIONS {
            for i in 0..K {
                pks.push(p as i32);
                vals.push(format!("{p:0>width$}{i}", width = KEY_WIDTH - 1));
            }
        }
        state.insert_batch(&RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(pks)),
                Arc::new(StringArray::from(vals)),
            ],
        )?)?;

        assert_eq!(
            state.core.live_slots,
            PARTITIONS * K,
            "every row should have been retained"
        );

        // The keys alone are this many bytes; `size()` has to have grown by at
        // least that much, on top of whatever the store and the map cost.
        let key_bytes = PARTITIONS * K * KEY_WIDTH;
        assert!(
            state.core.state_bytes >= key_bytes,
            "state_bytes is {} but the retained keys are at least {key_bytes} bytes",
            state.core.state_bytes
        );
        assert!(
            state.size() >= empty + key_bytes,
            "size() grew by {} for {key_bytes} bytes of retained keys",
            state.size() - empty
        );
        // And the interned partition keys are counted separately.
        assert!(
            state.core.index_bytes >= PARTITIONS,
            "index_bytes is {} for {PARTITIONS} interned keys",
            state.core.index_bytes
        );
        Ok(())
    }

    /// The byte total `PartitionedTopKDenseRank::size` reads besides the
    /// partitions hold, recomputed from them: `(state_bytes, index_bytes)`.
    fn dense_rank_recompute(state: &PartitionedTopKDenseRank) -> (usize, usize) {
        let (mut groups, mut index) = (0, 0);
        for (pk, partition) in &state.core.partitions {
            index += pk.len();
            groups += dense_rank_partition_bytes(partition);
        }
        (groups, index)
    }

    /// One partition's share of `state_bytes`, rebuilt from what it holds.
    fn dense_rank_partition_bytes(partition: &DenseRankPartitionState) -> usize {
        partition.groups.allocation_size()
            + partition.keys.capacity() * size_of::<Vec<u8>>()
            + partition.keys.iter().map(Vec::capacity).sum::<usize>()
            + partition
                .groups
                .iter()
                .map(|(key, rows)| {
                    key.capacity() + rows.capacity() * size_of::<StoreRef>()
                })
                .sum::<usize>()
    }

    /// `PartitionedTopKDenseRank::size`, rebuilt term by term from what the
    /// operator holds instead of through `core.allocated_size()` and the
    /// running totals, so a term charged twice fails an equality against it
    /// as surely as one left out.
    fn dense_rank_expected_size(state: &PartitionedTopKDenseRank) -> usize {
        let core = &state.core;
        let (groups, index) = dense_rank_recompute(state);
        size_of::<PartitionedTopKDenseRank>()
            + core.row_converter.size()
            + core.partition_converter.size()
            + core.scratch_rows.size()
            + core.partition_scratch_rows.size()
            + core.admitted_rows.allocated_size()
            + core.partitions.capacity()
                * (size_of::<Vec<u8>>() + size_of::<DenseRankPartitionState>())
            + core.store.size()
            + groups
            + index
    }

    /// Every retained row's store coordinates, across every group.
    fn dense_rank_slots(state: &PartitionedTopKDenseRank) -> Vec<StoreRef> {
        state
            .core
            .partitions
            .values()
            .flat_map(DenseRankPartitionState::store_rows)
            .collect()
    }

    /// Randomized check of `PartitionedTopKDenseRank`'s shared-store
    /// bookkeeping after every batch, as well as the output.
    ///
    /// An eviction releases a whole group at once, whose rows can come from
    /// earlier batches and from the batch in flight in any interleaving, so
    /// each release has to go back to the right place: the store for an
    /// earlier batch, the local count for the in-flight one.
    /// [`assert_store_matches_slots`] checks that every retained row holds
    /// exactly one use of the entry it points into, and the running totals
    /// `size()` reads are checked against a recompute: `state_bytes` both
    /// grows and shrinks, so a wrong decrement drifts it either way, and none
    /// of this is visible in the emitted rows.
    ///
    /// The output is checked against brute force too. DENSE_RANK bounds
    /// *distinct* values, so a partition needs more than `k` of them before it
    /// evicts anything, which is what the wider value domain gives; a
    /// pre-filter that wrongly rejects boundary-equal rows fails at seed 5.
    #[tokio::test]
    async fn test_partitioned_topk_dense_rank_bookkeeping_tracks_recompute() -> Result<()>
    {
        let (mut saw_eviction, mut saw_compaction) = (false, false);
        for seed in 0..256u64 {
            let shape = DiffShape::new(seed, 8);
            let (schema, mut state) = build_partitioned_topk_dense_rank(shape.k)?;
            for (pks, vals) in &shape.batches {
                let next_id = state.core.store.next_batch_id();
                state.insert_batch(&pk_val_batch(&schema, pks.clone(), vals.clone())?)?;
                // A batch takes at most one id; any more went to compaction.
                saw_compaction |= state.core.store.next_batch_id() > next_id + 1;

                assert_store_matches_slots(
                    &state.core.store,
                    state.core.live_slots,
                    &dense_rank_slots(&state),
                    &shape.to_string(),
                );
                let (groups, index) = dense_rank_recompute(&state);
                assert_eq!(state.core.state_bytes, groups, "state_bytes: {shape}");
                assert_eq!(state.core.index_bytes, index, "index_bytes: {shape}");
                assert_eq!(
                    state.core.reservation.size(),
                    state.size(),
                    "reservation vs size(): {shape}"
                );
                // The reservation is resized from `size()`, so the check above
                // passes whatever `size()` gets wrong. Pin it to a recompute
                // that does not go through `size()`'s own terms, so leaving a
                // term out or charging one twice fails here.
                assert_eq!(
                    state.size(),
                    dense_rank_expected_size(&state),
                    "size(): {shape}"
                );
            }
            saw_eviction |= state.core.metrics.row_replacements.value() > 0;

            let expected = shape.expected(|rows, pk, val| {
                1 + rows
                    .iter()
                    .filter(|&&(p, v)| p == pk && v < val)
                    .map(|&(_, v)| v)
                    .collect::<std::collections::BTreeSet<_>>()
                    .len()
            });
            assert_eq!(sorted_pk_val(state.emit()?).await?, expected, "{shape}");
        }
        // Guards the guard: shapes that never evict or never compact would
        // leave the paths this is about unchecked.
        assert!(saw_eviction, "no shape evicted a group");
        assert!(saw_compaction, "no shape compacted the store");
        Ok(())
    }

    /// The `(pk Int32, val Int32)` schema every `PartitionedTopK*` test
    /// builds against. `val_nullable` is what the null-ordering tests vary.
    fn pk_val_schema(val_nullable: bool) -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("pk", DataType::Int32, false),
            Field::new("val", DataType::Int32, val_nullable),
        ]))
    }

    fn pk_val_batch(
        schema: &Arc<Schema>,
        pks: Vec<i32>,
        vals: Vec<i32>,
    ) -> Result<RecordBatch> {
        Ok(RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                Arc::new(Int32Array::from(pks)),
                Arc::new(Int32Array::from(vals)),
            ],
        )?)
    }

    /// Variant of [`pk_val_batch`] that accepts nullable `val`s. Used by
    /// tests that exercise null-ordering through the shared encoder.
    fn nullable_pk_val_batch(
        schema: &Arc<Schema>,
        pks: Vec<i32>,
        vals: Vec<Option<i32>>,
    ) -> Result<RecordBatch> {
        Ok(RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                Arc::new(Int32Array::from(pks)),
                Arc::new(Int32Array::from(vals)),
            ],
        )?)
    }

    /// Companion to [`test_topk_output_batches_metric_counts_emitted_batches`] for
    /// the partitioned emit path: rows from several per-partition heaps are
    /// interleaved into `batch_size` chunks, so the metric must count the
    /// emitted chunks rather than the per-partition heaps they came from.
    #[tokio::test]
    async fn test_partitioned_topk_output_batches_metric_counts_emitted_batches()
    -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("pk", DataType::Int32, false),
            Field::new("val", DataType::Int32, false),
        ]));
        let pk_expr: Arc<dyn PhysicalExpr> = col("pk", schema.as_ref())?;
        let partition_ordering = vec![PhysicalSortExpr {
            expr: Arc::clone(&pk_expr),
            options: SortOptions::default(),
        }];
        let metrics = ExecutionPlanMetricsSet::new();
        // 3 per-partition heaps of 2 rows each, emitted as 2 batches of 3
        let order_ordering = [PhysicalSortExpr {
            expr: col("val", schema.as_ref())?,
            options: SortOptions::default(),
        }];
        let mut state = PartitionedTopK::try_new(
            0,
            &schema,
            vec![pk_expr],
            build_sort_fields(&partition_ordering, &schema)?,
            LexOrdering::from(order_ordering.clone()),
            2,
            3, // batch_size
            &Arc::new(RuntimeEnv::default()),
            &metrics,
            None,
        )?;

        state.insert_batch(&pk_val_batch(
            &schema,
            vec![1, 1, 2, 2, 3, 3],
            vec![10, 5, 20, 15, 30, 25],
        )?)?;

        let results: Vec<_> = state.emit()?.try_collect().await?;
        let row_counts: Vec<usize> = results.iter().map(|b| b.num_rows()).collect();
        assert_eq!(row_counts, vec![3, 3]);
        assert_eq!(output_batches_and_rows(&metrics), (2, 6));

        Ok(())
    }

    /// With a `ranking_field`, `emit` appends the retained rows'
    /// `ROW_NUMBER()`: 1-based within each partition, restarting at every
    /// partition boundary, and independent of how the partitions' rows were
    /// interleaved on the way in.
    #[tokio::test]
    async fn test_partitioned_topk_emits_row_number_column() -> Result<()> {
        let rn_field = Arc::new(Field::new("rn", DataType::UInt64, false));
        let (schema, mut state) =
            build_emitting(PartitionedTopK::try_new, 3, Arc::clone(&rn_field))?;

        // pk=1 vals: 30, 10, 20, 40 → top-3 ASC = [10, 20, 30] (40 evicted)
        // pk=2 vals: 5              → top-3 ASC = [5]
        state.insert_batch(&pk_val_batch(
            &schema,
            vec![1, 2, 1, 1, 1],
            vec![30, 5, 10, 20, 40],
        )?)?;

        let results: Vec<_> = state.emit()?.try_collect().await?;
        assert_eq!(
            results[0].schema().field(2),
            rn_field.as_ref(),
            "the appended field is the one the caller asked for"
        );
        assert_batches_eq!(
            &[
                "+----+-----+----+",
                "| pk | val | rn |",
                "+----+-----+----+",
                "| 1  | 10  | 1  |",
                "| 1  | 20  | 2  |",
                "| 1  | 30  | 3  |",
                "| 2  | 5   | 1  |",
                "+----+-----+----+",
            ],
            &results
        );
        Ok(())
    }

    /// Input for the ranking-column chunk tests: partition 1 holds vals 1..=4
    /// three times each, partition 2 holds two 5s, split over two input
    /// batches. Every policy retains more rows than the builders' batch size
    /// of 8, so the ranks have to be sliced correctly across output chunks.
    fn ranking_chunk_batches(schema: &SchemaRef) -> Result<[RecordBatch; 2]> {
        Ok([
            pk_val_batch(schema, vec![1; 7], vec![1, 1, 1, 2, 2, 2, 3])?,
            pk_val_batch(schema, vec![1, 1, 1, 1, 1, 2, 2], vec![3, 3, 4, 4, 4, 5, 5])?,
        ])
    }

    /// `(val, rank)` for every emitted row, and how many batches carried them.
    fn vals_and_ranks(batches: &[RecordBatch]) -> (Vec<(i32, u64)>, usize) {
        let mut rows = Vec::new();
        for batch in batches {
            let vals = batch.column(1).as_primitive::<Int32Type>();
            let ranks = batch.column(2).as_primitive::<UInt64Type>();
            rows.extend(
                vals.values()
                    .iter()
                    .copied()
                    .zip(ranks.values().iter().copied()),
            );
        }
        (rows, batches.len())
    }

    /// `ROW_NUMBER()` keeps counting across an output chunk boundary, and
    /// restarts at the next partition.
    #[tokio::test]
    async fn test_partitioned_topk_row_number_column_spans_output_chunks() -> Result<()> {
        let rn = Arc::new(Field::new("rn", DataType::UInt64, false));
        let (schema, mut state) = build_emitting(PartitionedTopK::try_new, 10, rn)?;
        for batch in ranking_chunk_batches(&schema)? {
            state.insert_batch(&batch)?;
        }
        let results: Vec<_> = state.emit()?.try_collect().await?;
        let (rows, chunks) = vals_and_ranks(&results);
        assert_eq!(chunks, 2);
        assert_eq!(
            rows,
            vec![
                (1, 1),
                (1, 2),
                (1, 3),
                (2, 4),
                (2, 5),
                (2, 6),
                (3, 7),
                (3, 8),
                // second chunk
                (3, 9),
                (4, 10),
                (5, 1),
                (5, 2),
            ]
        );
        Ok(())
    }

    /// `RANK()` across an output chunk boundary: the second chunk opens inside
    /// the 3s and ends with the boundary ties, so heap ranks and tie ranks are
    /// both read past the first chunk.
    #[tokio::test]
    async fn test_partitioned_topk_rank_column_spans_output_chunks() -> Result<()> {
        let rk = Arc::new(Field::new("rk", DataType::UInt64, false));
        let (schema, mut state) = build_emitting(PartitionedTopKRank::try_new, 10, rk)?;
        for batch in ranking_chunk_batches(&schema)? {
            state.insert_batch(&batch)?;
        }
        let results: Vec<_> = state.emit()?.try_collect().await?;
        let (rows, chunks) = vals_and_ranks(&results);
        assert_eq!(chunks, 2);
        assert_eq!(
            rows,
            vec![
                (1, 1),
                (1, 1),
                (1, 1),
                (2, 4),
                (2, 4),
                (2, 4),
                (3, 7),
                (3, 7),
                // second chunk: the last 3, then the heap's 4 and its two ties
                (3, 7),
                (4, 10),
                (4, 10),
                (4, 10),
                (5, 1),
                (5, 1),
            ]
        );
        Ok(())
    }

    /// `DENSE_RANK()` across an output chunk boundary, which its emit flushes
    /// separately from the other two policies.
    #[tokio::test]
    async fn test_partitioned_topk_dense_rank_column_spans_output_chunks() -> Result<()> {
        let dr = Arc::new(Field::new("dr", DataType::UInt64, false));
        let (schema, mut state) =
            build_emitting(PartitionedTopKDenseRank::try_new, 3, dr)?;
        for batch in ranking_chunk_batches(&schema)? {
            state.insert_batch(&batch)?;
        }
        let results: Vec<_> = state.emit()?.try_collect().await?;
        let (rows, chunks) = vals_and_ranks(&results);
        assert_eq!(chunks, 2);
        assert_eq!(
            rows,
            vec![
                (1, 1),
                (1, 1),
                (1, 1),
                (2, 2),
                (2, 2),
                (2, 2),
                (3, 3),
                (3, 3),
                // second chunk
                (3, 3),
                (5, 1),
                (5, 1),
            ]
        );
        Ok(())
    }

    /// Multiple distinct partition keys interleaved within a single
    /// input batch — grouping rows by partition key, per-partition heap eviction,
    /// and partition-key-ordered emit must all behave correctly.
    #[tokio::test]
    async fn test_partitioned_topk_multi_partition_within_batch() -> Result<()> {
        let (schema, mut state) = build_partitioned_topk(2)?;

        // pk=1 vals: 10, 5, 8 → top-2 ASC = [5, 8]
        // pk=2 vals: 20, 15   → top-2 ASC = [15, 20]
        // pk=3 vals: 7        → top-2 ASC = [7]
        let batch =
            pk_val_batch(&schema, vec![1, 2, 1, 2, 1, 3], vec![10, 20, 5, 15, 8, 7])?;
        state.insert_batch(&batch)?;

        let results: Vec<_> = state.emit()?.try_collect().await?;
        assert_batches_eq!(
            &[
                "+----+-----+",
                "| pk | val |",
                "+----+-----+",
                "| 1  | 5   |",
                "| 1  | 8   |",
                "| 2  | 15  |",
                "| 2  | 20  |",
                "| 3  | 7   |",
                "+----+-----+",
            ],
            &results
        );
        Ok(())
    }

    /// State must accumulate across `insert_batch` calls: a partition
    /// key seen in batch 1 should still own its heap when batch 2
    /// arrives, and a row in batch 2 that beats the existing K-th
    /// best should evict the loser.
    #[tokio::test]
    async fn test_partitioned_topk_cross_batch_eviction() -> Result<()> {
        let (schema, mut state) = build_partitioned_topk(2)?;

        // Batch 1: pk=1 fills the heap with [50, 40].
        state.insert_batch(&pk_val_batch(&schema, vec![1, 1], vec![50, 40])?)?;

        // Batch 2: pk=1 sees a smaller value (10) — it must evict 50.
        // pk=2 appears for the first time mid-stream.
        state.insert_batch(&pk_val_batch(
            &schema,
            vec![1, 2, 1],
            vec![10, 99, 60], // 60 > 40 stays on top, gets discarded
        )?)?;

        let results: Vec<_> = state.emit()?.try_collect().await?;
        assert_batches_eq!(
            &[
                "+----+-----+",
                "| pk | val |",
                "+----+-----+",
                "| 1  | 10  |",
                "| 1  | 40  |",
                "| 2  | 99  |",
                "+----+-----+",
            ],
            &results
        );
        Ok(())
    }

    /// Empty input must produce an empty output stream, not panic.
    #[tokio::test]
    async fn test_partitioned_topk_empty_input() -> Result<()> {
        let (_schema, state) = build_partitioned_topk(3)?;
        let results: Vec<_> = state.emit()?.try_collect().await?;
        assert!(results.is_empty(), "empty input → empty output");
        Ok(())
    }

    /// `fetch = 1` is a common case (rn = 1 filter). The heap should
    /// hold exactly one row per partition: the partition's minimum.
    #[tokio::test]
    async fn test_partitioned_topk_fetch_one() -> Result<()> {
        let (schema, mut state) = build_partitioned_topk(1)?;
        state.insert_batch(&pk_val_batch(
            &schema,
            vec![1, 1, 2, 2, 3],
            vec![3, 1, 9, 4, 7],
        )?)?;

        let results: Vec<_> = state.emit()?.try_collect().await?;
        assert_batches_eq!(
            &[
                "+----+-----+",
                "| pk | val |",
                "+----+-----+",
                "| 1  | 1   |",
                "| 2  | 4   |",
                "| 3  | 7   |",
                "+----+-----+",
            ],
            &results
        );
        Ok(())
    }

    /// `ORDER BY val DESC` exercises the shared encoder's sort-direction
    /// handling: the row converter must flip the sort sign for `val` so
    /// that larger values compare smaller in row-encoded form. Each
    /// partition should keep its top-K *largest* values.
    #[tokio::test]
    async fn test_partitioned_topk_desc_ordering() -> Result<()> {
        let (schema, mut state) = build_partitioned_topk_with_opts(
            2,
            SortOptions {
                descending: true,
                nulls_first: false,
            },
            false,
        )?;

        // pk=1 vals: 10, 5, 8, 12 → top-2 DESC = [12, 10]
        // pk=2 vals: 20, 15, 25   → top-2 DESC = [25, 20]
        let batch = pk_val_batch(
            &schema,
            vec![1, 2, 1, 2, 1, 1, 2],
            vec![10, 20, 5, 15, 8, 12, 25],
        )?;
        state.insert_batch(&batch)?;

        let results: Vec<_> = state.emit()?.try_collect().await?;
        assert_batches_eq!(
            &[
                "+----+-----+",
                "| pk | val |",
                "+----+-----+",
                "| 1  | 12  |",
                "| 1  | 10  |",
                "| 2  | 25  |",
                "| 2  | 20  |",
                "+----+-----+",
            ],
            &results
        );
        Ok(())
    }

    /// NULL sort values exercise the shared encoder's null-ordering
    /// handling. With `ASC NULLS LAST`, NULLs sort *after* every
    /// non-NULL value, so a partition whose only non-NULL value beats
    /// a NULL must evict the NULL when `K = 1`. A partition that holds
    /// only NULLs must still emit them.
    #[tokio::test]
    async fn test_partitioned_topk_nulls_last_ordering() -> Result<()> {
        let (schema, mut state) = build_partitioned_topk_with_opts(
            1,
            SortOptions {
                descending: false,
                nulls_first: false,
            },
            true,
        )?;

        // pk=1 vals: NULL, 7, NULL → top-1 ASC NULLS LAST = [7]
        // pk=2 vals: NULL          → top-1                 = [NULL]
        // pk=3 vals: NULL, 4, 2    → top-1                 = [2]
        let batch = nullable_pk_val_batch(
            &schema,
            vec![1, 2, 1, 1, 3, 3, 3],
            vec![None, None, Some(7), None, None, Some(4), Some(2)],
        )?;
        state.insert_batch(&batch)?;

        let results: Vec<_> = state.emit()?.try_collect().await?;
        assert_batches_eq!(
            &[
                "+----+-----+",
                "| pk | val |",
                "+----+-----+",
                "| 1  | 7   |",
                "| 2  |     |",
                "| 3  | 2   |",
                "+----+-----+",
            ],
            &results
        );
        Ok(())
    }

    /// `ASC NULLS FIRST` (the `SortOptions::default()`) sorts NULLs
    /// *before* every non-NULL value, so under `fetch = K` a partition's
    /// NULLs are kept preferentially over larger non-NULL values.
    #[tokio::test]
    async fn test_partitioned_topk_nulls_first_ordering() -> Result<()> {
        let (schema, mut state) = build_partitioned_topk_with_opts(
            2,
            SortOptions {
                descending: false,
                nulls_first: true,
            },
            true,
        )?;

        // pk=1 vals: NULL, 5, NULL, 8 → top-2 ASC NULLS FIRST = [NULL, NULL]
        // pk=2 vals: 7, NULL          → top-2                  = [NULL, 7]
        // pk=3 vals: 3, 1             → top-2                  = [1, 3]
        let batch = nullable_pk_val_batch(
            &schema,
            vec![1, 2, 1, 3, 1, 2, 1, 3],
            vec![
                None,
                Some(7),
                Some(5),
                Some(3),
                None,
                None,
                Some(8),
                Some(1),
            ],
        )?;
        state.insert_batch(&batch)?;

        let results: Vec<_> = state.emit()?.try_collect().await?;
        assert_batches_eq!(
            &[
                "+----+-----+",
                "| pk | val |",
                "+----+-----+",
                "| 1  |     |",
                "| 1  |     |",
                "| 2  |     |",
                "| 2  | 7   |",
                "| 3  | 1   |",
                "| 3  | 3   |",
                "+----+-----+",
            ],
            &results
        );
        Ok(())
    }

    // ====================================================================
    // PartitionedTopKRank operator tests
    //
    // These mirror the PartitionedTopK tests above plus three RANK-specific
    // cases for the Equal / boundary-shift / boundary-unchanged-eviction
    // arms in `PartitionedTopKRank::insert_batch`.
    // ====================================================================

    /// Builds a `(pk Int32, val Int32)` schema and a `PartitionedTopKRank`
    /// keyed on `pk ASC` (partition) and `val ASC` (ORDER BY).
    fn build_partitioned_topk_rank(
        k: usize,
    ) -> Result<(Arc<Schema>, PartitionedTopKRank)> {
        build_partitioned_topk_rank_with_opts(k, SortOptions::default(), false)
    }

    /// Variant of [`build_partitioned_topk_rank`] that lets the test pick
    /// the `val` column's `SortOptions` (direction, null ordering) and
    /// nullability.
    fn build_partitioned_topk_rank_with_opts(
        k: usize,
        val_sort_options: SortOptions,
        val_nullable: bool,
    ) -> Result<(Arc<Schema>, PartitionedTopKRank)> {
        build_pk_val_state(
            PartitionedTopKRank::try_new,
            k,
            val_sort_options,
            val_nullable,
            &Arc::new(RuntimeEnv::default()),
            None,
        )
    }

    /// Variant of [`build_partitioned_topk_rank`] that takes the
    /// [`RuntimeEnv`] to register the reservation against, so a test can
    /// bound the memory pool the operator draws from.
    fn build_partitioned_topk_rank_with_runtime(
        k: usize,
        runtime: &Arc<RuntimeEnv>,
    ) -> Result<(Arc<Schema>, PartitionedTopKRank)> {
        build_pk_val_state(
            PartitionedTopKRank::try_new,
            k,
            SortOptions::default(),
            false,
            runtime,
            None,
        )
    }

    /// Multiple distinct partition keys interleaved within a single
    /// input batch — grouping rows by partition key, per-partition heap eviction,
    /// and partition-key-ordered emit must all behave correctly. No
    /// ties: result should match a `ROW_NUMBER` top-K under the same K.
    #[tokio::test]
    async fn test_partitioned_topk_rank_multi_partition_within_batch() -> Result<()> {
        let (schema, mut state) = build_partitioned_topk_rank(2)?;

        // pk=1 vals: 10, 5, 8 → top-2 ASC = [5, 8]
        // pk=2 vals: 20, 15   → top-2 ASC = [15, 20]
        // pk=3 vals: 7        → top-2 ASC = [7]
        let batch =
            pk_val_batch(&schema, vec![1, 2, 1, 2, 1, 3], vec![10, 20, 5, 15, 8, 7])?;
        state.insert_batch(&batch)?;

        let results: Vec<_> = state.emit()?.try_collect().await?;
        assert_batches_eq!(
            &[
                "+----+-----+",
                "| pk | val |",
                "+----+-----+",
                "| 1  | 5   |",
                "| 1  | 8   |",
                "| 2  | 15  |",
                "| 2  | 20  |",
                "| 3  | 7   |",
                "+----+-----+",
            ],
            &results
        );
        Ok(())
    }

    /// State must accumulate across `insert_batch` calls. A row in
    /// batch 2 that's strictly better than the existing K-th must
    /// evict it; an evicted row whose bytes match the new boundary
    /// moves to the tie list, still pointing into the prior batch's entry.
    #[tokio::test]
    async fn test_partitioned_topk_rank_cross_batch_eviction() -> Result<()> {
        let (schema, mut state) = build_partitioned_topk_rank(2)?;

        // Batch 1: pk=1 fills the heap with [50, 40].
        state.insert_batch(&pk_val_batch(&schema, vec![1, 1], vec![50, 40])?)?;

        // Batch 2: pk=1 sees a smaller value (10) — it must evict 50;
        // 60 > 40 so it's dropped. pk=2 appears mid-stream.
        state.insert_batch(&pk_val_batch(&schema, vec![1, 2, 1], vec![10, 99, 60])?)?;

        let results: Vec<_> = state.emit()?.try_collect().await?;
        assert_batches_eq!(
            &[
                "+----+-----+",
                "| pk | val |",
                "+----+-----+",
                "| 1  | 10  |",
                "| 1  | 40  |",
                "| 2  | 99  |",
                "+----+-----+",
            ],
            &results
        );
        Ok(())
    }

    /// Empty input must produce an empty output stream, not panic.
    #[tokio::test]
    async fn test_partitioned_topk_rank_empty_input() -> Result<()> {
        let (_schema, state) = build_partitioned_topk_rank(3)?;
        let results: Vec<_> = state.emit()?.try_collect().await?;
        assert!(results.is_empty(), "empty input → empty output");
        Ok(())
    }

    /// `fetch = 1` is a common case (rk = 1 filter) and exercises the
    /// boundary-defined-immediately path: after the first admission per
    /// partition the heap is full, so every subsequent row goes through
    /// full Equal/Greater/Less classification.
    #[tokio::test]
    async fn test_partitioned_topk_rank_fetch_one() -> Result<()> {
        let (schema, mut state) = build_partitioned_topk_rank(1)?;
        state.insert_batch(&pk_val_batch(
            &schema,
            vec![1, 1, 2, 2, 3],
            vec![3, 1, 9, 4, 7],
        )?)?;

        let results: Vec<_> = state.emit()?.try_collect().await?;
        assert_batches_eq!(
            &[
                "+----+-----+",
                "| pk | val |",
                "+----+-----+",
                "| 1  | 1   |",
                "| 2  | 4   |",
                "| 3  | 7   |",
                "+----+-----+",
            ],
            &results
        );
        Ok(())
    }

    /// `ORDER BY val DESC` exercises the shared encoder's sort-direction
    /// handling: the row converter flips the sort sign for `val` so
    /// larger values compare smaller in row-encoded form. Each
    /// partition keeps its top-K *largest* values.
    #[tokio::test]
    async fn test_partitioned_topk_rank_desc_ordering() -> Result<()> {
        let (schema, mut state) = build_partitioned_topk_rank_with_opts(
            2,
            SortOptions {
                descending: true,
                nulls_first: false,
            },
            false,
        )?;

        // pk=1 vals: 10, 5, 8, 12 → top-2 DESC = [12, 10]
        // pk=2 vals: 20, 15, 25   → top-2 DESC = [25, 20]
        let batch = pk_val_batch(
            &schema,
            vec![1, 2, 1, 2, 1, 1, 2],
            vec![10, 20, 5, 15, 8, 12, 25],
        )?;
        state.insert_batch(&batch)?;

        let results: Vec<_> = state.emit()?.try_collect().await?;
        assert_batches_eq!(
            &[
                "+----+-----+",
                "| pk | val |",
                "+----+-----+",
                "| 1  | 12  |",
                "| 1  | 10  |",
                "| 2  | 25  |",
                "| 2  | 20  |",
                "+----+-----+",
            ],
            &results
        );
        Ok(())
    }

    /// NULL sort values exercise the shared encoder's null-ordering
    /// handling. With `ASC NULLS LAST`, NULLs sort *after* every
    /// non-NULL value, so a partition whose only non-NULL value beats
    /// a NULL must evict the NULL when `K = 1`. A partition that holds
    /// only NULLs must still emit them.
    #[tokio::test]
    async fn test_partitioned_topk_rank_nulls_last_ordering() -> Result<()> {
        let (schema, mut state) = build_partitioned_topk_rank_with_opts(
            1,
            SortOptions {
                descending: false,
                nulls_first: false,
            },
            true,
        )?;

        // pk=1 vals: NULL, 7, NULL → top-1 ASC NULLS LAST = [7]
        // pk=2 vals: NULL          → top-1                 = [NULL]
        // pk=3 vals: NULL, 4, 2    → top-1                 = [2]
        let batch = nullable_pk_val_batch(
            &schema,
            vec![1, 2, 1, 1, 3, 3, 3],
            vec![None, None, Some(7), None, None, Some(4), Some(2)],
        )?;
        state.insert_batch(&batch)?;

        let results: Vec<_> = state.emit()?.try_collect().await?;
        assert_batches_eq!(
            &[
                "+----+-----+",
                "| pk | val |",
                "+----+-----+",
                "| 1  | 7   |",
                "| 2  |     |",
                "| 3  | 2   |",
                "+----+-----+",
            ],
            &results
        );
        Ok(())
    }

    /// `ASC NULLS FIRST` (the `SortOptions::default()`) sorts NULLs
    /// *before* every non-NULL value, so under `fetch = K` a partition's
    /// NULLs are kept preferentially over larger non-NULL values.
    #[tokio::test]
    async fn test_partitioned_topk_rank_nulls_first_ordering() -> Result<()> {
        let (schema, mut state) = build_partitioned_topk_rank_with_opts(
            2,
            SortOptions {
                descending: false,
                nulls_first: true,
            },
            true,
        )?;

        // pk=1 vals: NULL, 5, NULL, 8 → top-2 ASC NULLS FIRST = [NULL, NULL]
        // pk=2 vals: 7, NULL          → top-2                  = [NULL, 7]
        // pk=3 vals: 3, 1             → top-2                  = [1, 3]
        let batch = nullable_pk_val_batch(
            &schema,
            vec![1, 2, 1, 3, 1, 2, 1, 3],
            vec![
                None,
                Some(7),
                Some(5),
                Some(3),
                None,
                None,
                Some(8),
                Some(1),
            ],
        )?;
        state.insert_batch(&batch)?;

        let results: Vec<_> = state.emit()?.try_collect().await?;
        assert_batches_eq!(
            &[
                "+----+-----+",
                "| pk | val |",
                "+----+-----+",
                "| 1  |     |",
                "| 1  |     |",
                "| 2  |     |",
                "| 2  | 7   |",
                "| 3  | 1   |",
                "| 3  | 3   |",
                "+----+-----+",
            ],
            &results
        );
        Ok(())
    }

    /// RANK-specific: heap fills with K rows tied at the same OB value,
    /// then more rows at that same value arrive. They take the Equal arm
    /// (heap is full, its root's key equals the row's) and accumulate as ties, while
    /// strictly-greater rows are dropped. All retained rows have rank 1.
    #[tokio::test]
    async fn test_partitioned_topk_rank_boundary_ties_retained() -> Result<()> {
        let (schema, mut state) = build_partitioned_topk_rank(2)?;

        // pk=1 vals: 5, 5, 10, 5
        //   - first two 5s fill the heap (max=None until heap reaches K=2)
        //   - third row 10 > 5 → drop (Greater)
        //   - fourth row 5 == 5 → push to ties (Equal)
        // Sorted RANKs: 5→1, 5→1, 5→1, 10→4. WHERE rk ≤ 2 keeps the three 5s.
        let batch = pk_val_batch(&schema, vec![1, 1, 1, 1], vec![5, 5, 10, 5])?;
        state.insert_batch(&batch)?;

        let results: Vec<_> = state.emit()?.try_collect().await?;
        assert_batches_eq!(
            &[
                "+----+-----+",
                "| pk | val |",
                "+----+-----+",
                "| 1  | 5   |",
                "| 1  | 5   |",
                "| 1  | 5   |",
                "+----+-----+",
            ],
            &results
        );
        Ok(())
    }

    /// With a `ranking_field`, RANK's `emit` appends each retained row's
    /// `RANK()`. The interesting rows are the boundary ties, which are emitted
    /// *after* the heap's rows and must carry the rank of the first heap row
    /// holding the boundary key rather than their own position.
    #[tokio::test]
    async fn test_partitioned_topk_rank_emits_rank_column() -> Result<()> {
        let rk_field = Arc::new(Field::new("rk", DataType::UInt64, false));
        let (schema, mut state) =
            build_emitting(PartitionedTopKRank::try_new, 2, Arc::clone(&rk_field))?;

        // pk=1 vals 10, 20, 20: heap fills with [10, 20], the second 20 ties at
        //   the boundary. True RANKs: 10→1, 20→2, 20→2.
        // pk=2 vals 5, 5:       both tie at rank 1 inside the heap.
        // pk=3 vals 7, 7, 7:    the boundary key fills the whole heap and the
        //   third 7 ties at it, so the tie's rank is the boundary's first
        //   position (1), not the heap's length (2).
        state.insert_batch(&pk_val_batch(
            &schema,
            vec![1, 1, 1, 2, 2, 3, 3, 3],
            vec![10, 20, 20, 5, 5, 7, 7, 7],
        )?)?;

        let results: Vec<_> = state.emit()?.try_collect().await?;
        assert_eq!(results[0].schema().field(2), rk_field.as_ref());
        assert_batches_eq!(
            &[
                "+----+-----+----+",
                "| pk | val | rk |",
                "+----+-----+----+",
                "| 1  | 10  | 1  |",
                "| 1  | 20  | 2  |",
                "| 1  | 20  | 2  |",
                "| 2  | 5   | 1  |",
                "| 2  | 5   | 1  |",
                "| 3  | 7   | 1  |",
                "| 3  | 7   | 1  |",
                "| 3  | 7   | 1  |",
                "+----+-----+----+",
            ],
            &results
        );
        Ok(())
    }

    /// RANK's emitted column must agree with the window function it replaces
    /// when an eviction leaves the boundary where it was: the evicted row
    /// still ties with the new root, so it moves to the tie list, and its rank
    /// then comes from the boundary rather than from a heap position.
    #[tokio::test]
    async fn test_partitioned_topk_rank_emits_rank_after_boundary_moves() -> Result<()> {
        let rk_field = Arc::new(Field::new("rk", DataType::UInt64, false));
        let (schema, mut state) =
            build_emitting(PartitionedTopKRank::try_new, 2, Arc::clone(&rk_field))?;

        // Arrive as 20, 20, 10: the heap fills with [20, 20], then 10 evicts one
        // 20, whose bytes equal the new boundary (20) so it moves to the ties.
        // True RANKs over {10, 20, 20}: 10→1, 20→2, 20→2.
        state.insert_batch(&pk_val_batch(&schema, vec![1, 1], vec![20, 20])?)?;
        state.insert_batch(&pk_val_batch(&schema, vec![1], vec![10])?)?;

        let results: Vec<_> = state.emit()?.try_collect().await?;
        assert_batches_eq!(
            &[
                "+----+-----+----+",
                "| pk | val | rk |",
                "+----+-----+----+",
                "| 1  | 10  | 1  |",
                "| 1  | 20  | 2  |",
                "| 1  | 20  | 2  |",
                "+----+-----+----+",
            ],
            &results
        );
        Ok(())
    }

    /// Tie rows are emitted in the same `EmitState` chunks as heap rows, so
    /// they must be counted in `output_rows` once, not once as ties and again
    /// as part of the chunk that holds them.
    #[tokio::test]
    async fn test_partitioned_topk_rank_output_rows_counts_ties_once() -> Result<()> {
        let schema = pk_val_schema(false);
        let pk_expr: Arc<dyn PhysicalExpr> = col("pk", schema.as_ref())?;
        let pk_sort_expr = PhysicalSortExpr {
            expr: Arc::clone(&pk_expr),
            options: SortOptions::default(),
        };
        let val_sort_expr = PhysicalSortExpr {
            expr: col("val", schema.as_ref())?,
            options: SortOptions::default(),
        };
        let metrics = ExecutionPlanMetricsSet::new();
        let mut state = PartitionedTopKRank::try_new(
            0,
            &schema,
            vec![pk_expr],
            build_sort_fields(&[pk_sort_expr], &schema)?,
            LexOrdering::from([val_sort_expr]),
            2,
            8, // batch_size
            &Arc::new(RuntimeEnv::default()),
            &metrics,
            None,
        )?;

        // Two 5s fill the heap, the third 5 is retained as a tie.
        let batch = pk_val_batch(&schema, vec![1, 1, 1, 1], vec![5, 5, 10, 5])?;
        state.insert_batch(&batch)?;

        let results: Vec<RecordBatch> = state.emit()?.try_collect().await?;
        let emitted_rows: usize = results.iter().map(|b| b.num_rows()).sum();
        assert_eq!(emitted_rows, 3);
        assert_eq!(
            output_batches_and_rows(&metrics),
            (results.len(), emitted_rows)
        );
        Ok(())
    }

    /// RANK-specific: heap fills with K rows tied at value V, ties accumulate
    /// at V, then a strictly-better row arrives whose admission shifts the
    /// boundary strictly below V. The boundary-changed branch must release
    /// every tie, including those admitted earlier in the same batch —
    /// otherwise the now-rank-> K rows at value V would leak into output.
    #[tokio::test]
    async fn test_partitioned_topk_rank_boundary_shifts_clears_ties() -> Result<()> {
        let (schema, mut state) = build_partitioned_topk_rank(2)?;

        // pk=1 vals: 10, 10, 10, 5, 3
        //   - first two 10s fill heap (max=10)
        //   - third 10 → Equal → ties=[row 2]
        //   - 5 < 10 → admit, evict 10 → heap={5,10}, max=10 (unchanged).
        //       The evicted 10 moves to ties: ties=[row 2, evicted].
        //   - 3 < 10 → admit, evict 10 → heap={3,5}, max=5 (CHANGED).
        //       Release the evicted 10 and every tie.
        // Sorted RANKs: 3→1, 5→2, 10→3, 10→3, 10→3. WHERE rk ≤ 2 → [3, 5].
        let batch = pk_val_batch(&schema, vec![1, 1, 1, 1, 1], vec![10, 10, 10, 5, 3])?;
        state.insert_batch(&batch)?;

        let results: Vec<_> = state.emit()?.try_collect().await?;
        assert_batches_eq!(
            &[
                "+----+-----+",
                "| pk | val |",
                "+----+-----+",
                "| 1  | 3   |",
                "| 1  | 5   |",
                "+----+-----+",
            ],
            &results
        );
        Ok(())
    }

    /// A rule that gives back more uses of the batch being inserted than it
    /// admitted must fail the insert, not wrap the batch's use count: in a
    /// release build the subtraction would wrap and pin the batch forever.
    #[tokio::test]
    async fn test_partitioned_topk_insert_rejects_over_released_pending_batch()
    -> Result<()> {
        let (schema, mut state) = build_partitioned_topk(2)?;
        let batch = pk_val_batch(&schema, vec![1, 1], vec![10, 20])?;
        // Admits each row and releases it twice.
        let err = state
            .core
            .insert_batch_with(&batch, |_, _, at, admission| {
                admission.release(at);
                admission.release(at);
                true
            })
            .unwrap_err();
        assert!(
            matches!(&err, DataFusionError::Internal(msg) if msg.contains("batch being inserted")),
            "expected the pending-batch internal error, got {err}"
        );
        Ok(())
    }

    /// `live_slots` drifting below the slots the partitions really hold must
    /// fail the next insert that releases one rather than wrap it. The store's
    /// own use counts stay right, so the release itself succeeds and only
    /// the `live_slots` guard can catch it.
    #[tokio::test]
    async fn test_partitioned_topk_insert_rejects_live_slots_underflow() -> Result<()> {
        let (schema, mut state) = build_partitioned_topk(2)?;
        state.insert_batch(&pk_val_batch(&schema, vec![1], vec![10])?)?;
        let held = state
            .core
            .partitions
            .values()
            .flat_map(PartitionHeap::store_rows)
            .next()
            .expect("one retained row");
        // Simulate the drift.
        state.core.live_slots = 0;
        // Rejects its row but releases the one held slot.
        let mut held = Some(held);
        let err = state
            .core
            .insert_batch_with(
                &pk_val_batch(&schema, vec![1], vec![5])?,
                |_, _, _, admission| {
                    if let Some(at) = held.take() {
                        admission.release(at);
                    }
                    false
                },
            )
            .unwrap_err();
        assert!(
            matches!(&err, DataFusionError::Internal(msg) if msg.contains("slots released")),
            "expected the live-slots internal error, got {err}"
        );
        Ok(())
    }

    /// A rule that reports freeing more state bytes than are held must fail the
    /// insert rather than wrap `state_bytes`, which the reservation is resized
    /// from.
    #[tokio::test]
    async fn test_partitioned_topk_insert_rejects_over_freed_state_bytes() -> Result<()> {
        let (schema, mut state) = build_partitioned_topk(2)?;
        let batch = pk_val_batch(&schema, vec![1], vec![10])?;
        let err = state
            .core
            .insert_batch_with(&batch, |_, _, _, admission| {
                admission.freed += 1;
                false
            })
            .unwrap_err();
        assert!(
            matches!(&err, DataFusionError::Internal(msg) if msg.contains("state bytes freed")),
            "expected the state-bytes internal error, got {err}"
        );
        Ok(())
    }

    /// `PartitionedTopK`'s `row_replacements` counts every admission, whether
    /// it filled a slot or displaced the heap's worst row, and not the rows
    /// that fail to qualify.
    #[tokio::test]
    async fn test_partitioned_topk_row_replacements_counts_admissions() -> Result<()> {
        let (schema, mut state) = build_partitioned_topk(2)?;

        // pk=1 vals: 10, 20, 30, 5, 40
        //   - 10, 20 fill the heap (2 admissions)
        //   - 30 does not beat the worst, 20 → dropped
        //   - 5 beats 20 → admitted, 20 displaced (3)
        //   - 40 → dropped
        state.insert_batch(&pk_val_batch(
            &schema,
            vec![1; 5],
            vec![10, 20, 30, 5, 40],
        )?)?;
        assert_eq!(state.core.metrics.row_replacements.value(), 3);
        assert_eq!(state.core.live_slots, 2);
        Ok(())
    }

    /// `row_replacements` counts every admission, to the heap or to ties, as
    /// it does for `PartitionedTopK`. Nothing is evicted below, so the count
    /// is exactly the rows retained.
    #[tokio::test]
    async fn test_partitioned_topk_rank_row_replacements_counts_ties() -> Result<()> {
        let (schema, mut state) = build_partitioned_topk_rank(2)?;

        // pk=1 vals: 10, 10, 10, 20, 10, 5
        //   - two 10s fill the heap (2 admissions)
        //   - 10 → Equal → tie (3); 20 → Greater → dropped; 10 → tie (4)
        //   - 5 < 10 → admit, evict 10, boundary unchanged → the evicted 10
        //       moves to ties (5)
        let batch =
            pk_val_batch(&schema, vec![1, 1, 1, 1, 1, 1], vec![10, 10, 10, 20, 10, 5])?;
        state.insert_batch(&batch)?;
        assert_eq!(state.core.metrics.row_replacements.value(), 5);

        let results: Vec<_> = state.emit()?.try_collect().await?;
        let emitted: usize = results.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(emitted, 5);
        Ok(())
    }

    /// A boundary move frees the partition's tie list rather than clearing
    /// it, so a partition that once held many ties does not keep their
    /// capacity, and `state_bytes` gives the bytes back.
    #[tokio::test]
    async fn test_partitioned_topk_rank_boundary_move_frees_tie_capacity() -> Result<()> {
        let (schema, mut state) = build_partitioned_topk_rank(2)?;

        // pk=1 vals: 10 ×5, 5, 3
        //   - two 10s fill the heap, three more 10s are ties
        //   - 5 < 10 → evict 10, boundary still 10 → the evicted 10 is a tie
        //   - 3 < 10 → evict 10, boundary moves to 5 → every tie released
        let batch = pk_val_batch(&schema, vec![1; 7], vec![10, 10, 10, 10, 10, 5, 3])?;
        state.insert_batch(&batch)?;

        let partition = state
            .core
            .partitions
            .values()
            .next()
            .expect("one partition");
        assert!(partition.ties.is_empty());
        assert_eq!(partition.ties.capacity(), 0, "tie capacity must be freed");
        let (heaps, ties, index) = rank_recompute(&state);
        assert_eq!(ties, 0);
        assert_eq!(
            (state.core.state_bytes, state.core.index_bytes),
            (heaps, index)
        );
        Ok(())
    }

    /// A `PartitionedTopKRank` over `schema`, partitioned by `pk`, ordered by
    /// `val` ascending.
    fn build_partitioned_topk_rank_for(
        schema: &Arc<Schema>,
        k: usize,
        batch_size: usize,
    ) -> Result<PartitionedTopKRank> {
        let pk_expr: Arc<dyn PhysicalExpr> = col("pk", schema.as_ref())?;
        let partition_sort_fields = build_sort_fields(
            &[PhysicalSortExpr {
                expr: Arc::clone(&pk_expr),
                options: SortOptions::default(),
            }],
            schema,
        )?;
        let order_expr = LexOrdering::from([PhysicalSortExpr {
            expr: col("val", schema.as_ref())?,
            options: SortOptions::default(),
        }]);
        PartitionedTopKRank::try_new(
            0,
            schema,
            vec![pk_expr],
            partition_sort_fields,
            order_expr,
            k,
            batch_size,
            &Arc::new(RuntimeEnv::default()),
            &ExecutionPlanMetricsSet::new(),
            None,
        )
    }

    /// Input in descending order, so under `ORDER BY val ASC` every row after
    /// the heap fills beats the boundary and takes the eviction path that
    /// swaps key buffers with `evicted_key`. Keys vary in length, so the swap
    /// moves buffers of different capacities between the heap and
    /// `evicted_key`, and `state_bytes` must still match a recompute.
    #[tokio::test]
    async fn test_partitioned_topk_rank_sorted_input_evicts_every_row() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("pk", DataType::Int32, false),
            Field::new("val", DataType::Utf8, false),
        ]));
        let mut state = build_partitioned_topk_rank_for(&schema, 2, 8)?;

        // Two equal keys fill the heap, then strictly descending keys of
        // lengths 1, 6, 1, 6, 1, 9, 1. "y" evicts one "z…" and the boundary
        // stays at the other, so the evicted row moves to ties; every later
        // eviction moves the boundary and releases what is tied.
        let vals = [
            "zzzzzzzzz",
            "zzzzzzzzz",
            "y",
            "xxxxxx",
            "w",
            "cccccc",
            "c",
            "bbbbbbbbb",
            "a",
        ];
        for (i, chunk) in vals.chunks(3).enumerate() {
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int32Array::from(vec![1; chunk.len()])),
                    Arc::new(StringArray::from(chunk.to_vec())),
                ],
            )?;
            state.insert_batch(&batch)?;
            if i == 0 {
                let partition = state
                    .core
                    .partitions
                    .values()
                    .next()
                    .expect("one partition");
                assert_eq!(partition.ties.len(), 1, "\"y\" must leave a tie");
            }
            let (heaps, ties, index) = rank_recompute(&state);
            assert_eq!(state.core.state_bytes, heaps + ties, "state_bytes");
            assert_eq!(state.core.index_bytes, index, "index_bytes");
        }

        let results: Vec<_> = state.emit()?.try_collect().await?;
        assert_batches_eq!(
            &[
                "+----+-----------+",
                "| pk | val       |",
                "+----+-----------+",
                "| 1  | a         |",
                "| 1  | bbbbbbbbb |",
                "+----+-----------+",
            ],
            &results
        );
        Ok(())
    }

    /// `interleave_referenced` is `interleave_record_batch` restricted to the
    /// batches a chunk uses: the same rows come out, and `remap` is left
    /// clean for the next chunk. Every batch has its own dictionary, as when
    /// each input batch was decoded separately.
    #[test]
    fn test_interleave_referenced_matches_interleave_over_all() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "d",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            false,
        )]));
        let batches: Vec<RecordBatch> = (0..4)
            .map(|b| {
                let mut builder = StringDictionaryBuilder::<Int32Type>::new();
                for row in 0..3 {
                    builder.append_value(format!("b{b}r{row}"));
                }
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![Arc::new(builder.finish())],
                )
            })
            .collect::<std::result::Result<_, _>>()?;
        let all: Vec<&RecordBatch> = batches.iter().collect();
        let as_strings = |batch: &RecordBatch| -> Result<Vec<String>> {
            let col = arrow::compute::cast(batch.column(0), &DataType::Utf8)?;
            Ok(col
                .as_string::<i32>()
                .iter()
                .map(|v| v.unwrap().to_string())
                .collect())
        };

        let mut remap = vec![usize::MAX; batches.len()];
        // Chunks touching one, two and all batches, out of order and revisiting
        // a batch the previous chunk used at a different local position.
        let chunks: [&[(usize, usize)]; 3] = [
            &[(2, 0), (2, 2)],
            &[(3, 1), (2, 1), (3, 0)],
            &[(1, 2), (0, 0), (3, 2), (2, 0), (1, 1)],
        ];
        for chunk in chunks {
            let got = interleave_referenced(&batches, chunk, &mut remap)?;
            let want = interleave_record_batch(&all, chunk)?;
            assert_eq!(as_strings(&got)?, as_strings(&want)?, "chunk {chunk:?}");
            assert!(remap.iter().all(|&r| r == usize::MAX), "remap left dirty");
        }
        Ok(())
    }

    /// The reviewer's emit shape on #25468, for RANK: input clustered by
    /// partition key, every retained row a tie so nothing is compacted, and a
    /// Dictionary payload with one dictionary per input batch. The store holds
    /// four batches while each 8-row chunk uses two, so every chunk exercises
    /// the remap from store positions to chunk-local ones.
    #[tokio::test]
    async fn test_partitioned_topk_rank_emit_dictionary_chunks_use_few_batches()
    -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("pk", DataType::Int32, false),
            Field::new("val", DataType::Int32, false),
            Field::new(
                "d",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                false,
            ),
        ]));
        let mut state = build_partitioned_topk_rank_for(&schema, 2, 8)?;

        // Four batches, batch b holding partitions 2b and 2b+1, six rows each,
        // every row tied at val 0: all 48 rows are retained.
        for b in 0..4 {
            let mut pks = Vec::new();
            let mut builder = StringDictionaryBuilder::<Int32Type>::new();
            for pk in [2 * b, 2 * b + 1] {
                for row in 0..6 {
                    pks.push(pk);
                    builder.append_value(format!("p{pk}r{row}"));
                }
            }
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int32Array::from(pks)),
                    Arc::new(Int32Array::from(vec![0; 12])),
                    Arc::new(builder.finish()),
                ],
            )?;
            state.insert_batch(&batch)?;
        }
        assert_eq!(
            state.core.store.len(),
            4,
            "every input batch stays in the store"
        );

        let results: Vec<_> = state.emit()?.try_collect().await?;
        assert_eq!(
            results
                .iter()
                .map(RecordBatch::num_rows)
                .collect::<Vec<_>>(),
            vec![8; 6]
        );
        // Tied rows emit in no particular order within a partition, so compare
        // per-partition sorted.
        let mut emitted: Vec<(i32, String)> = Vec::new();
        for batch in &results {
            let pks = batch.column(0).as_primitive::<Int32Type>();
            let d = arrow::compute::cast(batch.column(2), &DataType::Utf8)?;
            let d = d.as_string::<i32>();
            for i in 0..batch.num_rows() {
                emitted.push((pks.value(i), d.value(i).to_string()));
            }
        }
        let pks_in_order: Vec<i32> = emitted.iter().map(|(pk, _)| *pk).collect();
        assert!(pks_in_order.is_sorted(), "partitions emit in key order");
        emitted.sort();
        let expected: Vec<(i32, String)> = (0..8)
            .flat_map(|pk| (0..6).map(move |row| (pk, format!("p{pk}r{row}"))))
            .collect();
        assert_eq!(emitted, expected);
        Ok(())
    }

    /// RANK-specific: heap has multiple rows at boundary value V, then a
    /// strictly-better row arrives. The heap evicts one V, but its root
    /// is still V — boundary unchanged. The evicted V row must move to
    /// the tie list; without that branch a `rk <= K` query would silently
    /// lose a tied row.
    #[tokio::test]
    async fn test_partitioned_topk_rank_eviction_at_unchanged_boundary() -> Result<()> {
        let (schema, mut state) = build_partitioned_topk_rank(2)?;

        // pk=1 vals: 10, 10, 5
        //   - first two 10s fill the heap (max=10)
        //   - 5 < 10 → admit, evict 10. New heap={5,10}, max=10 (unchanged).
        //       Push the evicted 10 to ties.
        // Sorted RANKs: 5→1, 10→2, 10→2. WHERE rk ≤ 2 → all 3 rows.
        let batch = pk_val_batch(&schema, vec![1, 1, 1], vec![10, 10, 5])?;
        state.insert_batch(&batch)?;

        let results: Vec<_> = state.emit()?.try_collect().await?;
        assert_batches_eq!(
            &[
                "+----+-----+",
                "| pk | val |",
                "+----+-----+",
                "| 1  | 5   |",
                "| 1  | 10  |",
                "| 1  | 10  |",
                "+----+-----+",
            ],
            &results
        );
        Ok(())
    }

    /// The byte totals `PartitionedTopKRank::size` reads, recomputed from the
    /// partitions: `(heaps, ties, index_bytes)`, where `heaps + ties` is
    /// `state_bytes`. `heaps` includes `evicted_key`, which trades buffers with
    /// heap keys.
    fn rank_recompute(state: &PartitionedTopKRank) -> (usize, usize, usize) {
        let (mut heaps, mut ties, mut index) = (state.evicted_key.capacity(), 0, 0);
        for (pk, partition) in &state.core.partitions {
            index += pk.len();
            heaps += partition.heap.inner.capacity() * size_of::<PartitionSlot>()
                + partition
                    .heap
                    .slots()
                    .map(|slot| slot.key.capacity())
                    .sum::<usize>();
            ties += partition.ties.capacity() * size_of::<StoreRef>();
        }
        (heaps, ties, index)
    }

    /// Every retained row's store coordinates, heap and ties.
    fn rank_slots(state: &PartitionedTopKRank) -> Vec<StoreRef> {
        state
            .core
            .partitions
            .values()
            .flat_map(RankPartitionState::store_rows)
            .collect()
    }

    /// Randomized differential test for `PartitionedTopKRank`, checking the
    /// shared-store bookkeeping after every batch as well as the output.
    ///
    /// The retention rule is subtle — a K-bounded heap plus a boundary-tie
    /// list that must be discarded the moment the K-th-best ORDER BY value
    /// improves — and it turns on how partitions, ties and batch boundaries
    /// interleave. After every batch, [`assert_store_matches_slots`] checks
    /// that each retained row, heap or tie, holds exactly one use of the
    /// entry it points into, and the running totals `size()` reads are
    /// checked against a recompute. The use check is what catches a slot that
    /// moves to the tie list without its use, a tie released against the
    /// wrong entry, or an in-flight release that forgets the local count —
    /// each leaves the store either panicking later or pinning a batch
    /// forever, and none is visible in the emitted rows.
    #[tokio::test]
    async fn test_partitioned_topk_rank_bookkeeping_tracks_recompute() -> Result<()> {
        let (mut saw_ties, mut saw_compaction) = (false, false);
        for seed in 0..256u64 {
            let shape = DiffShape::new(seed, 6);
            let (schema, mut state) = build_partitioned_topk_rank(shape.k)?;
            for (pks, vals) in &shape.batches {
                let next_id = state.core.store.next_batch_id();
                state.insert_batch(&pk_val_batch(&schema, pks.clone(), vals.clone())?)?;
                // A batch takes at most one id; any more went to compaction.
                saw_compaction |= state.core.store.next_batch_id() > next_id + 1;
                saw_ties |= state.core.partitions.values().any(|p| !p.ties.is_empty());

                assert_store_matches_slots(
                    &state.core.store,
                    state.core.live_slots,
                    &rank_slots(&state),
                    &shape.to_string(),
                );
                let (heaps, ties, index) = rank_recompute(&state);
                assert_eq!(state.core.state_bytes, heaps + ties, "state_bytes: {shape}");
                assert_eq!(state.core.index_bytes, index, "index_bytes: {shape}");
                assert_eq!(
                    state.core.reservation.size(),
                    state.size(),
                    "reservation vs size(): {shape}"
                );
            }

            let expected = shape.expected(|rows, pk, val| {
                1 + rows.iter().filter(|&&(p, v)| p == pk && v < val).count()
            });
            assert_eq!(sorted_pk_val(state.emit()?).await?, expected, "{shape}");
        }
        // Guards the guard: shapes that never tie or never compact would leave
        // the paths this is about unchecked.
        assert!(saw_ties, "no shape retained a tie");
        assert!(saw_compaction, "no shape compacted the store");
        Ok(())
    }

    /// Ties are store slots like heap rows, so they are subject to the same
    /// pinning as [`test_partitioned_topk_store_compacts_a_single_oversized_entry`]
    /// guards against for `ROW_NUMBER`: a batch's entry stays resident while
    /// any one of its rows is retained.
    ///
    /// Batch `j` gives every partition `p` a tie pair at `|j - p|`, so
    /// partition `p` keeps improving until batch `p` and is then fixed at a
    /// tie pair of zeros. Each batch's entry therefore keeps two live rows
    /// forever while its other admissions are superseded: without
    /// compaction the store would hold ~B² rows to retain 2B.
    #[tokio::test]
    async fn test_partitioned_topk_rank_store_bounded_when_ties_spread_thinly()
    -> Result<()> {
        const B: i32 = 64;
        let (schema, mut state) = build_partitioned_topk_rank(1)?;
        for j in 0..B {
            let pks: Vec<i32> = (0..B).flat_map(|p| [p, p]).collect();
            let vals: Vec<i32> = (0..B)
                .flat_map(|p| {
                    let v = (j - p).abs();
                    [v, v]
                })
                .collect();
            state.insert_batch(&pk_val_batch(&schema, pks, vals)?)?;
            assert!(
                state.core.store.total_rows
                    <= STORE_COMPACTION_RATIO * state.core.live_slots,
                "batch {j}: store holds {} rows for {} retained",
                state.core.store.total_rows,
                state.core.live_slots
            );
        }
        let expected: Vec<(i32, i32)> = (0..B).flat_map(|p| [(p, 0), (p, 0)]).collect();
        assert_eq!(pk_val_rows(state.emit()?).await?, expected);
        Ok(())
    }

    /// A boundary move releases every tie of the partition, which can come
    /// from earlier batches and from the batch in flight, in any
    /// interleaving: ties released by run must hand each use back to the
    /// right place, the store for an earlier batch and the local count for
    /// the in-flight one.
    #[tokio::test]
    async fn test_partitioned_topk_rank_boundary_move_releases_ties_across_batches()
    -> Result<()> {
        let (schema, mut state) = build_partitioned_topk_rank(2)?;

        // Heap {10, 10} and ties [10, 10]: four slots into one store entry.
        state.insert_batch(&pk_val_batch(&schema, vec![1; 4], vec![10; 4])?)?;
        assert_eq!((state.core.store.len(), state.core.live_slots), (1, 4));

        // 10 ties, from this batch. 3 evicts a 10 but the root is still 10, so
        // the evicted row moves to the ties. 1 evicts the last 10 and the root
        // becomes 3, releasing the evicted row and every tie: runs of
        // [first, first, this, first] batch.
        state.insert_batch(&pk_val_batch(&schema, vec![1; 3], vec![10, 3, 1])?)?;

        // The first batch's entry is freed. This batch's gather holds all
        // three of its admissions, two of them still retained.
        assert_eq!((state.core.store.len(), state.core.live_slots), (1, 2));
        let entry = state.core.store.batches.values().next().expect("one entry");
        assert_eq!((entry.batch.num_rows(), entry.uses), (3, 2));

        assert_eq!(pk_val_rows(state.emit()?).await?, vec![(1, 1), (1, 3)]);
        Ok(())
    }

    /// Ties from every partition a batch touches share that batch's single
    /// store entry, so they are charged once.
    ///
    /// Regression for #23326: ties used to be materialized — and charged —
    /// once per partition, which with every row tied at `K = 1` across 4096
    /// partitions multiplied the reservation by the partition count.
    #[tokio::test]
    async fn test_partitioned_topk_rank_ties_share_one_store_entry() -> Result<()> {
        const P: i32 = 4096;
        let (schema, mut state) = build_partitioned_topk_rank(1)?;
        let batch =
            pk_val_batch(&schema, (0..4 * P).map(|i| i % P).collect(), vec![0; 16384])?;
        state.insert_batch(&batch)?;

        // Every row ties: one heap row plus three ties per partition.
        assert_eq!(state.core.live_slots, 4 * P as usize);
        assert_eq!(state.core.store.len(), 1);
        assert!(
            state.core.store.batches_size <= 2 * get_record_batch_memory_size(&batch),
            "store charges {} bytes for one {}-byte batch",
            state.core.store.batches_size,
            get_record_batch_memory_size(&batch)
        );
        Ok(())
    }

    // ====================================================================
    // PartitionedTopKDenseRank operator tests
    //
    // These mirror the RANK tests plus DENSE_RANK-specific cases: rows
    // sharing an ob key share one group, unbounded rows-per-distinct-key,
    // and eviction removes the entire max group when a strictly-smaller
    // distinct ob arrives.
    // ====================================================================

    /// Builds a `(pk Int32, val Int32)` schema and a
    /// `PartitionedTopKDenseRank` keyed on `pk ASC` (partition) and
    /// `val ASC` (ORDER BY).
    fn build_partitioned_topk_dense_rank(
        k: usize,
    ) -> Result<(Arc<Schema>, PartitionedTopKDenseRank)> {
        build_partitioned_topk_dense_rank_with_opts(k, SortOptions::default(), false)
    }

    fn build_partitioned_topk_dense_rank_with_opts(
        k: usize,
        val_sort_options: SortOptions,
        val_nullable: bool,
    ) -> Result<(Arc<Schema>, PartitionedTopKDenseRank)> {
        build_pk_val_state(
            PartitionedTopKDenseRank::try_new,
            k,
            val_sort_options,
            val_nullable,
            &Arc::new(RuntimeEnv::default()),
            None,
        )
    }

    /// Variant of [`build_partitioned_topk_dense_rank`] that takes the
    /// [`RuntimeEnv`] to register the reservation against, so a test can
    /// bound the memory pool the operator draws from.
    fn build_partitioned_topk_dense_rank_with_runtime(
        k: usize,
        runtime: &Arc<RuntimeEnv>,
    ) -> Result<(Arc<Schema>, PartitionedTopKDenseRank)> {
        build_pk_val_state(
            PartitionedTopKDenseRank::try_new,
            k,
            SortOptions::default(),
            false,
            runtime,
            None,
        )
    }

    /// Single-batch DENSE_RANK top-2 across multiple partitions with
    /// distinct ob values only — should behave identically to a
    /// ROW_NUMBER top-2. Exercises per-partition grouping + emit order.
    #[tokio::test]
    async fn test_partitioned_topk_dense_rank_multi_partition_within_batch() -> Result<()>
    {
        let (schema, mut state) = build_partitioned_topk_dense_rank(2)?;

        // pk=1 vals: 10, 5, 8 → distinct-top-2 ASC = {5, 8}
        // pk=2 vals: 20, 15   → distinct-top-2 ASC = {15, 20}
        // pk=3 vals: 7        → distinct-top-2 ASC = {7}
        let batch =
            pk_val_batch(&schema, vec![1, 2, 1, 2, 1, 3], vec![10, 20, 5, 15, 8, 7])?;
        state.insert_batch(&batch)?;

        let results: Vec<_> = state.emit()?.try_collect().await?;
        assert_batches_eq!(
            &[
                "+----+-----+",
                "| pk | val |",
                "+----+-----+",
                "| 1  | 5   |",
                "| 1  | 8   |",
                "| 2  | 15  |",
                "| 2  | 20  |",
                "| 3  | 7   |",
                "+----+-----+",
            ],
            &results
        );
        Ok(())
    }

    /// With a `ranking_field`, DENSE_RANK's `emit` appends each retained row's
    /// `DENSE_RANK()`: the 1-based index of its distinct ORDER BY value, so
    /// every row of a tied group shares one value and the counter does not skip
    /// over group sizes the way `RANK` does.
    #[tokio::test]
    async fn test_partitioned_topk_dense_rank_emits_rank_column() -> Result<()> {
        let dr_field = Arc::new(Field::new("dr", DataType::UInt64, false));
        let (schema, mut state) =
            build_emitting(PartitionedTopKDenseRank::try_new, 2, Arc::clone(&dr_field))?;

        // pk=1 vals 10, 10, 20, 30: the 2 distinct-smallest are 10 and 20, so
        //   DENSE_RANKs are 10→1, 10→1, 20→2 and 30 is dropped. Note RANK would
        //   have given the 20 rank 3, not 2.
        // pk=2 vals 7, 7:          one distinct value, both dense rank 1.
        state.insert_batch(&pk_val_batch(
            &schema,
            vec![1, 1, 1, 1, 2, 2],
            vec![10, 10, 20, 30, 7, 7],
        )?)?;

        let results: Vec<_> = state.emit()?.try_collect().await?;
        assert_eq!(results[0].schema().field(2), dr_field.as_ref());
        assert_batches_eq!(
            &[
                "+----+-----+----+",
                "| pk | val | dr |",
                "+----+-----+----+",
                "| 1  | 10  | 1  |",
                "| 1  | 10  | 1  |",
                "| 1  | 20  | 2  |",
                "| 2  | 7   | 1  |",
                "| 2  | 7   | 1  |",
                "+----+-----+----+",
            ],
            &results
        );
        Ok(())
    }

    /// DENSE_RANK groups accumulate across batches, and a group's rows can come
    /// from several source batches — each gathered separately at emit time. The
    /// rank must be per *group*, not per gathered batch.
    #[tokio::test]
    async fn test_partitioned_topk_dense_rank_emits_rank_across_batches() -> Result<()> {
        let dr_field = Arc::new(Field::new("dr", DataType::UInt64, false));
        let (schema, mut state) =
            build_emitting(PartitionedTopKDenseRank::try_new, 2, Arc::clone(&dr_field))?;

        // Both groups (10 and 20) collect a row from each of the two batches.
        state.insert_batch(&pk_val_batch(&schema, vec![1, 1], vec![20, 10])?)?;
        state.insert_batch(&pk_val_batch(&schema, vec![1, 1], vec![10, 20])?)?;

        let results: Vec<_> = state.emit()?.try_collect().await?;
        assert_batches_eq!(
            &[
                "+----+-----+----+",
                "| pk | val | dr |",
                "+----+-----+----+",
                "| 1  | 10  | 1  |",
                "| 1  | 10  | 1  |",
                "| 1  | 20  | 2  |",
                "| 1  | 20  | 2  |",
                "+----+-----+----+",
            ],
            &results
        );
        Ok(())
    }

    /// DENSE_RANK-specific: heavy ties within a batch. All rows at each
    /// distinct ob value must be kept, in one group per distinct ob.
    ///
    /// vals per partition (sorted logically):
    ///   pk=1: 1, 1, 1, 2, 2, 3, 3, 3, 4
    ///   distinct-top-2 = {1, 2} → all 5 rows at those values retained.
    #[tokio::test]
    async fn test_partitioned_topk_dense_rank_heavy_ties_coalesced() -> Result<()> {
        let (schema, mut state) = build_partitioned_topk_dense_rank(2)?;

        let batch = pk_val_batch(
            &schema,
            vec![1, 1, 1, 1, 1, 1, 1, 1, 1],
            vec![1, 3, 1, 2, 3, 1, 2, 3, 4],
        )?;
        state.insert_batch(&batch)?;

        let results: Vec<_> = state.emit()?.try_collect().await?;
        assert_batches_eq!(
            &[
                "+----+-----+",
                "| pk | val |",
                "+----+-----+",
                "| 1  | 1   |",
                "| 1  | 1   |",
                "| 1  | 1   |",
                "| 1  | 2   |",
                "| 1  | 2   |",
                "+----+-----+",
            ],
            &results
        );
        Ok(())
    }

    /// Rows tied at the same ob across two source batches must land in the
    /// same group, pointing into two store entries, and emit as a single
    /// contiguous run.
    #[tokio::test]
    async fn test_partitioned_topk_dense_rank_cross_batch_same_key() -> Result<()> {
        let (schema, mut state) = build_partitioned_topk_dense_rank(2)?;

        // Batch 1: pk=1 with ob values {5, 5, 8}. groups after: {5→[..], 8→[..]}.
        state.insert_batch(&pk_val_batch(&schema, vec![1, 1, 1], vec![5, 5, 8])?)?;

        // Batch 2: pk=1 with more 5s and an 8, plus a 20 that's dropped.
        state.insert_batch(&pk_val_batch(&schema, vec![1, 1, 1], vec![5, 8, 20])?)?;

        let results: Vec<_> = state.emit()?.try_collect().await?;
        assert_batches_eq!(
            &[
                "+----+-----+",
                "| pk | val |",
                "+----+-----+",
                "| 1  | 5   |",
                "| 1  | 5   |",
                "| 1  | 5   |",
                "| 1  | 8   |",
                "| 1  | 8   |",
                "+----+-----+",
            ],
            &results
        );
        Ok(())
    }

    /// Refactor guard: the full RANK-style path in one run — multi-partition
    /// per-batch grouping, within-batch bucketing of scattered same-ob rows,
    /// cross-batch append to an existing group, cross-batch new-key insert,
    /// and cross-batch eviction of a whole max group. A group's rows point
    /// into the entries of the batches they arrived in, so the retained rows
    /// must be exactly the K=2 smallest distinct ob values per partition with
    /// all their rows, regardless of arrival order.
    #[tokio::test]
    async fn test_partitioned_topk_dense_rank_multi_batch_multi_partition() -> Result<()>
    {
        let (schema, mut state) = build_partitioned_topk_dense_rank(2)?;

        // Batch 1 interleaves pk=1 and pk=2, with same-ob rows scattered:
        //   pk=1 vals: 10, 20, 10, 20, 10  → {10:[×3], 20:[×2]}
        //   pk=2 vals: 100, 100            → {100:[×2]}
        state.insert_batch(&pk_val_batch(
            &schema,
            vec![1, 2, 1, 1, 2, 1, 1],
            vec![10, 100, 20, 20, 100, 10, 10],
        )?)?;

        // Batch 2:
        //   pk=1 vals: 20, 5, 10 → append a 20, insert 5 (evicts the whole
        //              20 group), append a 10 → retained distinct {5, 10}.
        //   pk=2 vals: 50        → insert 5th... new key, room → {50, 100}.
        state.insert_batch(&pk_val_batch(
            &schema,
            vec![1, 2, 1, 1],
            vec![20, 50, 5, 10],
        )?)?;

        let results: Vec<_> = state.emit()?.try_collect().await?;
        // pk=1: val=5 (×1 from batch 2), val=10 (×3 batch 1 + ×1 batch 2 = ×4).
        //       All 20s dropped (evicted). pk=2: val=50 (×1), val=100 (×2).
        assert_batches_eq!(
            &[
                "+----+-----+",
                "| pk | val |",
                "+----+-----+",
                "| 1  | 5   |",
                "| 1  | 10  |",
                "| 1  | 10  |",
                "| 1  | 10  |",
                "| 1  | 10  |",
                "| 2  | 50  |",
                "| 2  | 100 |",
                "| 2  | 100 |",
                "+----+-----+",
            ],
            &results
        );
        Ok(())
    }

    /// `emit` rebuilds the `interleave` batch slice per chunk, so a
    /// Dictionary column must survive chunk boundaries that change which
    /// source batches are in the slice — including a boundary that falls
    /// *inside* one group entry (the four `v06` rows), whose batch must be
    /// re-registered in the next chunk's slice. `batch_size` is 8, so the
    /// 20 retained rows emit as 8 + 8 + 4, with the second chunk starting
    /// mid-entry and mixing both source batches.
    #[tokio::test]
    async fn test_partitioned_topk_dense_rank_emit_dictionary_spans_chunks() -> Result<()>
    {
        let schema = Arc::new(Schema::new(vec![
            Field::new("pk", DataType::Int32, false),
            Field::new(
                "val",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                false,
            ),
        ]));

        let pk_expr: Arc<dyn PhysicalExpr> = col("pk", schema.as_ref())?;
        let partition_sort_fields = build_sort_fields(
            &[PhysicalSortExpr {
                expr: Arc::clone(&pk_expr),
                options: SortOptions::default(),
            }],
            &schema,
        )?;
        let order_expr = LexOrdering::from([PhysicalSortExpr {
            expr: col("val", schema.as_ref())?,
            options: SortOptions::default(),
        }]);

        let mut state = PartitionedTopKDenseRank::try_new(
            0,
            &schema,
            vec![pk_expr],
            partition_sort_fields,
            order_expr,
            20, // k: large enough to retain every distinct value below
            8,  // batch_size
            &Arc::new(RuntimeEnv::default()),
            &ExecutionPlanMetricsSet::new(),
            None,
        )?;

        let dict_batch = |vals: &[&str]| -> Result<RecordBatch> {
            let mut builder = StringDictionaryBuilder::<Int32Type>::new();
            for v in vals {
                builder.append_value(v);
            }
            Ok(RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int32Array::from(vec![1; vals.len()])),
                    Arc::new(builder.finish()),
                ],
            )?)
        };

        // Two source batches (two distinct `batch_id`s), all under a single
        // partition key; `v06` is one entry of four rows at batch 1.
        state.insert_batch(&dict_batch(&[
            "v00", "v01", "v02", "v03", "v04", "v05", "v06", "v06", "v06", "v06",
        ])?)?;
        state.insert_batch(&dict_batch(&[
            "v10", "v11", "v12", "v13", "v14", "v15", "v16", "v17", "v18", "v19",
        ])?)?;

        let results: Vec<_> = state.emit()?.try_collect().await?;
        assert_eq!(
            results.iter().map(|b| b.num_rows()).collect::<Vec<_>>(),
            vec![8, 8, 4]
        );
        let mut emitted = Vec::new();
        for b in &results {
            let val_col = b.column(1).as_dictionary::<Int32Type>();
            let dict_values = val_col.values().as_string::<i32>();
            for key in val_col.keys().values() {
                emitted.push(dict_values.value(*key as usize).to_string());
            }
        }
        let expected: Vec<String> = [
            "v00", "v01", "v02", "v03", "v04", "v05", "v06", "v06", "v06", "v06", "v10",
            "v11", "v12", "v13", "v14", "v15", "v16", "v17", "v18", "v19",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        assert_eq!(emitted, expected, "rows must emit in ob-sorted order");
        Ok(())
    }

    /// DENSE_RANK-specific: eviction removes the entire max group when
    /// a strictly-smaller distinct ob arrives. Multiple rows at the
    /// evicted key all disappear.
    #[tokio::test]
    async fn test_partitioned_topk_dense_rank_max_group_eviction() -> Result<()> {
        let (schema, mut state) = build_partitioned_topk_dense_rank(2)?;

        // Batch 1: pk=1 with {10, 10, 20, 20}. groups={10→[..], 20→[..]}, at K.
        state.insert_batch(&pk_val_batch(
            &schema,
            vec![1, 1, 1, 1],
            vec![10, 10, 20, 20],
        )?)?;

        // Batch 2: pk=1 with 5 — strictly smaller than max=20, evict entire
        // 20 group; now groups={10, 5}. Then a 30 comes in and is dropped.
        state.insert_batch(&pk_val_batch(&schema, vec![1, 1], vec![5, 30])?)?;

        let results: Vec<_> = state.emit()?.try_collect().await?;
        assert_batches_eq!(
            &[
                "+----+-----+",
                "| pk | val |",
                "+----+-----+",
                "| 1  | 5   |",
                "| 1  | 10  |",
                "| 1  | 10  |",
                "+----+-----+",
            ],
            &results
        );
        Ok(())
    }

    /// Empty input must produce an empty output stream, not panic.
    #[tokio::test]
    async fn test_partitioned_topk_dense_rank_empty_input() -> Result<()> {
        let (_schema, state) = build_partitioned_topk_dense_rank(3)?;
        let results: Vec<_> = state.emit()?.try_collect().await?;
        assert!(results.is_empty(), "empty input → empty output");
        Ok(())
    }

    /// `fetch = 1` retains only the smallest distinct ob per partition,
    /// with all rows at that value kept.
    #[tokio::test]
    async fn test_partitioned_topk_dense_rank_fetch_one() -> Result<()> {
        let (schema, mut state) = build_partitioned_topk_dense_rank(1)?;

        // pk=1 vals: 5, 3, 5, 3, 7 → distinct-top-1 = {3} → both 3s kept.
        // pk=2 vals: 9, 4          → distinct-top-1 = {4} → single 4.
        let batch = pk_val_batch(
            &schema,
            vec![1, 1, 1, 2, 1, 2, 1],
            vec![5, 3, 5, 9, 3, 4, 7],
        )?;
        state.insert_batch(&batch)?;

        let results: Vec<_> = state.emit()?.try_collect().await?;
        assert_batches_eq!(
            &[
                "+----+-----+",
                "| pk | val |",
                "+----+-----+",
                "| 1  | 3   |",
                "| 1  | 3   |",
                "| 2  | 4   |",
                "+----+-----+",
            ],
            &results
        );
        Ok(())
    }

    /// `K > distinct_ob_count` — nothing should be dropped.
    #[tokio::test]
    async fn test_partitioned_topk_dense_rank_k_exceeds_distinct() -> Result<()> {
        let (schema, mut state) = build_partitioned_topk_dense_rank(10)?;

        // Only 3 distinct ob values under pk=1; all rows must be retained.
        let batch = pk_val_batch(&schema, vec![1, 1, 1, 1], vec![5, 3, 3, 7])?;
        state.insert_batch(&batch)?;

        let results: Vec<_> = state.emit()?.try_collect().await?;
        assert_batches_eq!(
            &[
                "+----+-----+",
                "| pk | val |",
                "+----+-----+",
                "| 1  | 3   |",
                "| 1  | 3   |",
                "| 1  | 5   |",
                "| 1  | 7   |",
                "+----+-----+",
            ],
            &results
        );
        Ok(())
    }

    /// `ORDER BY val DESC` — the row-encoded key ordering must reflect
    /// the direction so the "distinct-K best" set is the K *largest*
    /// distinct ob values.
    #[tokio::test]
    async fn test_partitioned_topk_dense_rank_desc_ordering() -> Result<()> {
        let (schema, mut state) = build_partitioned_topk_dense_rank_with_opts(
            2,
            SortOptions {
                descending: true,
                nulls_first: false,
            },
            false,
        )?;

        // pk=1 vals: 10, 5, 8, 12, 10 → distinct-top-2 DESC = {12, 10}
        //   → keep both 10s and 12.
        let batch = pk_val_batch(&schema, vec![1, 1, 1, 1, 1], vec![10, 5, 8, 12, 10])?;
        state.insert_batch(&batch)?;

        let results: Vec<_> = state.emit()?.try_collect().await?;
        assert_batches_eq!(
            &[
                "+----+-----+",
                "| pk | val |",
                "+----+-----+",
                "| 1  | 12  |",
                "| 1  | 10  |",
                "| 1  | 10  |",
                "+----+-----+",
            ],
            &results
        );
        Ok(())
    }

    /// Cross-partition eviction independence — Case-C eviction in one
    /// partition must not affect another partition's state.
    #[tokio::test]
    async fn test_partitioned_topk_dense_rank_partition_independence() -> Result<()> {
        let (schema, mut state) = build_partitioned_topk_dense_rank(2)?;

        // Batch 1: pk=1 fills {10, 20}; pk=2 fills {30, 40}.
        state.insert_batch(&pk_val_batch(
            &schema,
            vec![1, 1, 2, 2],
            vec![10, 20, 30, 40],
        )?)?;

        // Batch 2: pk=1 sees 5 (evicts 20). pk=2 sees 25 (evicts 40).
        // Each partition's Case-C branch is independent.
        state.insert_batch(&pk_val_batch(&schema, vec![1, 2], vec![5, 25])?)?;

        let results: Vec<_> = state.emit()?.try_collect().await?;
        assert_batches_eq!(
            &[
                "+----+-----+",
                "| pk | val |",
                "+----+-----+",
                "| 1  | 5   |",
                "| 1  | 10  |",
                "| 2  | 25  |",
                "| 2  | 30  |",
                "+----+-----+",
            ],
            &results
        );
        Ok(())
    }

    /// NULL sort values exercise the shared encoder's null-ordering
    /// through the row-encoded key byte order. With `ASC NULLS
    /// LAST`, a NULL is the *largest* distinct ob, so a partition with
    /// >= K non-NULL distinct values evicts its NULLs, while a partition
    /// whose only distinct value is NULL still emits it.
    #[tokio::test]
    async fn test_partitioned_topk_dense_rank_nulls_last_ordering() -> Result<()> {
        let (schema, mut state) = build_partitioned_topk_dense_rank_with_opts(
            2,
            SortOptions {
                descending: false,
                nulls_first: false,
            },
            true,
        )?;

        // pk=1 vals: NULL, 10, 20, NULL → distinct-top-2 NULLS LAST = {10, 20}
        // pk=2 vals: NULL               → distinct-top-2            = {NULL}
        // pk=3 vals: 3, 3               → distinct-top-2            = {3}
        let batch = nullable_pk_val_batch(
            &schema,
            vec![1, 1, 1, 1, 2, 3, 3],
            vec![None, Some(10), Some(20), None, None, Some(3), Some(3)],
        )?;
        state.insert_batch(&batch)?;

        let results: Vec<_> = state.emit()?.try_collect().await?;
        assert_batches_eq!(
            &[
                "+----+-----+",
                "| pk | val |",
                "+----+-----+",
                "| 1  | 10  |",
                "| 1  | 20  |",
                "| 2  |     |",
                "| 3  | 3   |",
                "| 3  | 3   |",
                "+----+-----+",
            ],
            &results
        );
        Ok(())
    }

    /// `ASC NULLS FIRST` sorts NULLs *before* every non-NULL value, so a
    /// NULL is the smallest distinct ob and is kept preferentially. Every
    /// row at a retained distinct ob — including all tied NULLs — emits.
    #[tokio::test]
    async fn test_partitioned_topk_dense_rank_nulls_first_ordering() -> Result<()> {
        let (schema, mut state) = build_partitioned_topk_dense_rank_with_opts(
            2,
            SortOptions {
                descending: false,
                nulls_first: true,
            },
            true,
        )?;

        // pk=1 vals: NULL, 5, NULL, 8 → distinct-top-2 NULLS FIRST = {NULL, 5}
        // pk=2 vals: 7, NULL          → distinct-top-2             = {NULL, 7}
        // pk=3 vals: 3, 1             → distinct-top-2             = {1, 3}
        let batch = nullable_pk_val_batch(
            &schema,
            vec![1, 2, 1, 3, 1, 2, 1, 3],
            vec![
                None,
                Some(7),
                Some(5),
                Some(3),
                None,
                None,
                Some(8),
                Some(1),
            ],
        )?;
        state.insert_batch(&batch)?;

        let results: Vec<_> = state.emit()?.try_collect().await?;
        assert_batches_eq!(
            &[
                "+----+-----+",
                "| pk | val |",
                "+----+-----+",
                "| 1  |     |",
                "| 1  |     |",
                "| 1  | 5   |",
                "| 2  |     |",
                "| 2  | 7   |",
                "| 3  | 1   |",
                "| 3  | 3   |",
                "+----+-----+",
            ],
            &results
        );
        Ok(())
    }

    /// Groups from every partition a batch touches share that batch's single
    /// store entry, so it is charged once rather than once per group.
    ///
    /// Dense-rank retains up to K distinct-ob groups per partition and each
    /// can draw rows from the same batch, so charging per group would inflate
    /// the reservation by (partitions × K) — here 6×.
    #[tokio::test]
    async fn test_partitioned_topk_dense_rank_groups_share_one_store_entry() -> Result<()>
    {
        let (schema, mut state) = build_partitioned_topk_dense_rank(3)?;

        // pk=1 retains {1,2,3}, pk=2 retains {10,20,30}: 6 groups, all
        // from this one batch. 4 and 40 lose to the boundary.
        state.insert_batch(&pk_val_batch(
            &schema,
            vec![1, 1, 1, 1, 2, 2, 2, 2],
            vec![1, 2, 3, 4, 10, 20, 30, 40],
        )?)?;

        let store = &state.core.store;
        assert_eq!((store.len(), state.core.live_slots), (1, 6));
        let entry = store.batches.values().next().expect("one entry");
        assert_eq!((entry.batch.num_rows(), entry.uses), (6, 6));
        assert_store_matches_slots(store, 6, &dense_rank_slots(&state), "one batch");
        Ok(())
    }

    /// Evicting the last group referencing an entry must release it, or the
    /// reservation only ever grows.
    #[tokio::test]
    async fn test_partitioned_topk_dense_rank_releases_evicted_batch() -> Result<()> {
        let (schema, mut state) = build_partitioned_topk_dense_rank(2)?;

        state.insert_batch(&pk_val_batch(&schema, vec![1, 1], vec![50, 60])?)?;
        assert_eq!(state.core.store.len(), 1);

        // Both values beat {50, 60}, so every group from the first batch is
        // evicted and only the second batch's entry remains.
        state.insert_batch(&pk_val_batch(&schema, vec![1, 1], vec![5, 6])?)?;

        let ids: Vec<u32> = state.core.store.batches.keys().copied().collect();
        assert_eq!((ids, state.core.live_slots), (vec![1], 2));

        let results: Vec<_> = state.emit()?.try_collect().await?;
        assert_batches_eq!(
            &[
                "+----+-----+",
                "| pk | val |",
                "+----+-----+",
                "| 1  | 5   |",
                "| 1  | 6   |",
                "+----+-----+",
            ],
            &results
        );
        Ok(())
    }

    /// Evicting a group releases each of its rows wherever it lives: rows from
    /// earlier batches give their use back to the store, which frees an entry
    /// once its last row goes, and rows from the batch in flight come off the
    /// local count, since that batch is not in the store yet.
    #[tokio::test]
    async fn test_partitioned_topk_dense_rank_evicts_group_spanning_batches() -> Result<()>
    {
        let (schema, mut state) = build_partitioned_topk_dense_rank(1)?;

        // The 10s group takes two rows from the first batch and one from the
        // second, whose 20 loses to the boundary: two entries, three slots.
        state.insert_batch(&pk_val_batch(&schema, vec![1, 1], vec![10, 10])?)?;
        state.insert_batch(&pk_val_batch(&schema, vec![1, 1], vec![10, 20])?)?;
        assert_eq!((state.core.store.len(), state.core.live_slots), (2, 3));

        // 10 joins the group from the batch in flight, then 5 evicts all four
        // of its rows: two uses back to the first entry, one to the second, and
        // one off the pending count.
        // The trailing 10 loses to the boundary and keeps the batch from
        // falling, so it is visited front to back.
        state.insert_batch(&pk_val_batch(&schema, vec![1, 1, 1], vec![10, 5, 10])?)?;

        // Both earlier entries are freed. This batch's gather holds both of its
        // admissions, one of them still retained.
        let store = &state.core.store;
        let ids: Vec<u32> = store.batches.keys().copied().collect();
        assert_eq!((ids, state.core.live_slots), (vec![2], 1));
        let entry = store.batches.values().next().expect("one entry");
        assert_eq!((entry.batch.num_rows(), entry.uses), (2, 1));

        assert_eq!(pk_val_rows(state.emit()?).await?, vec![(1, 5)]);
        Ok(())
    }

    /// An eviction reuses the boundary group's key buffers, so a short key
    /// replacing a long one must not keep the long one's capacity for the
    /// rest of the partition's life. `size()` stays exact either way, so this
    /// checks the buffers themselves.
    #[tokio::test]
    async fn test_partitioned_topk_dense_rank_replace_max_drops_oversized_key_buffers()
    -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("pk", DataType::Int32, false),
            Field::new("val", DataType::Utf8, false),
        ]));
        let pk_expr: Arc<dyn PhysicalExpr> = col("pk", schema.as_ref())?;
        let partition_ordering = [PhysicalSortExpr {
            expr: Arc::clone(&pk_expr),
            options: SortOptions::default(),
        }];
        let order_expr = LexOrdering::from([PhysicalSortExpr {
            expr: col("val", schema.as_ref())?,
            options: SortOptions::default(),
        }]);
        let mut state = PartitionedTopKDenseRank::try_new(
            0,
            &schema,
            vec![pk_expr],
            build_sort_fields(&partition_ordering, &schema)?,
            order_expr,
            1,
            8,
            &Arc::new(RuntimeEnv::default()),
            &ExecutionPlanMetricsSet::new(),
            None,
        )?;
        let batch = |val: String| -> Result<RecordBatch> {
            Ok(RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int32Array::from(vec![1])),
                    Arc::new(StringArray::from(vec![val])),
                ],
            )?)
        };
        state.insert_batch(&batch("z".repeat(512))?)?;
        // Smaller, so it evicts the long key's group and takes its buffers.
        state.insert_batch(&batch("a".to_string())?)?;
        assert_eq!(state.core.metrics.row_replacements.value(), 1);

        let partition = state.core.partitions.values().next().unwrap();
        for key in partition.keys.iter().chain(partition.groups.keys()) {
            assert!(
                key.capacity() <= 2 * key.len(),
                "a {}-byte key holds {} bytes",
                key.len(),
                key.capacity()
            );
        }
        assert_eq!(state.core.state_bytes, dense_rank_recompute(&state).0);
        Ok(())
    }

    /// `replace_max` removes the boundary key from `groups` and inserts the new
    /// one on every eviction. hashbrown can leave a tombstone each time, so a
    /// long run of evictions against a fixed `k` keys eventually rehashes the
    /// table, which may double it once. `state_bytes` charges the table by
    /// `allocation_size`, so it must still match a recompute after that, and
    /// the table must stay within one doubling of its size after the first
    /// fill.
    ///
    /// Each batch is `k` rows, all below everything seen so far: never more
    /// than `k` rows per partition, so the batch is walked front to back and
    /// every row evicts.
    #[tokio::test]
    async fn test_partitioned_topk_dense_rank_eviction_churn_keeps_table_bounded()
    -> Result<()> {
        const K: usize = 32;
        const BATCHES: i32 = 200;
        let (schema, mut state) = build_partitioned_topk_dense_rank(K)?;
        let mut filled_table = None;
        let mut next = BATCHES * K as i32;
        for _ in 0..BATCHES {
            let vals: Vec<i32> = (0..K as i32).map(|i| next - i).collect();
            next -= K as i32;
            state.insert_batch(&pk_val_batch(&schema, vec![1; K], vals)?)?;
            assert_eq!(state.core.state_bytes, dense_rank_recompute(&state).0);
            let table = state
                .core
                .partitions
                .values()
                .next()
                .unwrap()
                .groups
                .allocation_size();
            let filled = *filled_table.get_or_insert(table);
            assert!(
                table <= 2 * filled,
                "groups table grew from {filled} to {table} bytes"
            );
        }
        assert_eq!(
            state.core.metrics.row_replacements.value(),
            K * (BATCHES as usize - 1),
            "every row after the first batch must evict one"
        );
        Ok(())
    }

    /// For `DENSE_RANK`, `row_replacements` counts the rows evicted, every
    /// row of each evicted group, where `ROW_NUMBER` and `RANK` count
    /// admissions.
    #[tokio::test]
    async fn test_partitioned_topk_dense_rank_row_replacements_counts_evicted_rows()
    -> Result<()> {
        let (schema, mut state) = build_partitioned_topk_dense_rank(2)?;

        // Groups {10: 3 rows, 20: 2 rows} fill K = 2, then 5 evicts the 20s.
        state.insert_batch(&pk_val_batch(
            &schema,
            vec![1; 6],
            vec![10, 10, 10, 20, 20, 5],
        )?)?;
        assert_eq!(state.core.metrics.row_replacements.value(), 2);

        // 1 evicts the 10s, all three of them from the earlier batch.
        state.insert_batch(&pk_val_batch(&schema, vec![1], vec![1])?)?;
        assert_eq!(state.core.metrics.row_replacements.value(), 5);

        assert_eq!(pk_val_rows(state.emit()?).await?, vec![(1, 1), (1, 5)]);
        Ok(())
    }

    /// The mirror of the above: a batch whose every row is rejected must
    /// not be stored at all, and must leave its id to the next batch.
    ///
    /// Nothing references it, so nothing would ever release it — storing
    /// it would pin both the bytes and the batch for the operator's
    /// lifetime.
    #[tokio::test]
    async fn test_partitioned_topk_dense_rank_ignores_fully_rejected_batch() -> Result<()>
    {
        let (schema, mut state) = build_partitioned_topk_dense_rank(2)?;

        state.insert_batch(&pk_val_batch(&schema, vec![1, 1], vec![5, 6])?)?;
        let first_bytes = state.core.store.batches_size;

        // At K=2 with {5, 6} tracked, both values lose to the boundary.
        state.insert_batch(&pk_val_batch(&schema, vec![1, 1], vec![50, 60])?)?;

        let store = &state.core.store;
        assert_eq!((store.len(), state.core.live_slots), (1, 2));
        assert_eq!(store.batches_size, first_bytes);
        assert_eq!(store.next_batch_id(), 1, "the rejected batch took an id");
        Ok(())
    }

    /// `keys` must grow on demand rather than reserve K slots when a
    /// partition is first seen. `size()` charges `keys.capacity()`, so
    /// eager sizing reserves O(partitions * K) for slots that never hold
    /// a key — enough to fail a memory limit on a high-cardinality input
    /// whose partitions each keep a handful of distinct values.
    #[tokio::test]
    async fn test_partitioned_topk_dense_rank_heap_grows_on_demand() -> Result<()> {
        const K: usize = 512;
        const PARTITIONS: usize = 64;
        let (schema, mut state) = build_partitioned_topk_dense_rank(K)?;

        // One row per partition: every partition holds exactly one
        // distinct ob value, K - 1 slots short of capacity.
        let pks: Vec<i32> = (0..PARTITIONS as i32).collect();
        let vals = pks.clone();
        state.insert_batch(&pk_val_batch(&schema, pks, vals)?)?;

        let partitions = &state.core.partitions;
        assert_eq!(partitions.len(), PARTITIONS);
        let heap_slots: usize = partitions.values().map(|s| s.keys.capacity()).sum();
        // Eager `with_capacity(K)` would reserve PARTITIONS * K = 32768.
        assert!(
            heap_slots <= PARTITIONS * 8,
            "reserved {heap_slots} heap slots to hold {PARTITIONS} keys"
        );
        Ok(())
    }

    /// The encoded partition keys the partition map owns are long-lived heap
    /// allocations `size()` must charge: they persist for the operator's
    /// life yet belong to no group. With numerous or wide partition keys
    /// they are the larger term.
    #[tokio::test]
    async fn test_partitioned_topk_dense_rank_size_charges_partition_keys() -> Result<()>
    {
        const PARTITIONS: usize = 64;
        const KEY_WIDTH: usize = 1024;

        let schema = Arc::new(Schema::new(vec![
            Field::new("pk", DataType::Utf8, false),
            Field::new("val", DataType::Int32, false),
        ]));
        let pk_expr: Arc<dyn PhysicalExpr> = col("pk", schema.as_ref())?;
        let partition_sort_fields = build_sort_fields(
            &[PhysicalSortExpr {
                expr: Arc::clone(&pk_expr),
                options: SortOptions::default(),
            }],
            &schema,
        )?;
        let order_expr = LexOrdering::from([PhysicalSortExpr {
            expr: col("val", schema.as_ref())?,
            options: SortOptions::default(),
        }]);
        let mut state = PartitionedTopKDenseRank::try_new(
            0,
            &schema,
            vec![pk_expr],
            partition_sort_fields,
            order_expr,
            4,
            8, // batch_size
            &Arc::new(RuntimeEnv::default()),
            &ExecutionPlanMetricsSet::new(),
            None,
        )?;

        // One row per partition, each with a wide key.
        let pks: Vec<String> = (0..PARTITIONS)
            .map(|i| format!("{}{i:04}", "p".repeat(KEY_WIDTH - 4)))
            .collect();
        let vals: Vec<i32> = (0..PARTITIONS as i32).collect();
        state.insert_batch(&RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(pks)),
                Arc::new(Int32Array::from(vals)),
            ],
        )?)?;
        assert_eq!(state.core.partitions.len(), PARTITIONS);

        // Exact, so the keys are charged once: dropping the term or charging
        // it twice both fail, and at this width either is ~64 KiB of a
        // reservation that a bounded pool would feel.
        let key_bytes: usize = state.core.partitions.keys().map(Vec::len).sum();
        assert!(key_bytes >= PARTITIONS * KEY_WIDTH, "key bytes {key_bytes}");
        assert_eq!(state.core.index_bytes, key_bytes);
        assert_eq!(state.size(), dense_rank_expected_size(&state));
        Ok(())
    }

    /// A group admitted and then evicted within the *same* `insert_batch`
    /// call: the batch is still pending (not yet handed to the store), so
    /// releasing it must decrement the in-flight use count rather than call
    /// `unuse` on an unregistered id.
    ///
    /// Descending values at K=1 make every row a new minimum, so each one
    /// evicts the group the row before it admitted.
    #[tokio::test]
    async fn test_partitioned_topk_dense_rank_evicts_same_call_group() -> Result<()> {
        let (schema, mut state) = build_partitioned_topk_dense_rank(1)?;

        // The trailing 40 ends the batch above its start, so it is visited
        // front to back and every falling value evicts the one before it.
        let mut vals: Vec<i32> = (0..32).rev().collect();
        vals.push(40);
        state.insert_batch(&pk_val_batch(&schema, vec![1; 33], vals)?)?;

        // All 32 rows were admitted and 31 evicted again, so the gather was
        // compacted down to the one survivor.
        let store = &state.core.store;
        assert_eq!(
            (store.len(), state.core.live_slots, store.total_rows),
            (1, 1, 1)
        );
        assert_store_matches_slots(store, 1, &dense_rank_slots(&state), "one batch");

        let results: Vec<_> = state.emit()?.try_collect().await?;
        assert_batches_eq!(
            &[
                "+----+-----+",
                "| pk | val |",
                "+----+-----+",
                "| 1  | 0   |",
                "+----+-----+",
            ],
            &results
        );
        Ok(())
    }

    /// A batch whose ORDER BY values fall is visited back to front, so it
    /// evicts nothing: front to back, every row would evict the one before.
    #[tokio::test]
    async fn test_partitioned_topk_dense_rank_falling_batch_evicts_nothing() -> Result<()>
    {
        let (schema, mut state) = build_partitioned_topk_dense_rank(2)?;

        let vals: Vec<i32> = (0..1000).rev().collect();
        state.insert_batch(&pk_val_batch(&schema, vec![1; 1000], vals)?)?;
        assert_eq!(state.core.metrics.row_replacements.value(), 0);

        assert_eq!(pk_val_rows(state.emit()?).await?, vec![(1, 0), (1, 1)]);
        Ok(())
    }

    /// Previously seen partitions can make the average small even when the
    /// next batch is concentrated in one partition.
    #[tokio::test]
    async fn test_partitioned_topk_dense_rank_falling_batch_over_many_partitions()
    -> Result<()> {
        let (schema, mut state) = build_partitioned_topk_dense_rank(1)?;
        state.insert_batch(&pk_val_batch(&schema, vec![1, 2, 3, 4], vec![100; 4])?)?;

        state.insert_batch(&pk_val_batch(&schema, vec![1; 4], vec![4, 3, 2, 1])?)?;
        assert_eq!(state.core.metrics.row_replacements.value(), 1);

        let rows = pk_val_rows(state.emit()?).await?;
        assert_eq!(rows, vec![(1, 1), (2, 100), (3, 100), (4, 100)]);
        Ok(())
    }

    /// A batch sorted by partition key, each partition's best row first, is
    /// walked front to back even though its last row ranks above its first:
    /// those rows belong to different partitions.
    #[tokio::test]
    async fn test_partitioned_topk_dense_rank_rising_runs_across_partitions() -> Result<()>
    {
        let (schema, mut state) = build_partitioned_topk_dense_rank(1)?;

        let pks: Vec<i32> = [1; 500].into_iter().chain([2; 500]).collect();
        let vals: Vec<i32> = (1000..1500).chain(0..500).collect();
        state.insert_batch(&pk_val_batch(&schema, pks, vals)?)?;
        assert_eq!(state.core.metrics.row_replacements.value(), 0);

        let rows = pk_val_rows(state.emit()?).await?;
        assert_eq!(rows, vec![(1, 1000), (2, 0)]);
        Ok(())
    }

    /// Interleaved partitions whose values fall at different levels are
    /// walked back to front, although the last row ranks below the first.
    #[tokio::test]
    async fn test_partitioned_topk_dense_rank_falling_partitions_at_different_levels()
    -> Result<()> {
        let (schema, mut state) = build_partitioned_topk_dense_rank(1)?;

        let pks: Vec<i32> = (0..1000).map(|i| 1 + i % 2).collect();
        let vals: Vec<i32> = (0..1000)
            .map(|i| if i % 2 == 0 { 1000 - i } else { 5000 - i })
            .collect();
        state.insert_batch(&pk_val_batch(&schema, pks, vals)?)?;
        assert_eq!(state.core.metrics.row_replacements.value(), 0);

        let rows = pk_val_rows(state.emit()?).await?;
        assert_eq!(rows, vec![(1, 2), (2, 4001)]);
        Ok(())
    }

    /// One retained group must pin only its own rows, not the batches they
    /// arrived in.
    ///
    /// Regression for the operator pinning every whole input batch any
    /// retained row came from: batch `j` gives every partition `p` a pair of
    /// rows at `|j - p|`, so partition `p` keeps improving until batch `p` and
    /// is then fixed at the pair of zeros. Every batch therefore keeps two live
    /// rows forever while its others are evicted, and the store pinned all
    /// `B` batches — `2B²` rows — to retain `2B`. Gathering alone would still
    /// pin `~B²` admitted rows, so this needs compaction as well.
    #[tokio::test]
    async fn test_partitioned_topk_dense_rank_store_bounded_when_survivors_spread()
    -> Result<()> {
        const B: i32 = 64;
        // `id` is unique across the input and is not ordered on, so the two
        // survivors of a partition, equal in `(pk, val)`, are still told apart.
        let schema = Arc::new(Schema::new(vec![
            Field::new("pk", DataType::Int32, false),
            Field::new("val", DataType::Int32, false),
            Field::new("id", DataType::Int32, false),
        ]));
        let pk_expr: Arc<dyn PhysicalExpr> = col("pk", schema.as_ref())?;
        let partition_sort_fields = build_sort_fields(
            &[PhysicalSortExpr {
                expr: Arc::clone(&pk_expr),
                options: SortOptions::default(),
            }],
            &schema,
        )?;
        let order_expr = LexOrdering::from([PhysicalSortExpr {
            expr: col("val", schema.as_ref())?,
            options: SortOptions::default(),
        }]);
        let mut state = PartitionedTopKDenseRank::try_new(
            0,
            &schema,
            vec![pk_expr],
            partition_sort_fields,
            order_expr,
            1,
            8, // batch_size
            &Arc::new(RuntimeEnv::default()),
            &ExecutionPlanMetricsSet::new(),
            None,
        )?;

        let id = |j: i32, i: i32| j * 2 * B + i;
        for j in 0..B {
            let pks: Vec<i32> = (0..2 * B).map(|i| i / 2).collect();
            let vals: Vec<i32> = (0..2 * B).map(|i| (j - i / 2).abs()).collect();
            let ids: Vec<i32> = (0..2 * B).map(|i| id(j, i)).collect();
            state.insert_batch(&RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int32Array::from(pks)),
                    Arc::new(Int32Array::from(vals)),
                    Arc::new(Int32Array::from(ids)),
                ],
            )?)?;
            assert!(
                state.core.store.total_rows
                    <= STORE_COMPACTION_RATIO * state.core.live_slots,
                "batch {j}: store holds {} rows for {} retained",
                state.core.store.total_rows,
                state.core.live_slots
            );
        }
        assert_eq!(state.core.live_slots, 2 * B as usize);

        // Compaction rewrote every slot's coordinates, so the rows emit
        // resolves are the check that it repointed them: a slot left at a
        // pre-compaction coordinate would surface some other row. Partition
        // `p`'s survivors are the pair batch `p` gave it, rows `2p` and
        // `2p + 1`, compared as a set: a batch visited back to front stores
        // its tied rows reversed.
        let batches: Vec<RecordBatch> = state.emit()?.try_collect().await?;
        let mut rows = Vec::new();
        for b in &batches {
            let [pk, val, id] =
                [0, 1, 2].map(|c| b.column(c).as_primitive::<Int32Type>());
            for i in 0..b.num_rows() {
                rows.push((pk.value(i), val.value(i), id.value(i)));
            }
        }
        let expected: Vec<(i32, i32, i32)> = (0..B)
            .flat_map(|p| [(p, 0, id(p, 2 * p)), (p, 0, id(p, 2 * p + 1))])
            .collect();
        for ties in rows.chunk_by_mut(|a, b| a.0 == b.0) {
            ties.sort_unstable();
        }
        assert_eq!(rows, expected);
        Ok(())
    }

    /// The reservation must clear a *bounded* memory pool when retained rows
    /// spread thinly across input batches — the shape that made this operator
    /// pin its input.
    ///
    /// The shape of the test above at `B = 256`: every batch keeps two rows
    /// forever while the rest are evicted, so pinning whole batches needs all
    /// `B` of them, about 300x one batch, where the fix holds about 40x — fixed
    /// per-partition overhead, already reached after the first batch. As in
    /// the sibling pool tests, the limit is derived from one input batch
    /// rather than a byte constant, so only that ratio has to hold.
    #[tokio::test]
    async fn test_partitioned_topk_dense_rank_runs_under_bounded_memory_pool()
    -> Result<()> {
        const B: i32 = 256;

        let schema = pk_val_schema(false);
        let pks: Vec<i32> = (0..B).flat_map(|p| [p, p]).collect();
        let vals = |j: i32| -> Vec<i32> {
            (0..B)
                .flat_map(|p| {
                    let v = (j - p).abs();
                    [v, v]
                })
                .collect()
        };

        // 80 batches: ~2x what the operator holds, ~4x short of what pinning
        // every batch needed.
        let batch_bytes =
            get_record_batch_memory_size(&pk_val_batch(&schema, pks.clone(), vals(0))?);
        let limit = 80 * batch_bytes;
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(limit)))
            .build_arc()?;

        let (schema, mut state) =
            build_partitioned_topk_dense_rank_with_runtime(1, &runtime)?;

        let mut after_first = 0;
        for j in 0..B {
            let batch = pk_val_batch(&schema, pks.clone(), vals(j))?;
            state.insert_batch(&batch).map_err(|e| {
                exec_datafusion_err!(
                    "batch {j} of {B} failed under a {limit}-byte pool: {e}"
                )
            })?;
            if j == 0 {
                after_first = state.size();
            }
        }

        // Flat, not merely under the limit: every partition holds two rows
        // throughout, so the later batches must not have added retention. The
        // 2x slack absorbs compaction's chunking, not a batch's worth of
        // pinned rows per batch.
        assert!(
            state.size() <= after_first * 2,
            "retention grew from {after_first} to {} bytes across {B} batches; \
             it tracks the input rather than the rows retained",
            state.size()
        );

        // A pool that was never pressed proves nothing, so pin down what the
        // operator produced: each partition's pair of zeros.
        let expected: Vec<(i32, i32)> = (0..B).flat_map(|p| [(p, 0), (p, 0)]).collect();
        assert_eq!(sorted_pk_val(state.emit()?).await?, expected);
        Ok(())
    }

    /// Emitting must fit in the pool that accumulation fit in, however many
    /// rows one tied group holds.
    ///
    /// Regression for emit collecting a `(StoreRef, u64)` pair per retained
    /// row, plus the ranking value, before the first chunk: `N` identical
    /// `(Int32, Int32)` rows, all one group, accumulate as about 16 bytes a
    /// row — the gathered payload and one 8-byte slot — while that emit
    /// reserved the payload plus 24 bytes a row, so a pool that admitted
    /// every batch then failed `emit()`. The pool is sized from what
    /// accumulation itself reached, with a quarter to spare, so only that
    /// ratio has to hold. `N` is a power of two so the group's row list ends
    /// at exactly its length, with no doubling slack for emit to borrow.
    #[tokio::test]
    async fn test_partitioned_topk_dense_rank_emit_fits_pool_of_all_ties() -> Result<()> {
        const BATCH: usize = 8192;
        const BATCHES: usize = 16;
        let dr_field = Arc::new(Field::new("dr", DataType::UInt64, false));
        let build = |runtime: &Arc<RuntimeEnv>| {
            build_pk_val_state(
                PartitionedTopKDenseRank::try_new,
                1,
                SortOptions::default(),
                false,
                runtime,
                Some(Arc::clone(&dr_field)),
            )
        };
        let insert_all =
            |schema: &Arc<Schema>, state: &mut PartitionedTopKDenseRank| -> Result<()> {
                for _ in 0..BATCHES {
                    state.insert_batch(&pk_val_batch(
                        schema,
                        vec![0; BATCH],
                        vec![0; BATCH],
                    )?)?;
                }
                Ok(())
            };

        let (schema, mut unbounded) = build(&Arc::new(RuntimeEnv::default()))?;
        insert_all(&schema, &mut unbounded)?;
        assert_eq!(unbounded.core.live_slots, BATCH * BATCHES);
        let limit = unbounded.size() * 5 / 4;

        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(limit)))
            .build_arc()?;
        let (schema, mut state) = build(&runtime)?;
        insert_all(&schema, &mut state)?;
        let stream = state.emit().map_err(|e| {
            exec_datafusion_err!("emit failed under a {limit}-byte pool: {e}")
        })?;
        let batches: Vec<RecordBatch> = stream.try_collect().await?;

        // Every row, each at dense rank 1.
        let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(rows, BATCH * BATCHES);
        for b in &batches {
            let dr = b.column(2).as_primitive::<UInt64Type>();
            assert!(dr.values().iter().all(|&r| r == 1));
        }
        Ok(())
    }

    /// `(pk Int32, ob Int32, val Dictionary<Int8, Utf8>)`. An `Int8` key
    /// addresses 128 values, so a chunk interleaved out of batches whose
    /// dictionaries differ can reference more values than its key can address.
    fn int8_dict_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("pk", DataType::Int32, false),
            Field::new("ob", DataType::Int32, false),
            Field::new(
                "val",
                DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8)),
                false,
            ),
        ]))
    }

    fn int8_dict_batch(
        schema: &SchemaRef,
        rows: &[(i32, i32, String)],
    ) -> Result<RecordBatch> {
        let mut val = StringDictionaryBuilder::<Int8Type>::new();
        for (_, _, v) in rows {
            val.append_value(v);
        }
        Ok(RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                Arc::new(Int32Array::from_iter_values(rows.iter().map(|r| r.0))),
                Arc::new(Int32Array::from_iter_values(rows.iter().map(|r| r.1))),
                Arc::new(val.finish()),
            ],
        )?)
    }

    /// A state built by `ctor` over [`int8_dict_schema`], partitioned by `pk`,
    /// ordered by `ob ASC`, with `batch_size` 256, emitting its ranking value
    /// as a fourth column.
    fn build_int8_dict_state<T>(ctor: StateCtor<T>, k: usize) -> Result<(SchemaRef, T)> {
        let schema = int8_dict_schema();
        let pk_expr = col("pk", schema.as_ref())?;
        let pk_sort_expr = PhysicalSortExpr {
            expr: Arc::clone(&pk_expr),
            options: SortOptions::default(),
        };
        let ob_sort_expr = PhysicalSortExpr {
            expr: col("ob", schema.as_ref())?,
            options: SortOptions::default(),
        };
        let rk: FieldRef = Arc::new(Field::new("rk", DataType::UInt64, false));
        let state = ctor(
            0,
            &schema,
            vec![pk_expr],
            build_sort_fields(&[pk_sort_expr], &schema)?,
            LexOrdering::from([ob_sort_expr]),
            k,
            256,
            &Arc::new(RuntimeEnv::default()),
            &ExecutionPlanMetricsSet::new(),
            Some(partitioned_topk_output_schema(&schema, Some(&rk))),
        )?;
        Ok((schema, state))
    }

    /// Every output row of `stream` as `(pk, ob, val, ranking value)`, after
    /// checking each chunk fits `batch_size` and kept the payload's type.
    async fn collect_int8_dict_rows(
        stream: SendableRecordBatchStream,
    ) -> Result<Vec<(i32, i32, String, u64)>> {
        let batches: Vec<RecordBatch> = stream.try_collect().await?;
        let mut rows = vec![];
        for batch in &batches {
            assert!(batch.num_rows() <= 256);
            assert_eq!(
                batch.schema().field(2).data_type(),
                int8_dict_schema().field(2).data_type()
            );
            let pk = batch.column(0).as_primitive::<Int32Type>();
            let ob = batch.column(1).as_primitive::<Int32Type>();
            let val = arrow::compute::cast(batch.column(2), &DataType::Utf8)?;
            let val = val.as_string::<i32>();
            let rk = batch.column(3).as_primitive::<UInt64Type>();
            for i in 0..batch.num_rows() {
                rows.push((
                    pk.value(i),
                    ob.value(i),
                    val.value(i).to_string(),
                    rk.value(i),
                ));
            }
        }
        Ok(rows)
    }

    /// Compaction and emit interleave rows from many store batches into one
    /// chunk. With an `Int8` dictionary payload whose batches hold disjoint
    /// values, the chunk can reference more values than an `Int8` key
    /// addresses (`DictionaryKeyOverflowError`), so it must be split rather
    /// than fail the query.
    ///
    /// Each batch is one partition with its own 96 values, so any 256-row
    /// chunk of two partitions' 128 survivors references 192: every compaction
    /// chunk and every output chunk overflows, whatever order the partitions
    /// are walked in. Each batch's 128 fillers and the 128 rows that evict
    /// them are stored along with its 128 survivors, so the store compacts.
    /// Partition 0 keeps 100 rows, so split halves do not line up with
    /// partition boundaries and carry different ranking values.
    macro_rules! int8_dict_overflow_splits_chunks {
        ($name:ident, $ctor:expr) => {
            #[tokio::test]
            async fn $name() -> Result<()> {
                const PARTITIONS: i32 = 6;
                let len = |p: i32| if p == 0 { 100 } else { 128 };
                let (schema, mut state) = build_int8_dict_state($ctor, 128)?;
                for p in 0..PARTITIONS {
                    let bases = if p == 0 { vec![0] } else { vec![2000, 1000, 0] };
                    let rows: Vec<_> = bases
                        .into_iter()
                        .flat_map(|base| {
                            (0..len(p))
                                .map(move |j| (p, base + j, format!("p{p}_{}", j % 96)))
                        })
                        .collect();
                    state.insert_batch(&int8_dict_batch(&schema, &rows)?)?;
                }
                // Ids beyond one per input batch went to compacted chunks.
                assert!(
                    state.core.store.next_id > PARTITIONS as u32,
                    "the store never compacted"
                );

                let got = collect_int8_dict_rows(state.emit()?).await?;
                let want: Vec<_> = (0..PARTITIONS)
                    .flat_map(|p| {
                        (0..len(p)).map(move |j| {
                            (p, j, format!("p{p}_{}", j % 96), j as u64 + 1)
                        })
                    })
                    .collect();
                assert_eq!(got, want);
                Ok(())
            }
        };
    }
    int8_dict_overflow_splits_chunks!(
        test_partitioned_topk_int8_dict_overflow_splits_chunks,
        PartitionedTopK::try_new
    );
    int8_dict_overflow_splits_chunks!(
        test_partitioned_topk_rank_int8_dict_overflow_splits_chunks,
        PartitionedTopKRank::try_new
    );
    int8_dict_overflow_splits_chunks!(
        test_partitioned_topk_dense_rank_int8_dict_overflow_splits_chunks,
        PartitionedTopKDenseRank::try_new
    );

    /// The back-to-front walk visits a batch's ties in reverse, which decides
    /// which tied rows land in the first output chunk. Here forward order
    /// would put 96 distinct values in that chunk and reverse order puts 144,
    /// more than an `Int8` key addresses, so the chunk must be split rather
    /// than fail the query. Every stored row is live, so nothing compacts.
    #[tokio::test]
    async fn test_partitioned_topk_dense_rank_reverse_walk_splits_overflowing_chunk()
    -> Result<()> {
        let (schema, mut state) =
            build_int8_dict_state(PartitionedTopKDenseRank::try_new, 1)?;
        let first: Vec<_> = (0..128).map(|j| (1, 0, format!("v{}", j % 96))).collect();
        // The last two rows fall within partition 3, so the batch is walked
        // back to front.
        let mut second: Vec<_> = (0..254)
            .map(|j| {
                let v = if j < 128 { j % 48 } else { 96 + (j - 128) % 48 };
                (2, 0, format!("v{v}"))
            })
            .collect();
        second.extend([(3, 1, "x".to_string()), (3, 0, "y".to_string())]);
        state.insert_batch(&int8_dict_batch(&schema, &first)?)?;
        state.insert_batch(&int8_dict_batch(&schema, &second)?)?;

        let mut got = collect_int8_dict_rows(state.emit()?).await?;
        let mut want: Vec<_> = first
            .into_iter()
            .chain(second.into_iter().take(254))
            .chain([(3, 0, "y".to_string())])
            .map(|(p, o, v)| (p, o, v, 1))
            .collect();
        got.sort();
        want.sort();
        assert_eq!(got, want);
        Ok(())
    }

    const WIDE_PAYLOAD_PARTITIONS: i32 = 64;

    /// Batch `j` of the survivors-spread shape: one row per partition `p` with
    /// `ob = |j - p|`, so every batch keeps a few winners and pins the rest of
    /// its rows, and the store compacts every few batches. Each row carries a
    /// 1 KB string, so the store's bytes dwarf the per-partition state.
    fn wide_payload_batch(schema: &SchemaRef, j: i32) -> Result<RecordBatch> {
        let pks: Vec<i32> = (0..WIDE_PAYLOAD_PARTITIONS).collect();
        let obs: Vec<i32> = pks.iter().map(|p| (j - p).abs()).collect();
        let s = StringArray::from_iter_values(pks.iter().map(|_| "x".repeat(1024)));
        Ok(RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                Arc::new(Int32Array::from(pks)),
                Arc::new(Int32Array::from(obs)),
                Arc::new(s),
            ],
        )?)
    }

    /// Compaction builds the new store while the old one is still held, so
    /// the pool must see both at once rather than only the store before and
    /// the store after: at every compacting insert, the peak reservation
    /// covers the store as it was plus the chunks that replace it.
    #[tokio::test]
    async fn test_partitioned_topk_compaction_reserves_old_and_new_store() -> Result<()> {
        use datafusion_execution::memory_pool::{MemoryPool, PeakRecordingPool};

        let pool = Arc::new(PeakRecordingPool::new(Arc::new(GreedyMemoryPool::new(
            usize::MAX,
        ))));
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::clone(&pool) as Arc<dyn MemoryPool>)
            .build_arc()?;
        let (schema, mut state) = build_wide_payload_dense_rank(&runtime)?;
        let mut compactions = 0;
        for j in 0..WIDE_PAYLOAD_PARTITIONS {
            let store_before = state.core.store.size();
            let next_id_before = state.core.store.next_id;
            pool.reset_peak();
            state.insert_batch(&wide_payload_batch(&schema, j)?)?;
            // The gather takes one id; any more went to compacted chunks.
            if state.core.store.next_id > next_id_before + 1 {
                compactions += 1;
                let new_store = state.core.store.batches_size;
                // This batch's gather joined the old store before it compacted.
                let gathered = state.core.admitted_rows.len() * 1024;
                assert!(
                    pool.peak_reserved() >= store_before + gathered + new_store,
                    "batch {j}: peak {} below the old store {store_before} and \
                     {gathered} gathered plus the new one {new_store}",
                    pool.peak_reserved()
                );
            }
        }
        assert!(compactions > 0, "the store never compacted");
        Ok(())
    }

    /// Repeated values at the end of a falling batch do not hide that it falls.
    /// A partition whose values all tie does not fall, so it keeps its order.
    #[tokio::test]
    async fn test_partitioned_topk_dense_rank_falling_batch_ends_in_tie() -> Result<()> {
        let (schema, mut state) = build_partitioned_topk_dense_rank(2)?;
        let vals: Vec<i32> = (0..1000).rev().map(|i| i / 2).collect();
        state.insert_batch(&pk_val_batch(&schema, vec![1; 1000], vals)?)?;
        assert_eq!(state.core.metrics.row_replacements.value(), 0);
        assert_eq!(
            pk_val_rows(state.emit()?).await?,
            vec![(1, 0), (1, 0), (1, 1), (1, 1)]
        );

        let (schema, mut state) = build_partitioned_topk_dense_rank(2)?;
        state.insert_batch(&pk_val_batch(&schema, vec![1; 1000], vec![7; 1000])?)?;
        assert_eq!(state.core.admitted_rows, (0..1000).collect::<Vec<u32>>());
        Ok(())
    }

    /// `DENSE_RANK` with `K = 1`, partitioned by `pk` and ordered by `ob DESC`,
    /// over `(pk Int32, ob Int32, s)` with `s` of type `payload`, in
    /// `batch_size` 256 chunks.
    fn build_payload_dense_rank(
        payload: DataType,
    ) -> Result<(SchemaRef, PartitionedTopKDenseRank)> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("pk", DataType::Int32, false),
            Field::new("ob", DataType::Int32, false),
            Field::new("s", payload, true),
        ]));
        let state = PartitionedTopKDenseRank::try_new(
            0,
            &schema,
            vec![col("pk", schema.as_ref())?],
            build_sort_fields(
                &[PhysicalSortExpr {
                    expr: col("pk", schema.as_ref())?,
                    options: SortOptions::default(),
                }],
                &schema,
            )?,
            LexOrdering::from([PhysicalSortExpr {
                expr: col("ob", schema.as_ref())?,
                options: SortOptions {
                    descending: true,
                    nulls_first: true,
                },
            }]),
            1,
            256,
            &Arc::new(RuntimeEnv::default()),
            &ExecutionPlanMetricsSet::new(),
            None,
        )?;
        Ok((schema, state))
    }

    /// Rows `start..start + n`: `ob = i`, and `pk` pseudo-random in `0..4096`, so
    /// that later batches thin earlier ones out and the store compacts.
    fn payload_rows(start: i32, n: i32) -> (Vec<i32>, Vec<i32>) {
        let ob: Vec<i32> = (start..start + n).collect();
        let pk = ob.iter().map(|&i| {
            let i = i64::from(i);
            (i * i % 1_000_003 * 48_271 % 1_000_003 % 4096) as i32
        });
        (pk.collect(), ob)
    }

    /// A 1,024-row batch of [`payload_rows`] whose payload is `payload` over
    /// the values `value-number-{i}`, the values a fresh array each batch, or
    /// `shared` if given.
    fn dictionary_payload_batch(
        schema: &SchemaRef,
        start: i32,
        payload: fn(ArrayRef) -> ArrayRef,
        shared: Option<&ArrayRef>,
    ) -> Result<RecordBatch> {
        use arrow::array::{DictionaryArray, StringViewArray};
        let (pk, ob) = payload_rows(start, 1024);
        let values: ArrayRef = match shared {
            Some(values) => Arc::clone(values),
            None => Arc::new(StringViewArray::from_iter_values(
                ob.iter().map(|i| format!("value-number-{i}")),
            )),
        };
        let keys = Int32Array::from_iter_values(0..1024);
        let dictionary: ArrayRef = Arc::new(DictionaryArray::try_new(keys, values)?);
        Ok(RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                Arc::new(Int32Array::from(pk)),
                Arc::new(Int32Array::from(ob)),
                payload(dictionary),
            ],
        )?)
    }

    fn view_dictionary(dictionary: ArrayRef) -> ArrayRef {
        dictionary
    }

    fn struct_of_view_dictionary(dictionary: ArrayRef) -> ArrayRef {
        let field = Arc::new(Field::new("d", dictionary.data_type().clone(), true));
        Arc::new(arrow::array::StructArray::from(vec![(field, dictionary)]))
    }

    /// A one-element list per row.
    fn list_of_view_dictionary(dictionary: ArrayRef) -> ArrayRef {
        let field = Arc::new(Field::new_list_field(dictionary.data_type().clone(), true));
        let offsets = arrow::buffer::OffsetBuffer::from_lengths(std::iter::repeat_n(
            1,
            dictionary.len(),
        ));
        Arc::new(arrow::array::ListArray::new(
            field, offsets, dictionary, None,
        ))
    }

    /// Compaction must keep a chunk's dictionaries to the values its rows use
    /// where `interleave` concatenates its inputs' whole dictionaries, as it
    /// does for `Utf8View` values (apache/arrow-rs#10925) and for a dictionary
    /// inside a list. Otherwise each compaction concatenates the last one's
    /// chunks again, so the store grows with every compaction rather than with
    /// the rows it holds. Every stored batch must hold no more than
    /// one input batch's 1,024 values, and every row must keep its own value.
    macro_rules! compaction_keeps_dictionaries_to_their_rows {
        ($name:ident, $payload:expr, $shared:expr) => {
            #[tokio::test]
            async fn $name() -> Result<()> {
                use arrow::array::StringViewArray;
                use arrow::util::display::array_value_to_string;
                let shared: Option<ArrayRef> = $shared.then(|| {
                    Arc::new(StringViewArray::from_iter_values(
                        (0..1024).map(|i| format!("value-number-{i}")),
                    )) as ArrayRef
                });
                // The payload's type, read off a one-row example.
                let payload_type =
                    $payload(Arc::new(arrow::array::DictionaryArray::try_new(
                        Int32Array::from(vec![0]),
                        Arc::new(StringViewArray::from(vec!["x"])) as ArrayRef,
                    )?))
                    .data_type()
                    .clone();
                let (schema, mut state) = build_payload_dense_rank(payload_type)?;
                let mut expected = HashMap::new();
                for b in 0..40 {
                    let batch = dictionary_payload_batch(
                        &schema,
                        b * 1024,
                        $payload,
                        shared.as_ref(),
                    )?;
                    let ob = batch.column(1).as_primitive::<Int32Type>();
                    for row in 0..batch.num_rows() {
                        expected.insert(
                            ob.value(row),
                            array_value_to_string(batch.column(2), row)?,
                        );
                    }
                    state.insert_batch(&batch)?;
                    for entry in state.core.store.batches.values() {
                        let held =
                            dictionary_values_held(&entry.batch.column(2).to_data());
                        assert!(
                            held <= 1024,
                            "batch {b}: a stored batch holds {held} values"
                        );
                    }
                }
                assert!(state.core.store.next_id > 40, "the store never compacted");

                let live = state.core.live_slots;
                let mut emitted = 0;
                for batch in state.emit()?.try_collect::<Vec<_>>().await? {
                    let ob = batch.column(1).as_primitive::<Int32Type>();
                    for row in 0..batch.num_rows() {
                        assert_eq!(
                            array_value_to_string(batch.column(2), row)?,
                            expected[&ob.value(row)]
                        );
                    }
                    emitted += batch.num_rows();
                }
                assert_eq!(emitted, live);
                Ok(())
            }
        };
    }
    compaction_keeps_dictionaries_to_their_rows!(
        test_partitioned_topk_compaction_keeps_view_dictionaries_to_their_rows,
        view_dictionary,
        false
    );
    compaction_keeps_dictionaries_to_their_rows!(
        test_partitioned_topk_compaction_keeps_shared_view_dictionary_to_its_rows,
        view_dictionary,
        true
    );
    compaction_keeps_dictionaries_to_their_rows!(
        test_partitioned_topk_compaction_keeps_struct_dictionaries_to_their_rows,
        struct_of_view_dictionary,
        false
    );
    compaction_keeps_dictionaries_to_their_rows!(
        test_partitioned_topk_compaction_keeps_list_dictionaries_to_their_rows,
        list_of_view_dictionary,
        false
    );

    /// `gc_grown_dictionaries` compacts only a column that holds more
    /// dictionary values than the most its inputs held, so a chunk that kept
    /// an input's dictionary keeps sharing it.
    #[test]
    fn test_gc_grown_dictionaries_leaves_kept_dictionaries_shared() -> Result<()> {
        use arrow::array::{DictionaryArray, StringViewArray};
        let values: ArrayRef = Arc::new(StringViewArray::from_iter_values(
            (0..100).map(|i| format!("v{i}")),
        ));
        let dictionary = DictionaryArray::try_new(
            Int32Array::from_iter_values(0..10),
            Arc::clone(&values),
        )?;
        let schema = Arc::new(Schema::new(vec![Field::new(
            "s",
            dictionary.data_type().clone(),
            false,
        )]));
        let chunk = RecordBatch::try_new(schema, vec![Arc::new(dictionary)])?;

        // As many values as its largest input: left as it is.
        assert!(gc_grown_dictionaries(&chunk, &[0], &[100])?.is_none());
        // More: compacted to the 10 values its rows use.
        let gc = gc_grown_dictionaries(&chunk, &[0], &[99])?.expect("compacted");
        assert_eq!(gc.column(0).as_any_dictionary().values().len(), 10);
        Ok(())
    }

    /// An evicted group's row list is reused only when it held one row, so a
    /// large tied group must not pin its capacity for the rest of the
    /// partition's life. `size()` stays exact either way, so this checks the
    /// list itself.
    #[tokio::test]
    async fn test_partitioned_topk_dense_rank_replace_max_frees_large_group() -> Result<()>
    {
        let (schema, mut state) = build_partitioned_topk_dense_rank(1)?;
        state.insert_batch(&pk_val_batch(&schema, vec![1; 1000], vec![10; 1000])?)?;
        state.insert_batch(&pk_val_batch(&schema, vec![1], vec![5])?)?;

        let partition = state.core.partitions.values().next().unwrap();
        let rows = partition.groups.values().next().unwrap();
        assert_eq!((rows.len(), rows.capacity()), (1, 1));
        Ok(())
    }

    /// `run_start` finds the first row of a contiguous run ending at `end`,
    /// wherever it starts, including row 0 and a run of one.
    #[test]
    fn test_run_start_finds_the_start_of_a_contiguous_run() {
        for len in 1..40usize {
            for first in 0..len {
                let end = len - 1;
                assert_eq!(
                    run_start(end, |row| row >= first),
                    first,
                    "len {len}, first {first}"
                );
            }
        }
    }

    #[tokio::test]
    async fn test_partitioned_topk_dense_rank_improving_best_first_batches() -> Result<()>
    {
        let k = 100;
        let rank = Arc::new(Field::new("rank", DataType::UInt64, false));
        let (schema, mut state) =
            build_emitting(PartitionedTopKDenseRank::try_new, k, rank)?;
        for start in [2048, 0] {
            state.insert_batch(&pk_val_batch(
                &schema,
                vec![1; 2048],
                (start..start + 2048).collect(),
            )?)?;
        }

        assert_eq!(state.core.metrics.row_replacements.value(), k);
        let batches: Vec<_> = state.emit()?.try_collect().await?;
        assert_eq!(
            vals_and_ranks(&batches).0,
            (0..k as i32).zip(1..=k as u64).collect::<Vec<_>>()
        );
        Ok(())
    }

    #[test]
    fn test_scattered_rows_visits_only_the_remaining_range() {
        for len in 0..=33 {
            let mut rows = scattered_rows(17, 17 + len).collect::<Vec<_>>();
            rows.sort_unstable();
            assert_eq!(rows, (17..17 + len).collect::<Vec<_>>());
        }
    }

    #[tokio::test]
    async fn test_partitioned_topk_dense_rank_scatters_after_back_to_front_churns()
    -> Result<()> {
        let n = 4096_i32;
        for backwards in [false, true] {
            let (schema, mut state) = build_partitioned_topk_dense_rank(1)?;
            // The best value is in the middle. A dip at the end makes the
            // initial guess reverse without moving the best value.
            let mut vals: Vec<_> = (0..n).map(|i| (i - n / 2).abs()).collect();
            if backwards {
                let last = vals.len() - 1;
                vals[last] = vals[last - 1] - 1;
            }
            state.insert_batch(&pk_val_batch(&schema, vec![0; n as usize], vals)?)?;

            let replaced = state.core.metrics.row_replacements.value();
            assert!(replaced < n as usize / 4, "{backwards}: {replaced}");
            assert_eq!(pk_val_rows(state.emit()?).await?, vec![(0, 0)]);
        }
        Ok(())
    }

    /// A batch visited from its good end can still displace a few rows per
    /// partition, here 82 partitions whose rows arrive slightly late. Turning
    /// to the other end would visit every partition not reached yet worst first.
    #[tokio::test]
    async fn test_partitioned_topk_dense_rank_keeps_a_right_guess_over_late_rows()
    -> Result<()> {
        let n = 8192;
        let pks: Vec<i32> = (0..n).map(|i| i / 100).collect();
        let vals: Vec<i32> = (0..n).map(|i| -(i % 100 * 60 + i * 7919 % 1800)).collect();
        let (schema, mut state) = build_partitioned_topk_dense_rank(10)?;
        state.insert_batch(&pk_val_batch(&schema, pks, vals)?)?;

        let replaced = state.core.metrics.row_replacements.value();
        assert!(replaced < 500, "{replaced}");
        Ok(())
    }

    /// `ROW_NUMBER` keeps the tied rows that come first, so its batches stay in
    /// order however many rows they displace.
    #[tokio::test]
    async fn test_partitioned_topk_row_number_visits_a_churning_batch_in_order()
    -> Result<()> {
        // Falls from 200 to 0, evicting 200 rows, then ties at 0.
        let vals: Vec<i32> = (0..=200).rev().chain([0; 9]).collect();
        let (schema, mut state) = build_partitioned_topk(1)?;
        state.insert_batch(&pk_val_batch(&schema, vec![1; vals.len()], vals)?)?;

        assert_eq!(state.core.metrics.row_replacements.value(), 201);
        assert_eq!(pk_val_rows(state.emit()?).await?, vec![(1, 0)]);
        Ok(())
    }

    /// A falling batch the walk's guess misses is turned around once it has
    /// displaced enough rows: interleaved partitions whose rows tie in runs,
    /// and a falling partition followed by a singleton.
    #[tokio::test]
    async fn test_partitioned_topk_dense_rank_turns_a_misjudged_batch_around()
    -> Result<()> {
        // Rows 0..1000 fall in runs of 8 over partitions 1 and 2.
        let tied = (
            (0..1000).map(|i| 1 + i % 2).collect::<Vec<i32>>(),
            (0..1000).rev().map(|i| i / 8).collect::<Vec<i32>>(),
        );
        // The last row belongs to an existing partition but is worse than its
        // winner. It hides the falling partition from the initial guess.
        let mut hot_pks = vec![0; 1000];
        hot_pks.push(10);
        let hot = (hot_pks, (0..1000).rev().chain([11]).collect::<Vec<i32>>());
        for (held, (pks, vals), best) in [(0, tied, 8), (1000, hot, 1)] {
            let (schema, mut state) = build_partitioned_topk_dense_rank(1)?;
            let ones: Vec<i32> = (10..10 + held).collect();
            state.insert_batch(&pk_val_batch(&schema, ones.clone(), ones)?)?;
            state.insert_batch(&pk_val_batch(&schema, pks, vals)?)?;
            // 64 rows, the group that crosses it, and one more per partition.
            let replaced = state.core.metrics.row_replacements.value();
            assert!((65..=80).contains(&replaced), "{held}: {replaced}");

            let rows = pk_val_rows(state.emit()?).await?;
            let zeros = rows.iter().filter(|(pk, val)| *pk < 10 && *val == 0);
            assert_eq!(zeros.count(), best, "{held}");
            assert_eq!(rows.len(), best + held as usize, "{held}");
        }
        Ok(())
    }

    /// A pool that holds the store before and after a compaction, but not both
    /// at once, does not fail the insert: compaction frees memory, so its
    /// transient peak is reserved without being refused.
    #[tokio::test]
    async fn test_partitioned_topk_compaction_fits_pool_of_steady_state() -> Result<()> {
        use datafusion_execution::memory_pool::{MemoryPool, PeakRecordingPool};

        let run = |limit: usize| -> Result<(usize, usize)> {
            let pool = Arc::new(PeakRecordingPool::new(Arc::new(GreedyMemoryPool::new(
                limit,
            ))));
            let runtime = RuntimeEnvBuilder::new()
                .with_memory_pool(Arc::clone(&pool) as Arc<dyn MemoryPool>)
                .build_arc()?;
            let (schema, mut state) = build_wide_payload_dense_rank(&runtime)?;
            let mut steady = 0;
            for j in 0..WIDE_PAYLOAD_PARTITIONS {
                state.insert_batch(&wide_payload_batch(&schema, j)?)?;
                steady = steady.max(pool.reserved());
            }
            Ok((steady, pool.peak_reserved()))
        };
        let (steady, peak) = run(usize::MAX)?;
        assert!(peak > steady, "compaction must peak above the steady state");
        assert_eq!(run(steady)?, (steady, peak));
        Ok(())
    }

    /// The size a compaction leaves is checked against the pool, even when the
    /// batch that compacts is the first to reserve anything.
    #[tokio::test]
    async fn test_partitioned_topk_compacted_size_is_checked() -> Result<()> {
        use datafusion_execution::memory_pool::MemoryPool;

        let insert = |limit: usize| -> Result<usize> {
            let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(limit));
            let runtime = RuntimeEnvBuilder::new()
                .with_memory_pool(Arc::clone(&pool))
                .build_arc()?;
            let (schema, mut state) =
                build_wide_payload(PartitionedTopK::try_new, &runtime)?;
            // Three rows per partition, nearly all better than the one before,
            // so they are admitted, one is kept, and the first batch compacts.
            let batches = [0, 1, 2]
                .map(|ob| wide_payload_batch(&schema, ob))
                .into_iter()
                .collect::<Result<Vec<_>>>()?;
            state.insert_batch(&arrow::compute::concat_batches(&schema, &batches)?)?;
            assert!(state.core.store.next_id > 1, "the store never compacted");
            Ok(pool.reserved())
        };
        let compacted = insert(usize::MAX)?;
        assert_eq!(insert(compacted)?, compacted);
        let err = insert(compacted - 1).expect_err("does not fit once compacted");
        assert!(matches!(
            err.find_root(),
            DataFusionError::ResourcesExhausted(_)
        ));
        Ok(())
    }

    fn build_wide_payload_dense_rank(
        runtime: &Arc<RuntimeEnv>,
    ) -> Result<(SchemaRef, PartitionedTopKDenseRank)> {
        build_wide_payload(PartitionedTopKDenseRank::try_new, runtime)
    }

    /// `ctor` with `K = 1` over `(pk Int32, ob Int32, s Utf8)`, in `batch_size`
    /// 16 chunks so a compaction builds several, accounted in `runtime`'s pool.
    fn build_wide_payload<T>(
        ctor: StateCtor<T>,
        runtime: &Arc<RuntimeEnv>,
    ) -> Result<(SchemaRef, T)> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("pk", DataType::Int32, false),
            Field::new("ob", DataType::Int32, false),
            Field::new("s", DataType::Utf8, false),
        ]));
        let sort_expr = |name: &str| -> Result<PhysicalSortExpr> {
            Ok(PhysicalSortExpr {
                expr: col(name, schema.as_ref())?,
                options: SortOptions::default(),
            })
        };
        let state = ctor(
            0,
            &schema,
            vec![col("pk", schema.as_ref())?],
            build_sort_fields(&[sort_expr("pk")?], &schema)?,
            LexOrdering::from([sort_expr("ob")?]),
            1,
            16,
            runtime,
            &ExecutionPlanMetricsSet::new(),
            None,
        )?;
        Ok((schema, state))
    }

    /// Every type `interleave` concatenates whole dictionaries in is found, and
    /// its values counted, however the dictionary is nested. A missed one is
    /// never compacted, so the store grows with every compaction.
    #[test]
    fn test_dictionary_values_held_counts_every_nesting() -> Result<()> {
        use arrow::array::{DictionaryArray, MapArray, StringViewArray, StructArray};
        use arrow::buffer::OffsetBuffer;
        use arrow::compute::cast;
        let dictionary: ArrayRef = Arc::new(DictionaryArray::try_new(
            Int32Array::from(vec![0, 1, 2]),
            Arc::new(StringViewArray::from(vec!["a", "b", "c", "d", "e"])),
        )?);
        let list = list_of_view_dictionary(Arc::clone(&dictionary));
        let DataType::List(item) = list.data_type() else {
            unreachable!("a list")
        };
        let entries = StructArray::from(vec![
            (
                Arc::new(Field::new("keys", DataType::Int32, false)),
                Arc::new(Int32Array::from(vec![0, 1, 2])) as ArrayRef,
            ),
            (
                Arc::new(Field::new("values", dictionary.data_type().clone(), true)),
                Arc::clone(&dictionary),
            ),
        ]);
        let map = MapArray::new(
            Arc::new(Field::new("entries", entries.data_type().clone(), false)),
            OffsetBuffer::from_lengths([1, 1, 1]),
            entries,
            None,
            false,
        );
        for array in [
            Arc::clone(&dictionary),
            struct_of_view_dictionary(Arc::clone(&dictionary)),
            cast(&list, &DataType::LargeList(Arc::clone(item)))?,
            cast(&list, &DataType::ListView(Arc::clone(item)))?,
            cast(&list, &DataType::LargeListView(Arc::clone(item)))?,
            cast(&list, &DataType::FixedSizeList(Arc::clone(item), 1))?,
            Arc::new(map),
            Arc::clone(&list),
        ] {
            let data_type = array.data_type();
            assert!(has_dictionary(data_type), "{data_type}");
            assert_eq!(dictionary_values_held(&array.to_data()), 5, "{data_type}");
        }
        Ok(())
    }

    /// A `TopK` keeping the `k` smallest values of column `key`.
    fn view_topk(schema: &SchemaRef, key: &str, k: usize) -> Result<TopK> {
        view_topk_in(schema, key, k, Arc::new(UnboundedMemoryPool::default()))
    }

    /// [`view_topk`] with a reservation of `pool`.
    fn view_topk_in(
        schema: &SchemaRef,
        key: &str,
        k: usize,
        pool: Arc<dyn MemoryPool>,
    ) -> Result<TopK> {
        let sort_expr = PhysicalSortExpr {
            expr: col(key, schema.as_ref())?,
            options: SortOptions::default(),
        };
        TopK::try_new(
            0,
            Arc::clone(schema),
            vec![],
            LexOrdering::from([sort_expr]),
            k,
            8192,
            RuntimeEnvBuilder::new()
                .with_memory_pool(pool)
                .build_arc()?,
            &ExecutionPlanMetricsSet::new(),
            make_topk_filter(),
        )
    }

    /// A `Utf8View` array of `values`, with its long strings in data buffers
    /// of `block` bytes, as a Parquet page decodes into one buffer.
    fn view_strings(
        block: u32,
        values: impl IntoIterator<Item = Option<String>>,
    ) -> StringViewArray {
        let mut builder = StringViewBuilder::new().with_fixed_block_size(block);
        builder.extend(values);
        builder.finish()
    }

    /// Capacity of the data buffers of `Utf8View` column `c` of `batch`.
    fn data_buffer_bytes(batch: &RecordBatch, c: usize) -> usize {
        let buffers = batch.column(c).as_string_view().data_buffers();
        buffers.iter().map(|buffer| buffer.capacity()).sum()
    }

    /// `interleave` keeps every view data buffer a kept row points into, so
    /// compaction must copy the kept bytes, or a few rows from each input
    /// batch pin its whole buffer. Covers a view sort key, NULLs and inline
    /// strings.
    #[tokio::test]
    async fn test_topk_compaction_releases_view_buffers() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Utf8View, false),
            Field::new("a", DataType::Int32, false),
            Field::new("s", DataType::Utf8View, true),
        ]));
        let k = 100;
        let mut topk = view_topk(&schema, "key", k)?;
        const BATCHES: i32 = 50;
        let key = |a: i32| Some(format!("key-{a:032}"));
        let value = |a: i32| match a % BATCHES {
            b if b % 7 == 3 => None,
            b if b % 5 == 2 => Some(format!("s{a}")),
            _ => Some(format!("{a:064}")),
        };
        // The top `2 * BATCHES` keys are rows 0 and 1 of every batch
        let mut peak = 0;
        for b in 0..BATCHES {
            let a: Vec<i32> = (0..1000).map(|i| i * BATCHES + b).collect();
            topk.insert_batch(RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(view_strings(128 * 1024, a.iter().map(|&a| key(a)))),
                    Arc::new(Int32Array::from(a.clone())),
                    Arc::new(view_strings(128 * 1024, a.iter().map(|&a| value(a)))),
                ],
            )?)?;
            peak = peak.max(topk.heap.store.batches_size);
        }

        // Each batch brings two buffers of 128 KB. The size of the store is
        // recorded when it holds those of one batch (two at the start), and
        // the values are copied once it holds more than twice that, so it
        // never holds the buffers of more than four batches, not of all 50.
        let batch_buffers = 2 * 128 * 1024;
        assert!(peak > batch_buffers, "the batches have no data buffers");
        assert!(peak < 5 * batch_buffers, "the store held {peak} bytes");

        let results: Vec<_> = topk.emit()?.try_collect().await?;
        let results = arrow::compute::concat_batches(&schema, &results)?;
        let expected: StringViewArray = (0..k as i32).map(key).collect();
        assert_eq!(results.column(0).as_string_view(), &expected);
        let expected = Int32Array::from_iter_values(0..k as i32);
        assert_eq!(results.column(1).as_primitive::<Int32Type>(), &expected);
        let expected: StringViewArray = (0..k as i32).map(value).collect();
        assert_eq!(results.column(2).as_string_view(), &expected);
        Ok(())
    }

    /// Of a batch of which few rows pass the filter, only the rows that enter
    /// the heap are kept, also one that a later row of the batch evicts.
    #[tokio::test]
    async fn test_topk_keeps_admitted_rows_of_sparse_batch() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Int64, false),
            Field::new("s", DataType::Utf8View, false),
        ]));
        let value = |key: &i64| Some(format!("the value of key {key}"));
        let batch = |keys: Vec<i64>| {
            let s: StringViewArray = keys.iter().map(value).collect();
            let columns: Vec<ArrayRef> =
                vec![Arc::new(Int64Array::from(keys)), Arc::new(s)];
            RecordBatch::try_new(Arc::clone(&schema), columns)
        };
        let mut topk = view_topk(&schema, "key", 100)?;
        // Fills the heap: every row passes the filter, so the batch is kept whole
        topk.insert_batch(batch((1000..1100).collect())?)?;
        assert_eq!(topk.heap.store.total_rows, 100);

        // 3 of 1000 rows enter the heap
        let mut keys = vec![5000; 1000];
        (keys[5], keys[500], keys[999]) = (2, 0, 1);
        topk.insert_batch(batch(keys)?)?;
        let store = &topk.heap.store;
        assert_eq!((store.len(), store.total_rows), (2, 103));
        // The first gathered batch records the size of the store
        assert!(matches!(topk.heap.view_copy, ViewCopy::Grows(_)));

        // Row 10 enters the heap, then rows 20 to 119 evict it and every other row
        let mut keys = vec![5000; 1000];
        keys[10] = 500;
        for (i, key) in keys[20..120].iter_mut().enumerate() {
            *key = -1 - i as i64;
        }
        topk.insert_batch(batch(keys)?)?;
        let store = &topk.heap.store;
        assert_eq!((store.len(), store.total_rows), (1, 101));

        // Half of the rows pass the filter: the batch is kept whole
        topk.insert_batch(batch(vec![-200, -201, 5000, 5000])?)?;
        let store = &topk.heap.store;
        assert_eq!((store.len(), store.total_rows), (2, 105));

        let results: Vec<_> = topk.emit()?.try_collect().await?;
        let results = arrow::compute::concat_batches(&schema, &results)?;
        let expected: Vec<i64> = [-201, -200].into_iter().chain(-100..-2).collect();
        let expected_s: StringViewArray = expected.iter().map(value).collect();
        let expected = Int64Array::from(expected);
        assert_eq!(results.column(0).as_primitive::<Int64Type>(), &expected);
        assert_eq!(results.column(1).as_string_view(), &expected_s);
        Ok(())
    }

    /// Batches can share one buffer, as those of a Parquet row group share its
    /// dictionary. Its values must not be copied out a few rows at a time: rows
    /// copied by earlier compactions no longer point into the buffer, so it would
    /// look sparse every time, and the copies would outgrow it.
    #[tokio::test]
    async fn test_topk_compaction_keeps_buffer_shared_by_batches() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Int64, false),
            Field::new("s", DataType::Utf8View, false),
        ]));
        // 100 values of 1000 bytes
        let dictionary = || Buffer::from(vec![b'x'; 100_000]);
        let values: Vec<_> = (0..1000).map(|i| (i % 100 * 1000, 1000)).collect();
        let batch = |keys: Vec<i64>, dictionary: &Buffer| {
            let keys = Arc::new(Int64Array::from(keys));
            let columns: Vec<ArrayRef> = vec![keys, views_into(dictionary, &values)];
            RecordBatch::try_new(Arc::clone(&schema), columns)
        };
        let mut topk = view_topk(&schema, "key", 400)?;
        // The first row group fills the heap, then each batch of the second one
        // brings 10 rows into it
        let (first, second) = (dictionary(), dictionary());
        topk.insert_batch(batch((0..1000).collect(), &first)?)?;
        for b in 1..=30i64 {
            let key = |i| if i < 10 { -10 * b + i } else { 1000 };
            topk.insert_batch(batch((0..1000).map(key).collect(), &second)?)?;
        }

        // Two dictionaries, plus the keys and views of the kept rows
        let bytes = topk.heap.store.batches_size;
        assert!(bytes < 250_000, "the store holds {bytes} bytes");
        Ok(())
    }

    /// The size the store must outgrow is recorded when the first batch after
    /// a copy is stored, not by the copy. A buffer that batches share has left
    /// the store by then if its values were copied, and would count as growth
    /// every time the next batch brings it back. Here no batch shares values
    /// between its own rows, as when the batches are slices of a larger one.
    #[tokio::test]
    async fn test_topk_compaction_keeps_shared_buffer_that_returns() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Int64, false),
            Field::new("s", DataType::Utf8View, false),
        ]));
        // 1000 values of 100 bytes fill a buffer
        let values: Vec<_> = (0..1000).map(|i| (i * 100, 100)).collect();
        // Rows 0 and 1 of each batch enter the heap, except in the first one
        let mut next_key = 0;
        let mut batch = |buffer: &Buffer| {
            let mut keys: Vec<i64> = (0..1000).collect();
            if next_key < 0 {
                keys.fill(1000);
                (keys[0], keys[1]) = (next_key, next_key - 1);
            }
            next_key -= 2;
            let keys = Arc::new(Int64Array::from(keys));
            let columns: Vec<ArrayRef> = vec![keys, views_into(buffer, &values)];
            RecordBatch::try_new(Arc::clone(&schema), columns)
        };
        // Whether the store holds a buffer of 100 KB, which each batch has
        let holds = |topk: &TopK, buffer: Option<&Buffer>| {
            let entries = topk.heap.store.batches.values();
            let mut buffers =
                entries.flat_map(|entry| view_buffers(entry.batch.column(1)));
            buffers.any(|held| match buffer {
                Some(buffer) => held.data_ptr() == buffer.data_ptr(),
                None => held.capacity() == 100_000,
            })
        };
        let mut topk = view_topk(&schema, "key", 20)?;
        let dictionary = Buffer::from(vec![b'x'; 100_000]);
        topk.insert_batch(batch(&dictionary)?)?;
        assert!(holds(&topk, Some(&dictionary)));
        // Batches with their own buffers, until the store has grown enough
        // for the values to be copied, those in the dictionary too: the store
        // then holds none of the buffers of the batches
        let mut own_buffers = 0;
        while holds(&topk, None) {
            own_buffers += 1;
            assert!(own_buffers <= 8, "no copy after {own_buffers} batches");
            topk.insert_batch(batch(&Buffer::from(vec![b'y'; 100_000]))?)?;
        }
        assert!(topk.heap.store.batches_size < 100_000);

        // More batches of the dictionary: it stays in the store, and their
        // rows in it
        for b in 0..30 {
            topk.insert_batch(batch(&dictionary)?)?;
            assert!(holds(&topk, Some(&dictionary)), "copied out at batch {b}");
        }
        Ok(())
    }

    /// When the store has grown, the values of a buffer in which the rows of
    /// the batch stored last share values are not copied: it is the
    /// dictionary of the row group being read, the next batch brings it back,
    /// and the copy would stay next to it.
    #[tokio::test]
    async fn test_topk_compaction_keeps_dictionary_of_latest_batch() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Int64, false),
            Field::new("s", DataType::Utf8View, false),
        ]));
        let holds = |topk: &TopK, buffer: &Buffer| {
            let entries = topk.heap.store.batches.values();
            let mut buffers =
                entries.flat_map(|entry| view_buffers(entry.batch.column(1)));
            buffers.any(|held| held.data_ptr() == buffer.data_ptr())
        };
        // 1000 values of 100 bytes fill a buffer; a dictionary of 300 values
        // of 1000 bytes, which the rows of a batch share
        let plain: Vec<_> = (0..1000).map(|i| (i * 100, 100)).collect();
        let shared: Vec<_> = (0..1000).map(|i| (i % 300 * 1000, 1000)).collect();
        // The first batch of the dictionary is gathered (2 rows of 1000 pass
        // the filter) or stored whole (600 do)
        for passing in [2, 600] {
            // Rows 0 and 1 of each batch enter the heap, except in the first
            // one, which leaves the keys 0 to 19 in it. Of the others,
            // `passing - 2` pass the filter but do not enter the heap: 16 is
            // less than the largest key before the batch, 17, and not after
            // its first two rows
            let mut next_key = 0;
            let mut batch = |buffer: &Buffer, values: &[(usize, usize)], passing| {
                let mut keys: Vec<i64> = (0..1000).collect();
                if next_key < 0 {
                    keys.fill(1000);
                    keys[..passing].fill(16);
                    (keys[0], keys[1]) = (next_key, next_key - 1);
                }
                next_key -= 2;
                let keys = Arc::new(Int64Array::from(keys));
                let columns: Vec<ArrayRef> = vec![keys, views_into(buffer, values)];
                RecordBatch::try_new(Arc::clone(&schema), columns)
            };
            let (first, second) = (
                Buffer::from(vec![b'x'; 100_000]),
                Buffer::from(vec![b'y'; 100_000]),
            );
            let mut topk = view_topk(&schema, "key", 20)?;
            topk.insert_batch(batch(&first, &plain, 2)?)?;
            topk.insert_batch(batch(&second, &plain, 2)?)?;
            assert!(holds(&topk, &first) && holds(&topk, &second));

            // The first batch of the dictionary more than doubles the store:
            // the values in the other buffers are copied, its own are not
            let dictionary = Buffer::from(vec![b'z'; 300_000]);
            topk.insert_batch(batch(&dictionary, &shared, passing)?)?;
            assert_eq!(topk.heap.store.len(), 1);
            assert!(!holds(&topk, &first) && !holds(&topk, &second));
            assert!(holds(&topk, &dictionary), "{passing} rows pass");
            let bytes = topk.heap.store.batches_size;

            // The batches after it add their keys and views, no values
            for _ in 0..5 {
                topk.insert_batch(batch(&dictionary, &shared, 2)?)?;
            }
            assert!(holds(&topk, &dictionary));
            assert!(topk.heap.store.batches_size < bytes + 1024);
        }
        Ok(())
    }

    /// Rows gathered from sparse batches keep whole data buffers while the
    /// row count stays low, so the bytes of the store trigger the compaction
    /// that copies their values. If the pool refuses the copy, the next
    /// compaction tries again.
    #[test]
    fn test_topk_heap_compacts_gathered_rows_by_bytes() -> Result<()> {
        // Each batch has a buffer of 64 KiB, of which its rows use 64 bytes each
        let insert = |heap: &mut TopKHeap, rows: usize| {
            let mut entry = heap.register_batch(batch_of(vec![sparse_views(1024, rows)]));
            for index in 0..rows {
                heap.add(&mut entry, [index as u8], index);
            }
            heap.insert_gathered_batch_entry(entry, 8192);
        };
        let mut heap = TopKHeap::new(200);
        insert(&mut heap, 100);
        insert(&mut heap, 1);
        insert(&mut heap, 1);
        // 102 rows for a heap of 200 in three batches, which is neither too
        // many rows nor too many batches, but three buffers where the first
        // batch had one
        assert_eq!((heap.store.len(), heap.store.total_rows), (3, 102));
        let reservation =
            |pool: Arc<dyn MemoryPool>| MemoryConsumer::new("test").register(&pool);
        heap.maybe_compact(&reservation(Arc::new(GreedyMemoryPool::new(0))), false, &[])?;
        assert_eq!(heap.store.len(), 1);
        assert!(heap.store.batches_size > 3 * 64 * 1024);

        insert(&mut heap, 1);
        let copied = reservation(Arc::new(UnboundedMemoryPool::default()));
        heap.maybe_compact(&copied, false, &[])?;
        // The 103 values and their views
        assert_eq!(copied.size(), 103 * (64 + size_of::<u128>()));
        assert_eq!(heap.store.len(), 1);
        assert!(heap.store.batches_size < 16 * 1024);
        Ok(())
    }

    /// A compaction that only the row count triggers copies no values: the
    /// store has not grown, so it holds the buffers it held before, such as
    /// a dictionary that the batches share.
    #[test]
    fn test_topk_heap_keeps_values_when_only_rows_trigger() -> Result<()> {
        // Two batches of 5 rows over one buffer of 64 KiB, for a heap of 2
        let shared = batch_of(vec![sparse_views(1024, 5)]);
        let mut heap = TopKHeap::new(2);
        for keys in [&[50u8, 40, 30, 20, 10][..], &[9]] {
            let mut entry = heap.register_batch(shared.clone());
            for (index, key) in keys.iter().enumerate() {
                heap.add(&mut entry, [*key], index);
            }
            heap.insert_gathered_batch_entry(entry, 8192);
        }
        assert_eq!((heap.store.len(), heap.store.total_rows), (2, 10));
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        heap.maybe_compact(&MemoryConsumer::new("test").register(&pool), false, &[])?;
        assert_eq!((heap.store.len(), heap.store.total_rows), (1, 2));
        assert!(matches!(heap.view_copy, ViewCopy::Grows(_)));
        assert!(heap.store.batches_size > 64 * 1024);
        Ok(())
    }

    /// A store that has grown with nothing to copy records its new size, so
    /// that the batches after it do not each trigger a compaction.
    #[test]
    fn test_topk_heap_records_size_when_nothing_to_copy() -> Result<()> {
        // Each batch uses all of its buffer of 4 KiB, and its rows stay in the heap
        let values: Vec<_> = (0..64).map(|i| (i * 64, 64)).collect();
        let insert = |heap: &mut TopKHeap| {
            let buffer = Buffer::from(vec![b'x'; 4096]);
            let mut entry =
                heap.register_batch(batch_of(vec![views_into(&buffer, &values)]));
            for index in 0..64 {
                heap.add(&mut entry, [index as u8], index);
            }
            heap.insert_gathered_batch_entry(entry, 8192);
        };
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let reservation = MemoryConsumer::new("test").register(&pool);
        let mut heap = TopKHeap::new(1000);
        for _ in 0..3 {
            insert(&mut heap);
            heap.maybe_compact(&reservation, false, &[])?;
        }
        // Three times the first batch: compacted by bytes, nothing copied
        assert_eq!(heap.store.len(), 1);
        assert!(matches!(heap.view_copy, ViewCopy::Grows(_)));
        assert_eq!(reservation.size(), 0);

        insert(&mut heap);
        heap.maybe_compact(&reservation, false, &[])?;
        assert_eq!(heap.store.len(), 2);
        Ok(())
    }

    /// Without gathered rows the first compaction records the size of the
    /// store, so the values that whole batches keep are copied once it grows.
    #[test]
    fn test_topk_heap_copies_values_kept_by_whole_batches() -> Result<()> {
        // Each batch has 8 rows over a buffer of 64 KiB, and one of them
        // enters a heap of 10
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let reservation = MemoryConsumer::new("test").register(&pool);
        let mut heap = TopKHeap::new(10);
        for key in (0..10u8).rev() {
            let mut entry = heap.register_batch(batch_of(vec![sparse_views(1024, 8)]));
            heap.add(&mut entry, [key], 0);
            heap.insert_batch_entry(entry);
            heap.maybe_compact(&reservation, false, &[])?;
        }
        // The copies were reserved, and the store holds the buffers of the
        // last batches only
        assert!(reservation.size() > 0);
        assert!(heap.store.batches_size < 3 * 64 * 1024);
        Ok(())
    }

    /// A batch gathered from a sparse batch can hold a single row, whose
    /// arrays weigh much more than the row, and neither the rows nor the
    /// bytes of the store show it. Such batches are merged before there are
    /// more than one per 64 heap rows, and not more often than that.
    #[tokio::test]
    async fn test_topk_merges_gathered_batches_of_few_rows() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Int64, false),
            Field::new("a", DataType::Int64, false),
        ]));
        let batch = |keys: Vec<i64>| {
            let a = Arc::new(Int64Array::from_iter_values(keys.iter().map(|k| k * 2)));
            let columns: Vec<ArrayRef> = vec![Arc::new(Int64Array::from(keys)), a];
            RecordBatch::try_new(Arc::clone(&schema), columns)
        };
        let mut topk = view_topk(&schema, "key", 1000)?;
        // Fills the heap, then one row of each batch of 200 enters it
        topk.insert_batch(batch((0..1000).collect())?)?;
        let (mut most_batches, mut compactions) = (0, 0);
        for b in 1..=1000 {
            let mut keys = vec![5000; 200];
            keys[50] = -b;
            topk.insert_batch(batch(keys)?)?;
            let store = &topk.heap.store;
            // The rows do not trigger a compaction
            assert!(store.total_rows <= 2000);
            most_batches = most_batches.max(store.len());
            compactions += usize::from(store.len() == 1);
        }
        // The 16th gathered batch triggers a compaction: 16 * 64 > 1000
        assert_eq!(most_batches, 16);
        assert_eq!(compactions, 1000 / 16);

        let results: Vec<_> = topk.emit()?.try_collect().await?;
        let results = arrow::compute::concat_batches(&schema, &results)?;
        let expected = Int64Array::from_iter_values(-1000..0);
        assert_eq!(results.column(0).as_primitive::<Int64Type>(), &expected);
        let expected = Int64Array::from_iter_values((-1000..0).map(|k| k * 2));
        assert_eq!(results.column(1).as_primitive::<Int64Type>(), &expected);
        Ok(())
    }

    /// In a tight pool the heap compacts when the rows of whole batches would
    /// have triggered it, and gives back what the map of batches had grown to.
    #[test]
    fn test_topk_heap_compacts_as_whole_batches_in_tight_pool() -> Result<()> {
        let ints =
            |rows: i64| -> ArrayRef { Arc::new(Int64Array::from_iter_values(0..rows)) };
        // A batch of 1000 rows fills the heap, then each batch brings one row
        // of `input_rows`
        let mut heap = TopKHeap::new(1000);
        let mut entry = heap.register_batch(batch_of(vec![ints(1000)]));
        for index in 0..1000 {
            heap.add(&mut entry, (index as u32).to_be_bytes(), index);
        }
        heap.insert_batch_entry(entry);
        let insert = |heap: &mut TopKHeap, input_rows: usize, tight: bool| {
            let mut entry = heap.register_batch(batch_of(vec![ints(1)]));
            heap.add(&mut entry, 0u32.to_be_bytes(), 0);
            heap.insert_gathered_batch_entry(entry, input_rows);
            let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
            heap.maybe_compact(&MemoryConsumer::new("test").register(&pool), tight, &[])
        };
        // With room in the pool the batches add up
        for _ in 0..15 {
            insert(&mut heap, 8192, false)?;
        }
        assert_eq!(heap.store.len(), 16);
        assert!(heap.store.batches.capacity() >= 16);

        // 1000 + 15 * 8192 rows as whole batches are more than twice the heap
        insert(&mut heap, 8192, true)?;
        assert_eq!((heap.store.len(), heap.store.total_rows), (1, 1000));
        assert!(heap.store.batches.capacity() < 8);
        // 1000 + 500 are not, 1000 + 500 + 600 are
        insert(&mut heap, 500, true)?;
        assert_eq!(heap.store.len(), 2);
        insert(&mut heap, 600, true)?;
        assert_eq!(heap.store.len(), 1);
        Ok(())
    }

    /// Compaction is put off only while the pool has room: once more than
    /// half of a limited pool is reserved, `TopK` compacts as it would if it
    /// stored whole batches.
    #[tokio::test]
    async fn test_topk_compacts_as_whole_batches_in_tight_pool() -> Result<()> {
        let schema =
            Arc::new(Schema::new(vec![Field::new("key", DataType::Int64, false)]));
        let batch = |keys: Vec<i64>| {
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from(keys))],
            )
        };
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100 << 20));
        let other = MemoryConsumer::new("other").register(&pool);
        let mut topk = view_topk_in(&schema, "key", 1000, Arc::clone(&pool))?;
        // Fills the heap, then one row of each batch of 200 enters it
        topk.insert_batch(batch((0..1000).collect())?)?;
        let mut next_key = 0;
        let mut insert = |topk: &mut TopK| -> Result<()> {
            let mut keys = vec![5000; 200];
            next_key -= 1;
            keys[50] = next_key;
            topk.insert_batch(batch(keys)?)
        };
        let mut most_batches = |topk: &mut TopK| -> Result<usize> {
            let mut most = 0;
            for _ in 0..100 {
                insert(topk)?;
                most = most.max(topk.heap.store.len());
            }
            Ok(most)
        };
        // With room in the pool the 16th gathered batch triggers a compaction
        assert_eq!(most_batches(&mut topk)?, 16);
        // The row numbers of the gather are held between batches and reserved
        let held = topk.admitted_rows.capacity() * size_of::<u64>();
        assert!(held > 0);
        let size = topk.size();
        topk.admitted_rows = Vec::new();
        assert_eq!(topk.size(), size - held);
        // 1000 + 6 * 200 rows as whole batches are more than twice the heap,
        // and the row numbers are not held between batches
        other.try_grow(60 << 20)?;
        assert_eq!(most_batches(&mut topk)?, 6);
        assert_eq!(topk.admitted_rows.capacity(), 0);
        // A batch stored whole counts too while gathered batches are stored:
        // 1005 rows and 995 left out are not more than twice the heap, with
        // the 10 rows of a dense batch they are
        for extra in 0.. {
            if topk.heap.left_out.len() == 5 {
                break;
            }
            assert!(extra < 12, "never 5 gathered batches");
            let mut keys = vec![5000; 200];
            keys[50] = -1000 - extra;
            topk.insert_batch(batch(keys)?)?;
        }
        assert_eq!(topk.heap.store.len(), 6);
        topk.insert_batch(batch((-2010..-2000).collect())?)?;
        assert_eq!(topk.heap.store.len(), 1);
        other.shrink(20 << 20);
        assert_eq!(most_batches(&mut topk)?, 16);

        let results: Vec<_> = topk.emit()?.try_collect().await?;
        let results = arrow::compute::concat_batches(&schema, &results)?;
        let keys = results.column(0).as_primitive::<Int64Type>().values();
        assert_eq!((keys.len(), keys[0]), (1000, -2010));
        assert!(keys.is_sorted());
        Ok(())
    }

    /// Gathered batches that have been freed do not count for the merge: a
    /// batch whose one row replaces the row of the batch before it leaves two
    /// batches in the store, which are never compacted, in a tight pool
    /// either.
    #[tokio::test]
    async fn test_topk_does_not_merge_gathered_batches_that_were_freed() -> Result<()> {
        let schema =
            Arc::new(Schema::new(vec![Field::new("key", DataType::Int64, false)]));
        let batch = |keys: Vec<i64>| {
            let keys: ArrayRef = Arc::new(Int64Array::from(keys));
            RecordBatch::try_new(Arc::clone(&schema), vec![keys])
        };
        for tight in [false, true] {
            let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100 << 20));
            let other = MemoryConsumer::new("other").register(&pool);
            if tight {
                other.try_grow(60 << 20)?;
            }
            let mut topk = view_topk_in(&schema, "key", 1000, Arc::clone(&pool))?;
            // The keys 0 to 998 stay in the heap, the last row is replaced by
            // one row of each batch of 200
            let mut keys: Vec<i64> = (0..1000).collect();
            keys[999] = 100_000;
            topk.insert_batch(batch(keys)?)?;
            for b in 1..=1000 {
                let mut keys = vec![200_000; 200];
                keys[100] = 100_000 - b;
                topk.insert_batch(batch(keys)?)?;
                let store = &topk.heap.store;
                assert_eq!((store.len(), store.total_rows), (2, 1001), "{tight}");
            }
            // The first batch was never rewritten
            assert_eq!(
                topk.heap.store.get(0).map(|e| e.batch.num_rows()),
                Some(1000)
            );
        }
        Ok(())
    }

    /// A batch is gathered only if fewer than half of its rows pass the
    /// filter and it has at least 128 rows. Other batches are stored whole.
    #[tokio::test]
    async fn test_topk_stores_dense_and_small_batches_whole() -> Result<()> {
        let schema =
            Arc::new(Schema::new(vec![Field::new("key", DataType::Int64, false)]));
        let batch = |keys: Vec<i64>| {
            let keys: ArrayRef = Arc::new(Int64Array::from(keys));
            RecordBatch::try_new(Arc::clone(&schema), vec![keys])
        };
        let mut topk = view_topk(&schema, "key", 1000)?;
        topk.insert_batch(batch((0..1000).collect())?)?;
        // 100 of 200 rows pass the filter (less than 999), and two of them
        // enter the heap (998 is not less than 997)
        let mut keys = vec![5000; 200];
        keys[..100].fill(998);
        (keys[0], keys[1]) = (-1, -2);
        topk.insert_batch(batch(keys)?)?;
        let store = &topk.heap.store;
        assert_eq!((store.len(), store.total_rows), (2, 1200));
        // One row of 127 passes
        let mut keys = vec![5000; 127];
        keys[0] = -3;
        topk.insert_batch(batch(keys)?)?;
        let store = &topk.heap.store;
        assert_eq!((store.len(), store.total_rows), (3, 1327));
        // One row of 128 passes: only that row is stored
        let mut keys = vec![5000; 128];
        keys[0] = -4;
        topk.insert_batch(batch(keys)?)?;
        let store = &topk.heap.store;
        assert_eq!((store.len(), store.total_rows), (4, 1328));
        Ok(())
    }

    /// The bytes of the store trigger a compaction only while gathered
    /// batches are stored. Whole batches whose buffers are larger than their
    /// rows need, as a hash aggregate emits them, are compacted when their
    /// rows say so, not sooner.
    #[test]
    fn test_topk_heap_compacts_whole_batches_by_rows_only() -> Result<()> {
        // `rows` rows in a buffer with room for 8 times as many
        let ints = |rows: usize| -> ArrayRef {
            let mut values = Vec::with_capacity(8 * rows);
            values.extend(0..rows as i64);
            Arc::new(Int64Array::new(values.into(), None))
        };
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let reservation = MemoryConsumer::new("test").register(&pool);
        let mut next_key = u32::MAX;
        // The first `admitted` rows of a batch of `rows` enter the heap
        let mut insert = |heap: &mut TopKHeap, rows: usize, admitted: usize| {
            let mut entry = heap.register_batch(batch_of(vec![ints(rows)]));
            for index in 0..admitted {
                next_key -= 1;
                heap.add(&mut entry, next_key.to_be_bytes(), index);
            }
            heap.insert_batch_entry(entry);
            heap.maybe_compact(&reservation, false, &[])
        };
        // 1000 rows fill the heap, and 10 rows of each batch of 100 replace
        // 10 of them: the 11th batch makes 2100 rows for a heap of 1000
        let mut heap = TopKHeap::new(1000);
        insert(&mut heap, 1000, 1000)?;
        for stored in 2..=12 {
            assert_eq!(heap.store.len(), stored - 1);
            insert(&mut heap, 100, 10)?;
        }
        assert_eq!((heap.store.len(), heap.store.total_rows), (1, 1000));
        // The size is recorded now, and each batch brings 6400 bytes for its
        // 800: the store doubles with the second, and is left alone
        assert!(matches!(heap.view_copy, ViewCopy::Grows(_)));
        for stored in 2..=12 {
            assert_eq!(heap.store.len(), stored - 1);
            assert_eq!(heap.has_grown(), stored > 3);
            insert(&mut heap, 100, 10)?;
        }
        assert_eq!((heap.store.len(), heap.store.total_rows), (1, 1000));
        Ok(())
    }

    /// In a tight pool the heap follows the rows that whole batches would
    /// hold now: the rows of a batch that was freed do not count, neither
    /// its own nor those left out of it by the gather.
    #[test]
    fn test_topk_heap_tight_pool_counts_rows_of_stored_batches_only() -> Result<()> {
        let ints =
            |rows: i64| -> ArrayRef { Arc::new(Int64Array::from_iter_values(0..rows)) };
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let reservation = MemoryConsumer::new("test").register(&pool);
        // `rows` rows with keys from `first_key` up, gathered from a batch of
        // `input_rows` if given
        let insert = |heap: &mut TopKHeap, first_key: u32, rows: usize, input_rows| {
            let mut entry = heap.register_batch(batch_of(vec![ints(rows as i64)]));
            for index in 0..rows {
                heap.add(&mut entry, (first_key + index as u32).to_be_bytes(), index);
            }
            match input_rows {
                Some(input_rows) => heap.insert_gathered_batch_entry(entry, input_rows),
                None => heap.insert_batch_entry(entry),
            }
            heap.maybe_compact(&reservation, true, &[])
        };
        // 1000 rows, 1000 better rows that replace them all, and one better
        // row: 1001 rows are stored, not 2001
        let mut heap = TopKHeap::new(1000);
        insert(&mut heap, 5000, 1000, None)?;
        insert(&mut heap, 3000, 1000, None)?;
        assert_eq!((heap.store.len(), heap.store.total_rows), (1, 1000));
        insert(&mut heap, 0, 1, None)?;
        assert_eq!((heap.store.len(), heap.store.total_rows), (2, 1001));

        // The same with batches gathered from 1500 rows: 500 rows are left
        // out of the one batch that is stored, and 399 of the last
        let mut heap = TopKHeap::new(1000);
        insert(&mut heap, 5000, 1000, Some(1500))?;
        insert(&mut heap, 3000, 1000, Some(1500))?;
        assert_eq!((heap.store.len(), heap.left_out_rows), (1, 500));
        insert(&mut heap, 0, 1, Some(400))?;
        assert_eq!((heap.store.len(), heap.left_out_rows), (2, 899));
        // 1002 rows stored and 999 left out are more than twice the heap
        insert(&mut heap, 1, 1, Some(101))?;
        assert_eq!((heap.store.len(), heap.left_out_rows), (1, 0));
        assert!(heap.left_out.is_empty());
        Ok(())
    }

    /// A view array over `buffers` with one view per `(buffer, offset, len)`,
    /// `None` for a null row whose view still points at a value.
    fn views_of<T: ByteViewType>(
        buffers: &[Buffer],
        values: &[Option<(usize, usize, usize)>],
        null_view: (usize, usize, usize),
    ) -> ArrayRef {
        let views = values.iter().map(|value| {
            let (buffer, offset, len) = value.unwrap_or(null_view);
            let data = &buffers[buffer][offset..offset + len];
            make_view(data, buffer as u32, offset as u32)
        });
        let nulls = NullBuffer::from_iter(values.iter().map(Option::is_some));
        let nulls = (nulls.null_count() > 0).then_some(nulls);
        let array =
            GenericByteViewArray::<T>::try_new(views.collect(), buffers.to_vec(), nulls);
        Arc::new(array.unwrap())
    }

    /// Whether [`shared_view_buffers_sampled`] names `buffer` for `column`.
    fn is_shared(column: &ArrayRef, buffer: &Buffer, step: usize) -> bool {
        let batch = batch_of(vec![Arc::clone(column)]);
        shared_view_buffers_sampled(&batch, step).contains(&buffer.data_ptr())
    }

    /// Read in full, a buffer is shared when its valid, long views reference
    /// more than twice its bytes, whatever the column type and however the
    /// column lists it.
    #[test]
    fn test_shared_view_buffers_counts_valid_long_views_per_allocation() {
        let buffer = Buffer::from(vec![b'x'; 1000]);
        let long = |n: usize| vec![Some((0, 0, 100)); n];
        let utf8 = |values: &[Option<(usize, usize, usize)>]| {
            views_of::<StringViewType>(std::slice::from_ref(&buffer), values, (0, 0, 100))
        };
        // 20 views of 100 bytes are twice the buffer, 21 are more
        assert!(!is_shared(&utf8(&long(20)), &buffer, 1));
        assert!(is_shared(&utf8(&long(21)), &buffer, 1));
        let binary = views_of::<BinaryViewType>(
            std::slice::from_ref(&buffer),
            &long(21),
            (0, 0, 100),
        );
        assert!(is_shared(&binary, &buffer, 1));

        // Inline values and null rows do not count: 15 long views, 200
        // inline ones of 4 bytes and 10 null rows that point at 100 bytes
        let mut values = long(15);
        values.extend(vec![Some((0, 0, 4)); 200]);
        values.extend(vec![None; 10]);
        assert!(!is_shared(&utf8(&values), &buffer, 1));

        // Two entries for one allocation count together, also as slices
        let twice = [buffer.clone(), buffer.slice(500)];
        let mut values = vec![Some((0, 0, 100)); 11];
        values.extend(vec![Some((1, 0, 100)); 11]);
        let column = views_of::<StringViewType>(&twice, &values, (0, 0, 100));
        assert!(is_shared(&column, &buffer, 1));
        // And a slice of an array counts its own rows only
        let column = utf8(&long(40));
        assert!(is_shared(&column, &buffer, 1));
        assert!(!is_shared(&column.slice(10, 20), &buffer, 1));
    }

    /// One view in 16 is read, at a place that varies from run to run.
    #[test]
    fn test_shared_view_buffers_reads_one_view_in_step() {
        let rows = 1600;
        // A plain buffer in which every 16th value is long: 100 values of
        // 1000 bytes and 1500 of 20, each stored once
        let mut values = Vec::with_capacity(rows);
        let mut offset = 0;
        for i in 0..rows {
            let len = if i % 16 == 0 { 1000 } else { 20 };
            values.push(Some((0, offset, len)));
            offset += len;
        }
        let buffer = Buffer::from(vec![b'x'; offset]);
        let column = views_of::<StringViewType>(
            std::slice::from_ref(&buffer),
            &values,
            (0, 0, 20),
        );
        assert!(!is_shared(&column, &buffer, SHARED_VIEW_SAMPLE_STEP));

        // A dictionary of 100 values of 1000 bytes in which every 16th row
        // is null and every 16th is inline
        let buffer = Buffer::from(vec![b'x'; 100_000]);
        let values: Vec<_> = (0..rows)
            .map(|i| match i % 16 {
                0 => None,
                1 => Some((0, 0, 4)),
                _ => Some((0, i % 100 * 1000, 1000)),
            })
            .collect();
        let column = views_of::<StringViewType>(
            std::slice::from_ref(&buffer),
            &values,
            (0, 0, 20),
        );
        assert!(is_shared(&column, &buffer, SHARED_VIEW_SAMPLE_STEP));
    }

    /// A buffer that the sample takes for shared by mistake (long values at
    /// the places that are read, inline ones elsewhere) is left out of one
    /// copy at most: the next copy judges it by the batch stored last then.
    #[tokio::test]
    async fn test_topk_compaction_releases_buffer_taken_for_shared() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Int64, false),
            Field::new("s", DataType::Utf8View, false),
        ]));
        // Rows 0 and 1 of each batch enter the heap, except in the first one
        let mut next_key = 0;
        let mut batch = |column: ArrayRef| {
            let mut keys: Vec<i64> = (0..1600).collect();
            if next_key < 0 {
                keys.fill(5000);
                (keys[0], keys[1]) = (next_key, next_key - 1);
            }
            next_key -= 2;
            let columns: Vec<ArrayRef> = vec![Arc::new(Int64Array::from(keys)), column];
            RecordBatch::try_new(Arc::clone(&schema), columns)
        };
        // 1600 values of 100 bytes fill a buffer of their own
        let plain_values: Vec<_> = (0..1600).map(|i| Some((0, i * 100, 100))).collect();
        let plain = || {
            let buffer = [Buffer::from(vec![b'x'; 160_000])];
            views_of::<StringViewType>(&buffer, &plain_values, (0, 0, 100))
        };
        // 1000 bytes at rows 0 and 1 and at the 100 places that are read
        let odd = Buffer::from(vec![b'y'; 300_000]);
        let mut values = vec![Some((0, 0, 4)); 1600];
        for i in 0..100 {
            values[sampled_view(i, SHARED_VIEW_SAMPLE_STEP)] = Some((0, i * 1000, 1000));
        }
        (values[0], values[1]) = (Some((0, 0, 1000)), Some((0, 1000, 1000)));
        let odd_column =
            views_of::<StringViewType>(std::slice::from_ref(&odd), &values, (0, 0, 20));

        let mut topk = view_topk(&schema, "key", 20)?;
        topk.insert_batch(batch(plain())?)?;
        topk.insert_batch(batch(plain())?)?;
        topk.insert_batch(batch(odd_column)?)?;
        let mut most = 0;
        for _ in 0..20 {
            topk.insert_batch(batch(plain())?)?;
            most = most.max(topk.heap.store.batches_size);
        }
        let entries = topk.heap.store.batches.values();
        let mut buffers = entries.flat_map(|entry| view_buffers(entry.batch.column(1)));
        assert!(buffers.all(|held| held.data_ptr() != odd.data_ptr()));
        // It is in the size recorded when the batch after that copy is stored,
        // and the next copy comes at twice that size
        assert!(
            most < 3 * (300_000 + 160_000),
            "the store held {most} bytes"
        );
        Ok(())
    }

    /// The scaled sample is compared without overflow.
    #[test]
    fn test_sample_shares_values_does_not_overflow() {
        // 2^20 sampled views of 1 MiB out of 2^24, in a buffer of 1 MiB
        #[cfg(target_pointer_width = "64")]
        assert!(sample_shares_values(1 << 40, 1 << 20, 1 << 24, 1 << 20));
        // 2^10 sampled views of 1 MiB out of 2^20: the product exceeds `u32`
        assert!(sample_shares_values(1 << 30, 1 << 10, 1 << 20, 1 << 20));
        assert!(!sample_shares_values(1 << 20, 1 << 10, 1 << 20, 1 << 30));
        // Exactly twice the capacity is not more than twice
        assert!(!sample_shares_values(2000, 10, 160, 16_000));
        assert!(sample_shares_values(2001, 10, 160, 16_000));
        assert!(!sample_shares_values(
            usize::MAX,
            usize::MAX,
            usize::MAX,
            usize::MAX
        ));
        assert!(sample_shares_values(
            usize::MAX,
            1,
            usize::MAX,
            usize::MAX / 4
        ));
        assert!(!sample_shares_values(0, 0, 0, 0));
    }

    /// The size the store must outgrow is recorded when the first batch after
    /// a copy is stored, whatever that batch holds: a large one raises the
    /// size at which the next copy comes to twice the store with it, and is
    /// itself copied out then.
    #[tokio::test]
    async fn test_topk_compaction_after_large_first_batch() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Int64, false),
            Field::new("s", DataType::Utf8View, false),
        ]));
        // Rows 0 and 1 of a batch have the keys `key` and `key - 1`, the
        // others do not pass the filter. Each batch has a buffer of `bytes`
        // of its own, which its 1000 values of 100 bytes are spread over
        let batch = |key: i64, bytes: usize| {
            let mut keys = vec![5000; 1000];
            (keys[0], keys[1]) = (key, key - 1);
            let values: Vec<_> = (0..1000).map(|i| (i * (bytes / 1000), 100)).collect();
            let column = views_into(&Buffer::from(vec![b'x'; bytes]), &values);
            let columns: Vec<ArrayRef> = vec![Arc::new(Int64Array::from(keys)), column];
            RecordBatch::try_new(Arc::clone(&schema), columns)
        };
        let large = |topk: &TopK| {
            let entries = topk.heap.store.batches.values();
            let mut buffers =
                entries.flat_map(|entry| view_buffers(entry.batch.column(1)));
            buffers.any(|held| held.capacity() == 1_000_000)
        };
        let mut topk = view_topk(&schema, "key", 20)?;
        // Batches of 100 KB until the values are copied
        let mut key = 0;
        topk.insert_batch(batch(key, 100_000)?)?;
        while topk.heap.store.batches_size >= 100_000 {
            key -= 2;
            assert!(key > -40, "no copy after 20 batches");
            topk.insert_batch(batch(key, 100_000)?)?;
        }
        // The first batch after the copy has 1 MB, and its rows stay in the
        // heap. It is recorded with the store, so the next copy comes when
        // batches of 250 KB have added more than 1 MB
        topk.insert_batch(batch(-1_000_000, 1_000_000)?)?;
        assert!(large(&topk));
        let (mut most, mut batches) = (0, 0);
        while large(&topk) {
            batches += 1;
            assert!(batches <= 8, "the large buffer is kept");
            key -= 2;
            topk.insert_batch(batch(key, 250_000)?)?;
            most = most.max(topk.heap.store.batches_size);
        }
        assert_eq!(batches, 5);
        assert!(
            most < 2 * 1_000_000 + 300_000,
            "the store held {most} bytes"
        );
        assert!(topk.heap.store.batches_size < 100_000);
        Ok(())
    }

    /// A dictionary that the sample does not take for shared (its rows
    /// reference 1.5 times its bytes) has the values of its kept rows copied
    /// once and comes back: the store then holds the dictionary and those
    /// values, and does not copy again.
    #[tokio::test]
    async fn test_topk_compaction_bounds_missed_dictionary() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Int64, false),
            Field::new("s", DataType::Utf8View, false),
        ]));
        // Rows 0 and 1 of each batch enter the heap, except in the first one
        let mut next_key = 0;
        let mut batch = |buffer: &Buffer, values: &[(usize, usize)]| {
            let mut keys: Vec<i64> = (0..1000).collect();
            if next_key < 0 {
                keys.fill(1000);
                (keys[0], keys[1]) = (next_key, next_key - 1);
            }
            next_key -= 2;
            let keys = Arc::new(Int64Array::from(keys));
            let columns: Vec<ArrayRef> = vec![keys, views_into(buffer, values)];
            RecordBatch::try_new(Arc::clone(&schema), columns)
        };
        let plain: Vec<_> = (0..1000).map(|i| (i * 100, 100)).collect();
        // 450 rows reference the 300 values of 1000 bytes, 550 are inline
        let shared: Vec<_> = (0..1000)
            .map(|i| {
                if i < 450 {
                    (i % 300 * 1000, 1000)
                } else {
                    (0, 4)
                }
            })
            .collect();
        let (first, second) = (
            Buffer::from(vec![b'x'; 100_000]),
            Buffer::from(vec![b'y'; 100_000]),
        );
        let dictionary = Buffer::from(vec![b'z'; 300_000]);
        let mut topk = view_topk(&schema, "key", 20)?;
        topk.insert_batch(batch(&first, &plain)?)?;
        topk.insert_batch(batch(&second, &plain)?)?;
        let mut most = 0;
        for _ in 0..20 {
            topk.insert_batch(batch(&dictionary, &shared)?)?;
            most = most.max(topk.heap.store.batches_size);
        }
        // The dictionary, the values of the 20 kept rows, and their keys and
        // views in a few batches
        assert!(
            most < 300_000 + 20 * 1000 + 8192,
            "the store held {most} bytes"
        );
        Ok(())
    }

    /// A `Utf8View` array with one view per `(offset, len)` into `buffer`.
    fn views_into(buffer: &Buffer, values: &[(usize, usize)]) -> ArrayRef {
        let views = values.iter().map(|&(offset, len)| {
            make_view(&buffer[offset..offset + len], 0, offset as u32)
        });
        let array = StringViewArray::try_new(views.collect(), vec![buffer.clone()], None);
        Arc::new(array.unwrap())
    }

    /// A batch of `columns`.
    fn batch_of(columns: Vec<ArrayRef>) -> RecordBatch {
        let columns = columns.into_iter().enumerate();
        let columns = columns.map(|(i, c)| (format!("c{i}"), c, true));
        RecordBatch::try_from_iter_with_nullable(columns).unwrap()
    }

    /// Runs [`compact_view_buffers`] on `batch` with a reservation of `pool`
    /// and checks that the values are unchanged and that the reservation grew
    /// by the capacity of the new buffers and views. Returns the batch,
    /// compacted or not, and whether it changed.
    fn compact_in(batch: &RecordBatch, pool: Arc<dyn MemoryPool>) -> (RecordBatch, bool) {
        let reservation = MemoryConsumer::new("test").register(&pool);
        let compacted = compact_view_buffers(batch, &reservation, &[]).unwrap();
        let (compacted, changed) = match compacted {
            ViewCompaction::Copied(compacted) => (compacted, true),
            ViewCompaction::Unchanged | ViewCompaction::Refused => (batch.clone(), false),
        };
        let mut new_bytes = 0;
        for c in 0..batch.num_columns() {
            assert_eq!(compacted.column(c).as_ref(), batch.column(c).as_ref());
            if !Arc::ptr_eq(compacted.column(c), batch.column(c)) {
                // The new views
                new_bytes += batch.num_rows() * size_of::<u128>();
            }
            let old: Vec<_> = view_buffers(batch.column(c))
                .iter()
                .map(Buffer::as_ptr)
                .collect();
            let new = view_buffers(compacted.column(c));
            new_bytes += (new.iter())
                .filter(|buffer| !old.contains(&buffer.as_ptr()))
                .map(Buffer::capacity)
                .sum::<usize>();
        }
        assert_eq!(reservation.size(), new_bytes);
        (compacted, changed)
    }

    fn compact(batch: &RecordBatch) -> (RecordBatch, bool) {
        compact_in(batch, Arc::new(UnboundedMemoryPool::default()))
    }

    /// The data buffers of a view column, none for another type.
    fn view_buffers(column: &ArrayRef) -> Vec<Buffer> {
        match column.data_type() {
            DataType::Utf8View => column.as_string_view().data_buffers().to_vec(),
            DataType::BinaryView => column.as_binary_view().data_buffers().to_vec(),
            _ => vec![],
        }
    }

    /// Whether column `c` of `batch` references a data buffer of `source`.
    fn keeps(batch: &RecordBatch, c: usize, source: &ArrayRef) -> bool {
        let sources = view_buffers(source);
        let sources: Vec<_> = sources.iter().map(Buffer::data_ptr).collect();
        let buffers = view_buffers(batch.column(c));
        buffers.iter().any(|b| sources.contains(&b.data_ptr()))
    }

    /// The first `rows` of `n` 64-byte strings that fill one buffer.
    fn sparse_views(n: usize, rows: usize) -> ArrayRef {
        let values = (0..n).map(|v| Some(format!("{v:064}")));
        let array = view_strings(64 * n as u32, values);
        assert_eq!(array.data_buffers().len(), 1);
        assert_eq!(
            array.data_buffers()[0].capacity(),
            64 * n,
            "the sparse/dense cases rely on a buffer of exactly 64 * n bytes"
        );
        Arc::new(array.slice(0, rows))
    }

    /// Values are copied out of a buffer of which the rows use less than
    /// half, in `Utf8View` and `BinaryView` columns; denser buffers, inline
    /// values and other types are kept as they are.
    #[test]
    fn test_compact_view_buffers_copies_from_sparse_buffers() {
        // 1024 values of 64 bytes, a buffer of 64 KiB: 511 rows use less than
        // half of it, 512 rows exactly half
        let sparse = sparse_views(1024, 511);
        let (compacted, changed) = compact(&batch_of(vec![Arc::clone(&sparse)]));
        assert!(changed && !keeps(&compacted, 0, &sparse));
        assert_eq!(data_buffer_bytes(&compacted, 0), 511 * 64);

        let dense = sparse_views(1024, 512);
        assert!(!compact(&batch_of(vec![dense])).1);

        let inline: ArrayRef = Arc::new(StringViewArray::from(vec!["x"; 1024]));
        let int: ArrayRef = Arc::new(Int32Array::from(vec![1; 1024]));
        assert!(!compact(&batch_of(vec![inline, int])).1);

        let mut builder = BinaryViewBuilder::new().with_fixed_block_size(64 * 1024);
        for v in 0..1024u32 {
            builder.append_value([0xff, (v % 251) as u8].repeat(32));
        }
        let binary: ArrayRef = Arc::new(builder.finish());
        let (compacted, changed) = compact(&batch_of(vec![binary.slice(0, 10)]));
        assert!(changed && !keeps(&compacted, 0, &binary));
    }

    /// An allocation is judged on the bytes all view columns reference in
    /// it: copied out of in every column, or in none.
    #[test]
    fn test_compact_view_buffers_judges_allocations_across_columns() {
        // Two slices of one allocation of 64 KiB in two columns, each sparse
        // on its own; 2 x 256 rows of 64 bytes use exactly half of it, 2 x 255
        // less
        let values = (0..1024).map(|v| Some(format!("{v:064}")));
        let full: ArrayRef = Arc::new(view_strings(64 * 1024, values));
        let data = full.as_string_view().data_buffers()[0].clone();
        let low = data.slice_with_length(0, 32 * 1024);
        let high = data.slice_with_length(32 * 1024, 32 * 1024);
        let rows: Vec<_> = (0..256).map(|v| (v * 64, 64)).collect();
        let batch = batch_of(vec![views_into(&low, &rows), views_into(&high, &rows)]);
        assert!(!compact(&batch).1);
        let rows = &rows[..255];
        let batch = batch_of(vec![views_into(&low, rows), views_into(&high, rows)]);
        let (compacted, changed) = compact(&batch);
        assert!(changed && !keeps(&compacted, 0, &full) && !keeps(&compacted, 1, &full));
    }

    /// Small buffers are merged into one when that reduces their number, and
    /// not when it would only copy one buffer again. A small buffer whose
    /// bytes many views share is not merged, since copying would expand them.
    #[test]
    fn test_compact_view_buffers_merges_small_buffers() {
        let concat = |a: &ArrayRef, b: &ArrayRef| {
            arrow::compute::concat(&[a.as_ref(), b.as_ref()]).unwrap()
        };
        let one = sparse_views(16, 16);
        assert!(!compact(&batch_of(vec![Arc::clone(&one)])).1);

        let sparse = sparse_views(1024, 10);
        for other in [sparse_views(32, 32), Arc::clone(&sparse)] {
            let (compacted, changed) = compact(&batch_of(vec![concat(&one, &other)]));
            assert!(changed);
            assert_eq!(view_buffers(compacted.column(0)).len(), 1);
        }

        let value = Buffer::from(b"repeated-13-b".to_vec());
        let repeated = views_into(&value, &[(0, 13); 100]);
        let column = concat(&repeated, &sparse);
        let (compacted, changed) = compact(&batch_of(vec![column]));
        assert!(
            changed && keeps(&compacted, 0, &repeated) && !keeps(&compacted, 0, &sparse)
        );
    }

    /// Buffers the caller names as shared are neither copied nor merged.
    #[test]
    fn test_compact_view_buffers_leaves_shared_buffers() -> Result<()> {
        let (sparse, small, other) = (
            sparse_views(1024, 10),
            sparse_views(16, 16),
            sparse_views(32, 32),
        );
        let column =
            arrow::compute::concat(&[sparse.as_ref(), small.as_ref(), other.as_ref()])
                .unwrap();
        let batch = batch_of(vec![column]);
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let reservation = MemoryConsumer::new("test").register(&pool);
        let ptr = |array: &ArrayRef| view_buffers(array)[0].data_ptr();

        // All three buffers go into one copy
        let ViewCompaction::Copied(compacted) =
            compact_view_buffers(&batch, &reservation, &[])?
        else {
            panic!("nothing was copied")
        };
        assert_eq!(view_buffers(compacted.column(0)).len(), 1);

        // The sparse one is kept, the small ones are merged
        let shared = [ptr(&sparse)];
        let ViewCompaction::Copied(compacted) =
            compact_view_buffers(&batch, &reservation, &shared)?
        else {
            panic!("nothing was copied")
        };
        assert!(keeps(&compacted, 0, &sparse) && !keeps(&compacted, 0, &small));
        assert_eq!(view_buffers(compacted.column(0)).len(), 2);

        // A small one is kept, the other is copied with the sparse one
        let shared = [ptr(&small)];
        let ViewCompaction::Copied(compacted) =
            compact_view_buffers(&batch, &reservation, &shared)?
        else {
            panic!("nothing was copied")
        };
        assert!(keeps(&compacted, 0, &small) && !keeps(&compacted, 0, &sparse));
        assert_eq!(view_buffers(compacted.column(0)).len(), 2);

        // Nothing to copy
        let shared = [ptr(&sparse), ptr(&small), ptr(&other)];
        let unchanged = compact_view_buffers(&batch, &reservation, &shared)?;
        assert!(matches!(unchanged, ViewCompaction::Unchanged));
        Ok(())
    }

    /// A buffer that only null views reference is dropped. If the pool refuses
    /// the copy, the batch is left as it is.
    #[test]
    fn test_compact_view_buffers_leaves_batch_when_pool_refuses() {
        let sparse = sparse_views(1024, 10);
        let other = sparse_views(1024, 10);
        let column = arrow::compute::concat(&[sparse.as_ref(), other.as_ref()]).unwrap();
        let s = column.as_string_view();
        let nulls = NullBuffer::from_iter((0..20).map(|i| i < 10));
        let column: ArrayRef = Arc::new(StringViewArray::new(
            s.views().clone(),
            s.data_buffers().to_vec(),
            Some(nulls),
        ));
        let batch = batch_of(vec![column]);

        let (compacted, changed) = compact(&batch);
        assert!(
            changed && !keeps(&compacted, 0, &sparse) && !keeps(&compacted, 0, &other)
        );

        // One byte short of the copy (640 bytes) and the new views (320 bytes)
        let refusing = Arc::new(GreedyMemoryPool::new(959));
        let (compacted, changed) = compact_in(&batch, refusing);
        assert!(
            !changed && keeps(&compacted, 0, &sparse) && keeps(&compacted, 0, &other)
        );
    }

    /// A dense buffer is kept, not copied again, when a sparse buffer of the
    /// same column is copied out, and a column with only dense buffers is not
    /// rewritten.
    #[test]
    fn test_compact_view_buffers_keeps_dense_buffers() {
        let dense = sparse_views(1024, 1024);
        let sparse = sparse_views(1024, 10);
        let mixed = arrow::compute::concat(&[dense.as_ref(), sparse.as_ref()]).unwrap();
        let only_dense = sparse_views(1034, 1034);
        let batch = batch_of(vec![mixed, Arc::clone(&only_dense)]);

        let (compacted, changed) = compact(&batch);
        assert!(
            changed && keeps(&compacted, 0, &dense) && !keeps(&compacted, 0, &sparse)
        );
        assert_eq!(view_buffers(compacted.column(0)).len(), 2);
        assert!(Arc::ptr_eq(compacted.column(1), batch.column(1)));
    }
}
