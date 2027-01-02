// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Partial Sort deals with input data that partially
//! satisfies the required sort order. Such an input data can be
//! partitioned into segments where each segment already has the
//! required information for lexicographic sorting so sorting
//! can be done without loading the entire dataset.
//!
//! Consider a sort plan having an input with ordering `a ASC, b ASC`
//!
//! ```text
//! +---+---+---+
//! | a | b | d |
//! +---+---+---+
//! | 0 | 0 | 3 |
//! | 0 | 0 | 2 |
//! | 0 | 1 | 1 |
//! | 0 | 2 | 0 |
//! +---+---+---+
//! ```
//!
//! and required ordering for the plan is `a ASC, b ASC, d ASC`.
//! The first 3 rows(segment) can be sorted as the segment already
//! has the required information for the sort, but the last row
//! requires further information as the input can continue with a
//! batch with a starting row where a and b does not change as below
//!
//! ```text
//! +---+---+---+
//! | a | b | d |
//! +---+---+---+
//! | 0 | 2 | 4 |
//! +---+---+---+
//! ```
//!
//! The plan buffers the trailing prefix group across incoming batches and
//! continues partial sorting once that group is complete.

use std::fmt::Debug;
use std::ops::Range;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};

use crate::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use crate::sorts::sort::sort_batch;
use crate::spill::spill_manager::GetSlicedSize;
use crate::statistics::{ChildStats, StatisticsArgs};
use crate::stream::EmptyRecordBatchStream;
use crate::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, Distribution, ExecutionPlan,
    ExecutionPlanProperties, Partitioning, PlanProperties, ReplaceChildrenOptions,
    SendableRecordBatchStream, Statistics, validate_child_count,
};

use arrow::compute::{
    SortColumn, concat, concat_batches, interleave_record_batch, lexsort_to_indices,
};
use arrow::datatypes::SchemaRef;
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use arrow_ord::ord::make_comparator;
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::utils::evaluate_partition_ranges;
use datafusion_common::utils::memory::RecordBatchMemoryCounter;
use datafusion_common::{DataFusionError, Result};
use datafusion_execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion_execution::{RecordBatchStream, TaskContext};
use datafusion_physical_expr::{LexOrdering, PhysicalExpr};
use datafusion_physical_expr_common::sort_expr::OrderingRequirements;

use futures::{Stream, StreamExt};
use log::trace;

/// Sort execution plan for inputs that are already partially sorted.
///
/// This operator takes input ordered by a prefix of the required ordering, and
/// produces output ordered by the required ordering, emitting rows sooner
/// (streaming) and using less peak memory than [`SortExec`] which must buffer
/// all rows before producing any output.
///
/// [`PartialSortExec`] relies on the property that rows with the same sort
/// prefix are contiguous, so it can sort one prefix group at a time, emitting
/// completed groups without reading (and buffering) the entire input.
///
/// For example, if the required output is `(a, b, c)`, but the input is only
/// ordered by `(a, b)`, `PartialSortExec` sorts only within each `(a, b)`
/// group to produce output ordered by `(a, b, c)`.
///
/// ```text
/// input ordered by a, b              output ordered by a, b, c
///
/// +---+---+---+                      +---+---+---+
/// | a | b | c |                      | a | b | c |
/// +---+---+---+                      +---+---+---+
/// | 0 | 0 | 3 |  --  new group  -->  | 0 | 0 | 1 |
/// | 0 | 0 | 2 |                      | 0 | 0 | 2 |
/// | 0 | 0 | 1 |                      | 0 | 0 | 3 |
/// | 0 | 1 | 1 |  --  new group  -->  | 0 | 1 | 1 |
/// | 0 | 2 | 4 |  --  new group  -->  | 0 | 2 | 0 |
/// | 0 | 2 | 0 |                      | 0 | 2 | 4 |
/// | 1 | 0 | 5 |  --  new group  -->  | 1 | 0 | 5 |
/// +---+---+---+                      +---+---+---+
/// ```
///
/// # Buffering and Emitting Rows
///
/// [`PartialSortExec`] buffers rows only until it can *prove* a prefix group
/// will never be seen again, then sorts and emits buffered rows. A group is
/// guaranteed to never be seen again once a row with a *different* prefix
/// value arrives. This relies on the input's existing ordering guarantees.
///
/// Using the example from above, rows accumulate in the in-memory buffer in
/// batches. As long as the `(a, b)` prefix keeps repeating, more rows are
/// buffered.
///
/// ```text
///            Buffer
///        +---+---+---+
///        | a | b | c |
///        +---+---+---+
///        | 0 | 0 | 3 |
///        | 0 | 0 | 2 |
///        | 0 | 0 | 1 |
///        +---+---+---+
/// ```
///
/// Once a batch arrives that contains a new `(a, b)` prefix, e.g. `(0, 2)`:
/// every buffered row for previous prefixes may be emitted:
///
/// ```text
///            Buffer
///        +---+---+---+
///        | a | b | c |
///        +---+---+---+
///        | 0 | 0 | 3 |
///        | 0 | 0 | 2 |
///        | 0 | 0 | 1 |
///        | 0 | 1 | 1 |  <-- first row of new batch, new prefix
///        | 0 | 2 | 4 |  <-- new prefix
///        | 0 | 2 | 0 |
///        | 1 | 0 | 5 |  <-- last row of new batch, new prefix
///        +---+---+---+
/// ```
///
/// Once known complete, each prefix group is sorted by the remaining suffix
/// ordering and emitted as a [`RecordBatch`]. Any rows from the most recently
/// seen prefix remain buffered, as more rows with the same prefix may arrive in
/// future batches.
///
/// ```text
///          Emitted      <-- fully sorted on (a, b, c)
///        +---+---+---+
///        | a | b | c |
///        +---+---+---+
///        | 0 | 0 | 1 |   <-- completed group
///        | 0 | 0 | 2 |
///        | 0 | 0 | 3 |
///        | 0 | 1 | 1 |   <-- completed group
///        | 0 | 2 | 0 |   <-- completed group
///        | 0 | 2 | 4 |
///        +---+---+---+
///
///            Buffer
///        +---+---+---+
///        | a | b | c |
///        +---+---+---+
///        | 1 | 0 | 5 |   <-- (possibly) in progress group
///        +---+---+---+
/// ```
///
/// [`SortExec`]: crate::sorts::sort::SortExec
#[derive(Debug, Clone)]
pub struct PartialSortExec {
    /// Input schema
    pub(crate) input: Arc<dyn ExecutionPlan>,
    /// Sort expressions
    expr: LexOrdering,
    /// Length of continuous matching columns of input that satisfy
    /// the required ordering for the sort
    common_prefix_length: usize,
    /// Containing all metrics set created during sort
    metrics_set: ExecutionPlanMetricsSet,
    /// Preserve partitions of input plan. If false, the input partitions
    /// will be sorted and merged into a single output partition.
    preserve_partitioning: bool,
    /// Fetch highest/lowest n results
    fetch: Option<usize>,
    /// Cache holding plan properties like equivalences, output partitioning etc.
    cache: Arc<PlanProperties>,
}

impl PartialSortExec {
    /// Create a new partial sort execution plan
    pub fn new(
        expr: LexOrdering,
        input: Arc<dyn ExecutionPlan>,
        common_prefix_length: usize,
    ) -> Self {
        debug_assert!(common_prefix_length > 0);
        let preserve_partitioning = false;
        let cache = Self::compute_properties(&input, expr.clone(), preserve_partitioning)
            .unwrap();
        Self {
            input,
            expr,
            common_prefix_length,
            metrics_set: ExecutionPlanMetricsSet::new(),
            preserve_partitioning,
            fetch: None,
            cache: Arc::new(cache),
        }
    }

    /// Whether this `PartialSortExec` preserves partitioning of the children
    pub fn preserve_partitioning(&self) -> bool {
        self.preserve_partitioning
    }

    /// Specify the partitioning behavior of this partial sort exec
    ///
    /// If `preserve_partitioning` is true, sorts each partition
    /// individually, producing one sorted stream for each input partition.
    ///
    /// If `preserve_partitioning` is false, sorts and merges all
    /// input partitions producing a single, sorted partition.
    pub fn with_preserve_partitioning(mut self, preserve_partitioning: bool) -> Self {
        self.preserve_partitioning = preserve_partitioning;
        Arc::make_mut(&mut self.cache).partitioning =
            Self::output_partitioning_helper(&self.input, self.preserve_partitioning);
        self
    }

    /// Modify how many rows to include in the result
    ///
    /// If None, then all rows will be returned, in sorted order.
    /// If Some, then only the top `fetch` rows will be returned.
    /// This can reduce the memory pressure required by the sort
    /// operation since rows that are not going to be included
    /// can be dropped.
    pub fn with_fetch(mut self, fetch: Option<usize>) -> Self {
        self.fetch = fetch;
        self
    }

    /// Input schema
    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }

    /// Sort expressions
    pub fn expr(&self) -> &LexOrdering {
        &self.expr
    }

    /// If `Some(fetch)`, limits output to only the first "fetch" items
    pub fn fetch(&self) -> Option<usize> {
        self.fetch
    }

    /// Common prefix length
    pub fn common_prefix_length(&self) -> usize {
        self.common_prefix_length
    }

    fn output_partitioning_helper(
        input: &Arc<dyn ExecutionPlan>,
        preserve_partitioning: bool,
    ) -> Partitioning {
        // Get output partitioning:
        if preserve_partitioning {
            input.output_partitioning().clone()
        } else {
            Partitioning::UnknownPartitioning(1)
        }
    }

    /// This function creates the cache object that stores the plan properties such as schema, equivalence properties, ordering, partitioning, etc.
    fn compute_properties(
        input: &Arc<dyn ExecutionPlan>,
        sort_exprs: LexOrdering,
        preserve_partitioning: bool,
    ) -> Result<PlanProperties> {
        // Calculate equivalence properties; i.e. reset the ordering equivalence
        // class with the new ordering:
        let mut eq_properties = input.equivalence_properties().clone();
        eq_properties.reorder(sort_exprs)?;

        // Get output partitioning:
        let output_partitioning =
            Self::output_partitioning_helper(input, preserve_partitioning);

        Ok(PlanProperties::new(
            eq_properties,
            output_partitioning,
            input.pipeline_behavior(),
            input.boundedness(),
        ))
    }
}

impl DisplayAs for PartialSortExec {
    fn fmt_as(
        &self,
        t: DisplayFormatType,
        f: &mut std::fmt::Formatter,
    ) -> std::fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                let common_prefix_length = self.common_prefix_length;
                match self.fetch {
                    Some(fetch) => {
                        write!(
                            f,
                            "PartialSortExec: TopK(fetch={fetch}), expr=[{}], common_prefix_length=[{common_prefix_length}]",
                            self.expr
                        )
                    }
                    None => write!(
                        f,
                        "PartialSortExec: expr=[{}], common_prefix_length=[{common_prefix_length}]",
                        self.expr
                    ),
                }
            }
            DisplayFormatType::TreeRender => match self.fetch {
                Some(fetch) => {
                    writeln!(f, "{}", self.expr)?;
                    writeln!(f, "limit={fetch}")
                }
                None => {
                    writeln!(f, "{}", self.expr)
                }
            },
        }
    }
}

impl ExecutionPlan for PartialSortExec {
    fn name(&self) -> &'static str {
        "PartialSortExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn fetch(&self) -> Option<usize> {
        self.fetch
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        self.input_distribution_requirements().into_per_child()
    }

    fn input_distribution_requirements(&self) -> crate::InputDistributionRequirements {
        crate::InputDistributionRequirements::new(if self.preserve_partitioning {
            vec![Distribution::UnspecifiedDistribution]
        } else {
            vec![Distribution::SinglePartition]
        })
    }

    fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
        let prefix = self.expr[..self.common_prefix_length].to_vec();
        vec![LexOrdering::new(prefix).map(OrderingRequirements::from)]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        crate::apply_expression_roots(
            self.expr.iter().map(|sort_expr| &sort_expr.expr),
            f,
        )
    }

    fn replace_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
        options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        validate_child_count!(self, children);
        match options.children_properties {
            ChildrenPropertiesMode::Keep => Ok(Arc::new(Self {
                input: children.swap_remove(0),
                metrics_set: ExecutionPlanMetricsSet::new(),
                ..Self::clone(&*self)
            })),
            ChildrenPropertiesMode::Recompute => {
                let new_partial_sort = PartialSortExec::new(
                    self.expr.clone(),
                    Arc::clone(&children[0]),
                    self.common_prefix_length,
                )
                .with_fetch(self.fetch)
                .with_preserve_partitioning(self.preserve_partitioning);

                Ok(Arc::new(new_partial_sort))
            }
        }
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }

    fn with_new_children_and_same_properties(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Keep),
        )
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        trace!(
            "Start PartialSortExec::execute for partition {} of context session_id {} and task_id {:?}",
            partition,
            context.session_id(),
            context.task_id()
        );

        let input = self.input.execute(partition, Arc::clone(&context))?;

        trace!("End PartialSortExec's input.execute for partition: {partition}");

        // Make sure common prefix length is larger than 0
        // Otherwise, we should use SortExec.
        debug_assert!(self.common_prefix_length > 0);

        let reservation = MemoryConsumer::new(format!("PartialSortStream[{partition}]"))
            .register(context.memory_pool());

        Ok(Box::pin(PartialSortStream {
            input,
            expr: self.expr.clone(),
            common_prefix_length: self.common_prefix_length,
            suffix_ordering: LexOrdering::new(
                self.expr.iter().skip(self.common_prefix_length).cloned(),
            ),
            pending_prefix_batches: vec![],
            pending_memory_counter: RecordBatchMemoryCounter::new(),
            reservation,
            fetch: self.fetch,
            is_closed: false,
            baseline_metrics: BaselineMetrics::new(&self.metrics_set, partition),
        }))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics_set.clone_inner())
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition)]
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        Ok(Arc::clone(&input_stats[0]))
    }
}

struct PartialSortStream {
    /// The input plan
    input: SendableRecordBatchStream,
    /// Sort expressions
    expr: LexOrdering,
    /// Length of prefix common to input ordering and required ordering of plan
    /// should be more than 0 otherwise PartialSort is not applicable
    common_prefix_length: usize,
    /// Sort expressions not already satisfied by the input ordering
    suffix_ordering: Option<LexOrdering>,
    /// Fragments of the trailing prefix group that is not ready for sort
    pending_prefix_batches: Vec<RecordBatch>,
    /// Tracks unique Arrow buffers retained by `pending_prefix_batches`
    pending_memory_counter: RecordBatchMemoryCounter,
    /// Memory reservation for buffered prefix batches and transient sort work
    reservation: MemoryReservation,
    /// Fetch top N results
    fetch: Option<usize>,
    /// Whether the stream has finished returning all of its data or not
    is_closed: bool,
    /// Execution metrics
    baseline_metrics: BaselineMetrics,
}

/// Describes completed prefix groups without concatenating their backing batches.
///
/// The batches are treated as one logical batch. For example, batches with 3 and
/// 5 rows have `batch_ends = [3, 8]`. With `prefix_ends = [5, 8]`, the first
/// prefix consists of rows `0..3` from the first batch and rows `0..2` from the
/// second batch, while the second prefix consists of rows `2..5` from the second
/// batch.
///
/// This mapping lets the multi-prefix path concatenate only suffix sort columns
/// for prefixes spanning batches. Payload columns remain in their original
/// batches until the final interleave materializes the output.
#[derive(Debug)]
struct CompletedPrefixes {
    /// Backing batches containing only completed prefix groups.
    batches: Vec<RecordBatch>,
    /// Exclusive logical row offset for each backing batch.
    batch_ends: Vec<usize>,
    /// Exclusive logical row offset for each completed prefix group.
    prefix_ends: Vec<usize>,
}

impl CompletedPrefixes {
    fn new(batches: Vec<RecordBatch>, prefix_ends: Vec<usize>) -> Self {
        debug_assert!(!batches.is_empty());
        debug_assert!(batches.iter().all(|batch| batch.num_rows() > 0));
        debug_assert!(prefix_ends.array_windows().all(|[a, b]| a < b));

        let mut total_rows = 0;
        let batch_ends = batches
            .iter()
            .map(|batch| {
                total_rows += batch.num_rows();
                total_rows
            })
            .collect::<Vec<_>>();
        debug_assert_eq!(prefix_ends.last().copied(), Some(total_rows));

        Self {
            batches,
            batch_ends,
            prefix_ends,
        }
    }

    fn single(batches: Vec<RecordBatch>) -> Self {
        let total_rows = batches.iter().map(RecordBatch::num_rows).sum();
        Self::new(batches, vec![total_rows])
    }

    fn num_prefixes(&self) -> usize {
        self.prefix_ends.len()
    }

    fn into_batches(self) -> Vec<RecordBatch> {
        self.batches
    }

    /// Returns each prefix range in the logical concatenation of `batches`.
    fn prefix_ranges(&self) -> impl Iterator<Item = Range<usize>> + '_ {
        self.prefix_ends.iter().copied().scan(0, |start, end| {
            let range = *start..end;
            *start = end;
            Some(range)
        })
    }

    /// Splits a logical row range into its physical batch-local ranges.
    fn fragments(
        &self,
        logical_range: Range<usize>,
    ) -> impl Iterator<Item = (usize, Range<usize>)> + '_ {
        debug_assert!(logical_range.start < logical_range.end);
        debug_assert!(logical_range.end <= self.batch_ends.last().copied().unwrap());
        let first_batch = self
            .batch_ends
            .partition_point(|batch_end| *batch_end <= logical_range.start);
        let end_batch = self
            .batch_ends
            .partition_point(|batch_end| *batch_end < logical_range.end)
            + 1;
        (first_batch..end_batch).map(move |batch_index| {
            let batch_end = self.batch_ends[batch_index];
            let batch_start = if batch_index == 0 {
                0
            } else {
                self.batch_ends[batch_index - 1]
            };
            let fragment_start = logical_range.start.max(batch_start);
            let fragment_end = logical_range.end.min(batch_end);
            (
                batch_index,
                (fragment_start - batch_start)..(fragment_end - batch_start),
            )
        })
    }

    /// Maps a logical row offset to the `(batch index, row index)` required by
    /// the final interleave.
    fn source_row(&self, logical_row: usize) -> (usize, usize) {
        debug_assert!(logical_row < self.batch_ends.last().copied().unwrap());
        let last_batch_index = self.batches.len() - 1;
        let last_batch_start = if last_batch_index == 0 {
            0
        } else {
            self.batch_ends[last_batch_index - 1]
        };
        if logical_row >= last_batch_start {
            return (last_batch_index, logical_row - last_batch_start);
        }

        let batch_index = self
            .batch_ends
            .partition_point(|batch_end| *batch_end <= logical_row);
        let batch_start = if batch_index == 0 {
            0
        } else {
            self.batch_ends[batch_index - 1]
        };
        (batch_index, logical_row - batch_start)
    }

    /// Builds the suffix sort columns for one prefix, concatenating only when
    /// that prefix spans more than one backing batch.
    fn gather_sort_columns(
        &self,
        prefix_range: Range<usize>,
        sort_columns_by_batch: &[Vec<SortColumn>],
        suffix_ordering: &LexOrdering,
        scratch_reservation: &MemoryReservation,
        index_bytes: usize,
    ) -> Result<Vec<SortColumn>> {
        let fragments = self.fragments(prefix_range).collect::<Vec<_>>();
        let mut concat_bytes = 0usize;
        let column_slices = suffix_ordering
            .iter()
            .enumerate()
            .map(|(sort_index, expr)| {
                let values = fragments
                    .iter()
                    .map(|(batch_index, row_range)| {
                        let values =
                            &sort_columns_by_batch[*batch_index][sort_index].values;
                        if row_range == &(0..self.batches[*batch_index].num_rows()) {
                            Arc::clone(values)
                        } else {
                            values.slice(row_range.start, row_range.len())
                        }
                    })
                    .collect::<Vec<_>>();
                if values.len() > 1 {
                    for value in &values {
                        concat_bytes = concat_bytes
                            .saturating_add(value.to_data().get_slice_memory_size()?);
                    }
                }
                Ok((values, expr.options))
            })
            .collect::<Result<Vec<_>>>()?;

        if concat_bytes > 0 {
            scratch_reservation.try_resize(index_bytes.saturating_add(concat_bytes))?;
        }

        column_slices
            .into_iter()
            .map(|(values, options)| {
                let values = if values.len() == 1 {
                    Arc::clone(&values[0])
                } else {
                    let values = values
                        .iter()
                        .map(|values| values.as_ref())
                        .collect::<Vec<_>>();
                    concat(&values)?
                };
                Ok(SortColumn {
                    values,
                    options: Some(options),
                })
            })
            .collect()
    }
}

impl Stream for PartialSortStream {
    type Item = Result<RecordBatch>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        let poll = self.poll_next_inner(cx);
        if matches!(poll, Poll::Ready(Some(Err(_)) | None)) {
            self.close();
        }
        self.baseline_metrics.record_poll(poll)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        // we can't predict the size of incoming batches so re-use the size hint from the input
        self.input.size_hint()
    }
}

impl RecordBatchStream for PartialSortStream {
    fn schema(&self) -> SchemaRef {
        self.input.schema()
    }
}

impl PartialSortStream {
    fn close(&mut self) {
        self.pending_prefix_batches.clear();
        self.pending_memory_counter = RecordBatchMemoryCounter::new();
        self.reservation.free();
        if !self.is_closed {
            self.is_closed = true;
            let input_schema = self.input.schema();
            self.input = Box::pin(EmptyRecordBatchStream::new(input_schema));
        }
    }

    fn reserve_incoming_batch(&mut self, batch: &RecordBatch) -> Result<()> {
        let additional = self.pending_memory_counter.count_batch(batch);
        self.reservation.try_grow(additional)
    }

    fn compute_pending_memory(&self) -> (RecordBatchMemoryCounter, usize) {
        let mut counter = RecordBatchMemoryCounter::new();
        let bytes = self
            .pending_prefix_batches
            .iter()
            .map(|batch| counter.count_batch(batch))
            .sum::<usize>();
        (counter, bytes)
    }

    fn update_pending_reservation(&mut self) {
        let (counter, bytes) = self.compute_pending_memory();
        self.pending_memory_counter = counter;
        let reserved = self.reservation.size();
        debug_assert!(bytes <= reserved);
        self.reservation.shrink(reserved - bytes);
    }

    fn batches_sliced_size(batches: &[RecordBatch]) -> Result<usize> {
        batches.iter().try_fold(0usize, |acc, batch| {
            Ok::<_, DataFusionError>(acc.saturating_add(batch.get_sliced_size()?))
        })
    }

    fn prefix_sliced_size(batches: &[RecordBatch], mut rows: usize) -> Result<usize> {
        let mut total = 0usize;
        for batch in batches {
            if rows == 0 {
                break;
            }
            let take = rows.min(batch.num_rows());
            let bytes = if take == batch.num_rows() {
                batch.get_sliced_size()?
            } else {
                batch.slice(0, take).get_sliced_size()?
            };
            total = total.saturating_add(bytes);
            rows -= take;
        }
        Ok(total)
    }

    fn poll_next_inner(
        self: &mut Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<RecordBatch>>> {
        if self.is_closed {
            return Poll::Ready(None);
        }
        loop {
            // Check if we've already reached the fetch limit
            if self.fetch == Some(0) {
                self.close();
                return Poll::Ready(None);
            }

            match ready!(self.input.poll_next_unpin(cx)) {
                Some(Ok(batch)) => {
                    if batch.num_rows() == 0 {
                        continue;
                    }

                    self.reserve_incoming_batch(&batch)?;

                    let prefix_ranges = self.get_prefix_ranges(&batch)?;
                    let boundary_changed = self
                        .pending_prefix_batches
                        .last()
                        .map(|previous| {
                            self.prefix_changed_at_batch_boundary(previous, &batch)
                        })
                        .transpose()?
                        .unwrap_or(false);

                    let completed = if prefix_ranges.len() >= 2 {
                        let trailing_range = prefix_ranges.last().unwrap();
                        let trailing_batch =
                            batch.slice(trailing_range.start, trailing_range.len());
                        let completed_batch = batch.slice(0, trailing_range.start);

                        let mut completed_batches =
                            std::mem::take(&mut self.pending_prefix_batches);
                        let pending_rows = completed_batches
                            .iter()
                            .map(RecordBatch::num_rows)
                            .sum::<usize>();
                        let mut completed_prefix_ends = Vec::with_capacity(
                            prefix_ranges.len() + usize::from(boundary_changed),
                        );
                        if pending_rows > 0 && boundary_changed {
                            completed_prefix_ends.push(pending_rows);
                        }
                        completed_prefix_ends.extend(
                            prefix_ranges[..prefix_ranges.len() - 1]
                                .iter()
                                .map(|range| pending_rows + range.end),
                        );

                        completed_batches.push(completed_batch);
                        self.pending_prefix_batches.push(trailing_batch);
                        Some(CompletedPrefixes::new(
                            completed_batches,
                            completed_prefix_ends,
                        ))
                    } else if boundary_changed {
                        let completed_batches =
                            std::mem::take(&mut self.pending_prefix_batches);
                        self.pending_prefix_batches.push(batch);
                        Some(CompletedPrefixes::single(completed_batches))
                    } else {
                        self.pending_prefix_batches.push(batch);
                        None
                    };

                    if let Some(completed) = completed {
                        let sorted_batch = self.sort_completed_prefixes(completed)?;
                        if sorted_batch.num_rows() > 0 {
                            return Poll::Ready(Some(Ok(sorted_batch)));
                        }
                    }
                }
                Some(Err(e)) => return Poll::Ready(Some(Err(e))),
                None => {
                    self.is_closed = true;
                    // Release the input pipeline's resources before sorting.
                    let input_schema = self.input.schema();
                    self.input = Box::pin(EmptyRecordBatchStream::new(input_schema));
                    // Once input is consumed, the trailing prefix is complete.
                    let completed_batches =
                        std::mem::take(&mut self.pending_prefix_batches);
                    if completed_batches.is_empty() {
                        return Poll::Ready(None);
                    }
                    let completed = CompletedPrefixes::single(completed_batches);
                    let remaining_batch = self.sort_completed_prefixes(completed)?;
                    return if remaining_batch.num_rows() > 0 {
                        Poll::Ready(Some(Ok(remaining_batch)))
                    } else {
                        Poll::Ready(None)
                    };
                }
            }
        }
    }

    fn sort_completed_prefixes(
        self: &mut Pin<&mut Self>,
        completed: CompletedPrefixes,
    ) -> Result<RecordBatch> {
        let result = if completed.num_prefixes() == 1 {
            self.sort_single_prefix(completed.into_batches())?
        } else {
            let result = self.sort_multiple_prefixes(&completed)?;
            drop(completed);
            result
        };

        if let Some(remaining_fetch) = self.fetch {
            self.fetch = Some(remaining_fetch - result.num_rows());
        }
        if self.fetch == Some(0) {
            self.close();
        } else {
            self.update_pending_reservation();
        }
        Ok(result)
    }

    fn sort_single_prefix(
        &mut self,
        completed_batches: Vec<RecordBatch>,
    ) -> Result<RecordBatch> {
        let work_reservation = self.reservation.new_empty();

        // A single prefix may span batches, so concatenate it at most once.
        let batch = if completed_batches.len() == 1 {
            completed_batches.into_iter().next().unwrap()
        } else {
            let concat_bytes = Self::batches_sliced_size(&completed_batches)?;
            self.reservation.try_grow(concat_bytes)?;
            let batch = concat_batches(&self.schema(), &completed_batches)?;
            drop(completed_batches);

            let (mut counter, new_pending_bytes) = self.compute_pending_memory();
            let total_bytes =
                new_pending_bytes.saturating_add(counter.count_batch(&batch));
            self.reservation.try_resize(total_bytes)?;
            batch
        };

        if let Some(suffix_ordering) = &self.suffix_ordering {
            // Follow `SortExec` baseline (`sliced_size`) plus sort index buffer.
            let sort_work_bytes = batch
                .get_sliced_size()?
                .saturating_add(batch.num_rows().saturating_mul(size_of::<u32>()));
            work_reservation.try_grow(sort_work_bytes)?;
            sort_batch(&batch, suffix_ordering, self.fetch)
        } else {
            let row_count = self
                .fetch
                .unwrap_or_else(|| batch.num_rows())
                .min(batch.num_rows());
            Ok(batch.slice(0, row_count))
        }
    }

    fn sort_multiple_prefixes(
        &self,
        completed: &CompletedPrefixes,
    ) -> Result<RecordBatch> {
        let work_reservation = self.reservation.new_empty();
        let mut remaining_fetch = self.fetch.unwrap_or(usize::MAX);
        let total_rows = completed.batch_ends.last().copied().unwrap_or(0);
        let output_rows = remaining_fetch.min(total_rows);
        work_reservation
            .try_grow(output_rows.saturating_mul(size_of::<(usize, usize)>()))?;

        // Evaluate suffix expressions once per source batch, reserving newly
        // allocated buffers incrementally before evaluating the next column.
        let sort_columns_reservation = self.reservation.new_empty();
        let sort_columns_by_batch = if let Some(suffix_ordering) = &self.suffix_ordering {
            let (mut counter, _) = self.compute_pending_memory();
            for batch in &completed.batches {
                counter.count_batch(batch);
            }
            completed
                .batches
                .iter()
                .map(|batch| {
                    suffix_ordering
                        .iter()
                        .map(|expr| {
                            let col = expr.evaluate_to_sort_column(batch)?;
                            let delta = counter.count_array(col.values.as_ref());
                            sort_columns_reservation.try_grow(delta)?;
                            Ok(col)
                        })
                        .collect::<Result<Vec<_>>>()
                })
                .collect::<Result<Vec<_>>>()?
        } else {
            Vec::new()
        };

        let mut interleave_indices = Vec::with_capacity(output_rows);
        let mut processed_rows = 0usize;
        {
            let sort_scratch = self.reservation.new_empty();
            for prefix_range in completed.prefix_ranges() {
                if remaining_fetch == 0 {
                    break;
                }

                let row_count = prefix_range.len();
                let prefix_fetch = remaining_fetch.min(row_count);
                if let Some(suffix_ordering) = &self.suffix_ordering {
                    let index_bytes = row_count.saturating_mul(size_of::<u32>());
                    sort_scratch.try_resize(index_bytes)?;
                    let sort_columns = completed.gather_sort_columns(
                        prefix_range.clone(),
                        &sort_columns_by_batch,
                        suffix_ordering,
                        &sort_scratch,
                        index_bytes,
                    )?;
                    let fetch = (prefix_fetch < row_count).then_some(prefix_fetch);
                    interleave_indices.extend(
                        lexsort_to_indices(&sort_columns, fetch)?
                            .values()
                            .iter()
                            .map(|&idx| {
                                completed.source_row(prefix_range.start + idx as usize)
                            }),
                    );
                    processed_rows = prefix_range.end;
                } else {
                    interleave_indices.extend(
                        (0..prefix_fetch)
                            .map(|idx| completed.source_row(prefix_range.start + idx)),
                    );
                    processed_rows = prefix_range.start + prefix_fetch;
                }
                remaining_fetch -= prefix_fetch;
            }
        }
        drop(sort_columns_by_batch);
        drop(sort_columns_reservation);

        if completed.batches[0].num_columns() == 0 {
            let options =
                RecordBatchOptions::new().with_row_count(Some(interleave_indices.len()));
            Ok(RecordBatch::try_new_with_options(
                self.schema(),
                vec![],
                &options,
            )?)
        } else {
            let output_bytes = if processed_rows < total_rows {
                Self::prefix_sliced_size(&completed.batches, processed_rows)?
            } else {
                Self::batches_sliced_size(&completed.batches)?
            };
            work_reservation.try_grow(output_bytes)?;
            let completed_batches = completed.batches.iter().collect::<Vec<_>>();
            Ok(interleave_record_batch(
                &completed_batches,
                &interleave_indices,
            )?)
        }
    }

    fn get_prefix_ranges(&self, batch: &RecordBatch) -> Result<Vec<Range<usize>>> {
        let common_prefix_sort_keys = (0..self.common_prefix_length)
            .map(|idx| self.expr[idx].evaluate_to_sort_column(batch))
            .collect::<Result<Vec<_>>>()?;
        evaluate_partition_ranges(batch.num_rows(), &common_prefix_sort_keys)
    }

    fn prefix_changed_at_batch_boundary(
        &self,
        previous_batch: &RecordBatch,
        batch: &RecordBatch,
    ) -> Result<bool> {
        debug_assert!(previous_batch.num_rows() > 0);
        debug_assert!(batch.num_rows() > 0);
        let previous_row = previous_batch.slice(previous_batch.num_rows() - 1, 1);
        let current_row = batch.slice(0, 1);

        for sort_expr in self.expr.iter().take(self.common_prefix_length) {
            let previous_key = sort_expr.evaluate_to_sort_column(&previous_row)?;
            let current_key = sort_expr.evaluate_to_sort_column(&current_row)?;
            let comparator = make_comparator(
                previous_key.values.as_ref(),
                current_key.values.as_ref(),
                sort_expr.options,
            )?;
            if !comparator(0, 0).is_eq() {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use arrow::array::*;
    use arrow::compute::SortOptions;
    use arrow::datatypes::*;
    use datafusion_common::test_util::batches_to_string;
    use futures::FutureExt;
    use insta::allow_duplicates;
    use insta::assert_snapshot;
    use itertools::Itertools;

    use crate::collect;
    use crate::expressions::PhysicalSortExpr;
    use crate::expressions::col;
    use crate::sorts::sort::SortExec;
    use crate::test;
    use crate::test::TestMemoryExec;
    use crate::test::assert_is_pending;
    use crate::test::exec::{BlockingExec, assert_strong_count_converges_to_zero};

    use super::*;

    #[tokio::test]
    async fn test_partial_sort() -> Result<()> {
        let task_ctx = Arc::new(TaskContext::default());
        let source = test::build_table_scan_i32(
            ("a", &vec![0, 0, 0, 1, 1, 1]),
            ("b", &vec![1, 1, 2, 2, 3, 3]),
            ("c", &vec![1, 0, 5, 4, 3, 2]),
        );
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
            Field::new("c", DataType::Int32, false),
        ]);
        let option_asc = SortOptions {
            descending: false,
            nulls_first: false,
        };

        let partial_sort_exec = Arc::new(PartialSortExec::new(
            [
                PhysicalSortExpr {
                    expr: col("a", &schema)?,
                    options: option_asc,
                },
                PhysicalSortExpr {
                    expr: col("b", &schema)?,
                    options: option_asc,
                },
                PhysicalSortExpr {
                    expr: col("c", &schema)?,
                    options: option_asc,
                },
            ]
            .into(),
            Arc::clone(&source),
            2,
        ));

        let result = collect(partial_sort_exec, Arc::clone(&task_ctx)).await?;

        assert_eq!(2, result.len());
        allow_duplicates! {
            assert_snapshot!(batches_to_string(&result), @r"
            +---+---+---+
            | a | b | c |
            +---+---+---+
            | 0 | 1 | 0 |
            | 0 | 1 | 1 |
            | 0 | 2 | 5 |
            | 1 | 2 | 4 |
            | 1 | 3 | 2 |
            | 1 | 3 | 3 |
            +---+---+---+
            ");
        }
        assert_eq!(
            task_ctx.runtime_env().memory_pool.reserved(),
            0,
            "The sort should have returned all memory used back to the memory manager"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_partial_sort_with_fetch() -> Result<()> {
        let task_ctx = Arc::new(TaskContext::default());
        let source = test::build_table_scan_i32(
            ("a", &vec![0, 0, 1, 1, 1]),
            ("b", &vec![1, 2, 2, 3, 3]),
            ("c", &vec![4, 3, 2, 1, 0]),
        );
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
            Field::new("c", DataType::Int32, false),
        ]);
        let option_asc = SortOptions {
            descending: false,
            nulls_first: false,
        };

        for common_prefix_length in [1, 2] {
            let partial_sort_exec = Arc::new(
                PartialSortExec::new(
                    [
                        PhysicalSortExpr {
                            expr: col("a", &schema)?,
                            options: option_asc,
                        },
                        PhysicalSortExpr {
                            expr: col("b", &schema)?,
                            options: option_asc,
                        },
                        PhysicalSortExpr {
                            expr: col("c", &schema)?,
                            options: option_asc,
                        },
                    ]
                    .into(),
                    Arc::clone(&source),
                    common_prefix_length,
                )
                .with_fetch(Some(4)),
            );

            let result = collect(partial_sort_exec, Arc::clone(&task_ctx)).await?;

            assert_eq!(2, result.len());
            allow_duplicates! {
                assert_snapshot!(batches_to_string(&result), @r"
                +---+---+---+
                | a | b | c |
                +---+---+---+
                | 0 | 1 | 4 |
                | 0 | 2 | 3 |
                | 1 | 2 | 2 |
                | 1 | 3 | 0 |
                +---+---+---+
                ");
            }
            assert_eq!(
                task_ctx.runtime_env().memory_pool.reserved(),
                0,
                "The sort should have returned all memory used back to the memory manager"
            );
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_partial_sort2() -> Result<()> {
        let task_ctx = Arc::new(TaskContext::default());
        let source_tables = [
            test::build_table_scan_i32(
                ("a", &vec![0, 0, 0, 0, 1, 1, 1, 1]),
                ("b", &vec![1, 1, 3, 3, 4, 4, 2, 2]),
                ("c", &vec![7, 6, 5, 4, 3, 2, 1, 0]),
            ),
            test::build_table_scan_i32(
                ("a", &vec![0, 0, 0, 0, 1, 1, 1, 1]),
                ("b", &vec![1, 1, 3, 3, 2, 2, 4, 4]),
                ("c", &vec![7, 6, 5, 4, 1, 0, 3, 2]),
            ),
        ];
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
            Field::new("c", DataType::Int32, false),
        ]);
        let option_asc = SortOptions {
            descending: false,
            nulls_first: false,
        };
        for (common_prefix_length, source) in
            [(1, &source_tables[0]), (2, &source_tables[1])]
        {
            let partial_sort_exec = Arc::new(PartialSortExec::new(
                [
                    PhysicalSortExpr {
                        expr: col("a", &schema)?,
                        options: option_asc,
                    },
                    PhysicalSortExpr {
                        expr: col("b", &schema)?,
                        options: option_asc,
                    },
                    PhysicalSortExpr {
                        expr: col("c", &schema)?,
                        options: option_asc,
                    },
                ]
                .into(),
                Arc::clone(source),
                common_prefix_length,
            ));

            let result = collect(partial_sort_exec, Arc::clone(&task_ctx)).await?;
            assert_eq!(2, result.len());
            assert_eq!(
                task_ctx.runtime_env().memory_pool.reserved(),
                0,
                "The sort should have returned all memory used back to the memory manager"
            );
            allow_duplicates! {
                assert_snapshot!(batches_to_string(&result), @r"
                +---+---+---+
                | a | b | c |
                +---+---+---+
                | 0 | 1 | 6 |
                | 0 | 1 | 7 |
                | 0 | 3 | 4 |
                | 0 | 3 | 5 |
                | 1 | 2 | 0 |
                | 1 | 2 | 1 |
                | 1 | 4 | 2 |
                | 1 | 4 | 3 |
                +---+---+---+
                ");
            }
        }
        Ok(())
    }

    fn prepare_partitioned_input() -> Arc<dyn ExecutionPlan> {
        let batch1 = test::build_table_i32(
            ("a", &vec![1; 100]),
            ("b", &(0..100).rev().collect()),
            ("c", &(0..100).rev().collect()),
        );
        let batch2 = test::build_table_i32(
            ("a", &[&vec![1; 25][..], &vec![2; 75][..]].concat()),
            ("b", &(100..200).rev().collect()),
            ("c", &(0..100).collect()),
        );
        let batch3 = test::build_table_i32(
            ("a", &[&vec![3; 50][..], &vec![4; 50][..]].concat()),
            ("b", &(150..250).rev().collect()),
            ("c", &(0..100).rev().collect()),
        );
        let batch4 = test::build_table_i32(
            ("a", &vec![4; 100]),
            ("b", &(50..150).rev().collect()),
            ("c", &(0..100).rev().collect()),
        );
        let schema = batch1.schema();

        TestMemoryExec::try_new_exec(
            &[vec![batch1, batch2, batch3, batch4]],
            Arc::clone(&schema),
            None,
        )
        .unwrap() as Arc<dyn ExecutionPlan>
    }

    #[test]
    fn requires_common_prefix_ordering() {
        let expr = [("a", 0), ("b", 1)].map(|(name, i)| {
            PhysicalSortExpr::new_default(Arc::new(crate::expressions::Column::new(
                name, i,
            )) as _)
        });
        let first = LexOrdering::from([expr[0].clone()]);
        let plan = PartialSortExec::new(expr.into(), prepare_partitioned_input(), 1);
        assert_eq!(
            plan.required_input_ordering(),
            vec![Some(OrderingRequirements::from(first))]
        );
    }

    #[tokio::test]
    async fn test_partitioned_input_partial_sort() -> Result<()> {
        let task_ctx = Arc::new(TaskContext::default());
        let mem_exec = prepare_partitioned_input();
        let option_asc = SortOptions {
            descending: false,
            nulls_first: false,
        };
        let option_desc = SortOptions {
            descending: false,
            nulls_first: false,
        };
        let schema = mem_exec.schema();
        let partial_sort_exec = PartialSortExec::new(
            [
                PhysicalSortExpr {
                    expr: col("a", &schema)?,
                    options: option_asc,
                },
                PhysicalSortExpr {
                    expr: col("b", &schema)?,
                    options: option_desc,
                },
                PhysicalSortExpr {
                    expr: col("c", &schema)?,
                    options: option_asc,
                },
            ]
            .into(),
            Arc::clone(&mem_exec),
            1,
        );
        let sort_exec = Arc::new(SortExec::new(
            partial_sort_exec.expr.clone(),
            Arc::clone(&partial_sort_exec.input),
        ));
        let result = collect(Arc::new(partial_sort_exec), Arc::clone(&task_ctx)).await?;
        assert_eq!(
            result.iter().map(|r| r.num_rows()).collect_vec(),
            [125, 125, 150]
        );

        assert_eq!(
            task_ctx.runtime_env().memory_pool.reserved(),
            0,
            "The sort should have returned all memory used back to the memory manager"
        );
        let partial_sort_result = concat_batches(&schema, &result).unwrap();
        let sort_result = collect(sort_exec, Arc::clone(&task_ctx)).await?;
        assert_eq!(sort_result[0], partial_sort_result);

        Ok(())
    }

    #[tokio::test]
    async fn test_partitioned_input_partial_sort_with_fetch() -> Result<()> {
        let task_ctx = Arc::new(TaskContext::default());
        let mem_exec = prepare_partitioned_input();
        let schema = mem_exec.schema();
        let option_asc = SortOptions {
            descending: false,
            nulls_first: false,
        };
        let option_desc = SortOptions {
            descending: false,
            nulls_first: false,
        };
        for (fetch_size, expected_batch_num_rows) in [
            (Some(50), vec![50]),
            (Some(120), vec![120]),
            (Some(150), vec![125, 25]),
            (Some(250), vec![125, 125]),
        ] {
            let partial_sort_exec = PartialSortExec::new(
                [
                    PhysicalSortExpr {
                        expr: col("a", &schema)?,
                        options: option_asc,
                    },
                    PhysicalSortExpr {
                        expr: col("b", &schema)?,
                        options: option_desc,
                    },
                    PhysicalSortExpr {
                        expr: col("c", &schema)?,
                        options: option_asc,
                    },
                ]
                .into(),
                Arc::clone(&mem_exec),
                1,
            )
            .with_fetch(fetch_size);

            let sort_exec = Arc::new(
                SortExec::new(
                    partial_sort_exec.expr.clone(),
                    Arc::clone(&partial_sort_exec.input),
                )
                .with_fetch(fetch_size),
            );
            let result =
                collect(Arc::new(partial_sort_exec), Arc::clone(&task_ctx)).await?;
            assert_eq!(
                result.iter().map(|r| r.num_rows()).collect_vec(),
                expected_batch_num_rows
            );

            assert_eq!(
                task_ctx.runtime_env().memory_pool.reserved(),
                0,
                "The sort should have returned all memory used back to the memory manager"
            );
            let partial_sort_result = concat_batches(&schema, &result)?;
            let sort_result = collect(sort_exec, Arc::clone(&task_ctx)).await?;
            assert_eq!(sort_result[0], partial_sort_result);
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_partial_sort_no_empty_batches() -> Result<()> {
        let task_ctx = Arc::new(TaskContext::default());
        let mem_exec = prepare_partitioned_input();
        let schema = mem_exec.schema();
        let option_asc = SortOptions {
            descending: false,
            nulls_first: false,
        };
        let fetch_size = Some(250);
        let partial_sort_exec = PartialSortExec::new(
            [
                PhysicalSortExpr {
                    expr: col("a", &schema)?,
                    options: option_asc,
                },
                PhysicalSortExpr {
                    expr: col("c", &schema)?,
                    options: option_asc,
                },
            ]
            .into(),
            Arc::clone(&mem_exec),
            1,
        )
        .with_fetch(fetch_size);

        let result = collect(Arc::new(partial_sort_exec), Arc::clone(&task_ctx)).await?;
        for rb in result {
            assert!(rb.num_rows() > 0);
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_sort_metadata() -> Result<()> {
        let task_ctx = Arc::new(TaskContext::default());
        let field_metadata: HashMap<String, String> =
            vec![("foo".to_string(), "bar".to_string())]
                .into_iter()
                .collect();
        let schema_metadata: HashMap<String, String> =
            vec![("baz".to_string(), "barf".to_string())]
                .into_iter()
                .collect();

        let mut field = Field::new("field_name", DataType::UInt64, true);
        field.set_metadata(field_metadata.clone());
        let schema = Schema::new_with_metadata(vec![field], schema_metadata.clone());
        let schema = Arc::new(schema);

        let data: ArrayRef =
            Arc::new(vec![1, 1, 2].into_iter().map(Some).collect::<UInt64Array>());

        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![data])?;
        let input =
            TestMemoryExec::try_new_exec(&[vec![batch]], Arc::clone(&schema), None)?;

        let partial_sort_exec = Arc::new(PartialSortExec::new(
            [PhysicalSortExpr {
                expr: col("field_name", &schema)?,
                options: SortOptions::default(),
            }]
            .into(),
            input,
            1,
        ));

        let result: Vec<RecordBatch> = collect(partial_sort_exec, task_ctx).await?;
        let expected_batch = vec![
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(
                    vec![1, 1].into_iter().map(Some).collect::<UInt64Array>(),
                )],
            )?,
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(
                    vec![2].into_iter().map(Some).collect::<UInt64Array>(),
                )],
            )?,
        ];

        // Data is correct
        assert_eq!(&expected_batch, &result);

        // explicitly ensure the metadata is present
        assert_eq!(result[0].schema().fields()[0].metadata(), &field_metadata);
        assert_eq!(result[0].schema().metadata(), &schema_metadata);

        Ok(())
    }

    #[tokio::test]
    async fn test_partial_sort_cross_batch_null_nan_prefixes() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("prefix", DataType::Float64, true),
            Field::new("suffix", DataType::Int32, false),
        ]));
        let task_ctx = Arc::new(TaskContext::default());

        for (descending, nulls_first) in
            [(false, false), (false, true), (true, false), (true, true)]
        {
            let options = SortOptions {
                descending,
                nulls_first,
            };
            let mut prefixes = vec![Some(1.0), Some(2.0), Some(f64::NAN)];
            if descending {
                prefixes.reverse();
            }
            if nulls_first {
                prefixes.insert(0, None);
            } else {
                prefixes.push(None);
            }
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Float64Array::from(
                        prefixes
                            .into_iter()
                            .flat_map(|prefix| [prefix; 4])
                            .collect::<Vec<_>>(),
                    )),
                    Arc::new(Int32Array::from([4, 3, 2, 1].repeat(4))),
                ],
            )?;
            // Each prefix occurs both within and across batches, with suffix
            // values requiring reordering across the batch boundaries.
            let batches = (0..batch.num_rows())
                .step_by(3)
                .map(|offset| batch.slice(offset, 3.min(batch.num_rows() - offset)))
                .collect::<Vec<_>>();
            let input: Arc<dyn ExecutionPlan> =
                TestMemoryExec::try_new_exec(&[batches], Arc::clone(&schema), None)?;
            let ordering: LexOrdering = [
                PhysicalSortExpr {
                    expr: col("prefix", &schema)?,
                    options,
                },
                PhysicalSortExpr {
                    expr: col("suffix", &schema)?,
                    options: SortOptions::default(),
                },
            ]
            .into();
            let partial_sort = Arc::new(PartialSortExec::new(
                ordering.clone(),
                Arc::clone(&input),
                1,
            ));
            let full_sort = Arc::new(SortExec::new(ordering, input));
            let actual = collect(partial_sort, Arc::clone(&task_ctx)).await?;
            let expected = collect(full_sort, Arc::clone(&task_ctx)).await?;
            assert_eq!(
                batches_to_string(&actual),
                batches_to_string(&expected),
                "prefix sort options: {options:?}",
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_lex_sort_by_float() -> Result<()> {
        let task_ctx = Arc::new(TaskContext::default());
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Float32, true),
            Field::new("b", DataType::Float64, true),
            Field::new("c", DataType::Float64, true),
        ]));
        let option_asc = SortOptions {
            descending: false,
            nulls_first: true,
        };
        let option_desc = SortOptions {
            descending: true,
            nulls_first: true,
        };

        // define data.
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Float32Array::from(vec![
                    Some(1.0_f32),
                    Some(1.0_f32),
                    Some(1.0_f32),
                    Some(2.0_f32),
                    Some(2.0_f32),
                    Some(3.0_f32),
                    Some(3.0_f32),
                    Some(3.0_f32),
                ])),
                Arc::new(Float64Array::from(vec![
                    Some(20.0_f64),
                    Some(20.0_f64),
                    Some(40.0_f64),
                    Some(40.0_f64),
                    Some(f64::NAN),
                    None,
                    None,
                    Some(f64::NAN),
                ])),
                Arc::new(Float64Array::from(vec![
                    Some(10.0_f64),
                    Some(20.0_f64),
                    Some(10.0_f64),
                    Some(100.0_f64),
                    Some(f64::NAN),
                    Some(100.0_f64),
                    None,
                    Some(f64::NAN),
                ])),
            ],
        )?;

        let partial_sort_exec = Arc::new(PartialSortExec::new(
            [
                PhysicalSortExpr {
                    expr: col("a", &schema)?,
                    options: option_asc,
                },
                PhysicalSortExpr {
                    expr: col("b", &schema)?,
                    options: option_asc,
                },
                PhysicalSortExpr {
                    expr: col("c", &schema)?,
                    options: option_desc,
                },
            ]
            .into(),
            TestMemoryExec::try_new_exec(&[vec![batch]], schema, None)?,
            2,
        ));

        assert_eq!(
            DataType::Float32,
            *partial_sort_exec.schema().field(0).data_type()
        );
        assert_eq!(
            DataType::Float64,
            *partial_sort_exec.schema().field(1).data_type()
        );
        assert_eq!(
            DataType::Float64,
            *partial_sort_exec.schema().field(2).data_type()
        );

        let result: Vec<RecordBatch> = collect(
            Arc::clone(&partial_sort_exec) as Arc<dyn ExecutionPlan>,
            task_ctx,
        )
        .await?;
        assert_snapshot!(batches_to_string(&result), @r"
        +-----+------+-------+
        | a   | b    | c     |
        +-----+------+-------+
        | 1.0 | 20.0 | 20.0  |
        | 1.0 | 20.0 | 10.0  |
        | 1.0 | 40.0 | 10.0  |
        | 2.0 | 40.0 | 100.0 |
        | 2.0 | NaN  | NaN   |
        | 3.0 |      |       |
        | 3.0 |      | 100.0 |
        | 3.0 | NaN  | NaN   |
        +-----+------+-------+
        ");
        assert_eq!(result.len(), 2);
        let metrics = partial_sort_exec.metrics().unwrap();
        assert!(metrics.elapsed_compute().unwrap() > 0);
        assert_eq!(metrics.output_rows().unwrap(), 8);

        let columns = result[0].columns();

        assert_eq!(DataType::Float32, *columns[0].data_type());
        assert_eq!(DataType::Float64, *columns[1].data_type());
        assert_eq!(DataType::Float64, *columns[2].data_type());

        Ok(())
    }

    #[tokio::test]
    async fn test_drop_cancel() -> Result<()> {
        let task_ctx = Arc::new(TaskContext::default());
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Float32, true),
            Field::new("b", DataType::Float32, true),
        ]));

        let blocking_exec = Arc::new(BlockingExec::new(Arc::clone(&schema), 1));
        let refs = blocking_exec.refs();
        let sort_exec = Arc::new(PartialSortExec::new(
            [PhysicalSortExpr {
                expr: col("a", &schema)?,
                options: SortOptions::default(),
            }]
            .into(),
            blocking_exec,
            1,
        ));

        let fut = collect(sort_exec, Arc::clone(&task_ctx));
        let mut fut = fut.boxed();

        assert_is_pending(&mut fut);
        drop(fut);
        assert_strong_count_converges_to_zero(refs).await;

        assert_eq!(
            task_ctx.runtime_env().memory_pool.reserved(),
            0,
            "The sort should have returned all memory used back to the memory manager"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_partial_sort_with_homogeneous_batches() -> Result<()> {
        // Test case for the bug where batches with homogeneous sort keys
        // (e.g., [1,1,1], [2,2,2]) would not be properly detected as having
        // slice points between batches.
        let task_ctx = Arc::new(TaskContext::default());

        // Create batches where each batch has homogeneous values for sort keys
        let batch1 = test::build_table_i32(
            ("a", &vec![1; 3]),
            ("b", &vec![1; 3]),
            ("c", &vec![3, 2, 1]),
        );
        let batch2 = test::build_table_i32(
            ("a", &vec![2; 3]),
            ("b", &vec![2; 3]),
            ("c", &vec![4, 6, 4]),
        );
        let batch3 = test::build_table_i32(
            ("a", &vec![3; 3]),
            ("b", &vec![3; 3]),
            ("c", &vec![9, 7, 8]),
        );

        let schema = batch1.schema();
        let mem_exec = TestMemoryExec::try_new_exec(
            &[vec![batch1, batch2, batch3]],
            Arc::clone(&schema),
            None,
        )?;

        let option_asc = SortOptions {
            descending: false,
            nulls_first: false,
        };

        // Partial sort with common prefix of 2 (sorting by a, b, c)
        let partial_sort_exec = Arc::new(PartialSortExec::new(
            [
                PhysicalSortExpr {
                    expr: col("a", &schema)?,
                    options: option_asc,
                },
                PhysicalSortExpr {
                    expr: col("b", &schema)?,
                    options: option_asc,
                },
                PhysicalSortExpr {
                    expr: col("c", &schema)?,
                    options: option_asc,
                },
            ]
            .into(),
            mem_exec,
            2,
        ));

        let result = collect(partial_sort_exec, Arc::clone(&task_ctx)).await?;

        assert_eq!(result.len(), 3,);

        allow_duplicates! {
            assert_snapshot!(batches_to_string(&result), @r"
            +---+---+---+
            | a | b | c |
            +---+---+---+
            | 1 | 1 | 1 |
            | 1 | 1 | 2 |
            | 1 | 1 | 3 |
            | 2 | 2 | 4 |
            | 2 | 2 | 4 |
            | 2 | 2 | 6 |
            | 3 | 3 | 7 |
            | 3 | 3 | 8 |
            | 3 | 3 | 9 |
            +---+---+---+
            ");
        }

        assert_eq!(task_ctx.runtime_env().memory_pool.reserved(), 0,);
        Ok(())
    }

    #[derive(Clone, Copy)]
    enum PoolKind {
        Greedy,
        Fair,
    }

    const POOL_KINDS: [PoolKind; 2] = [PoolKind::Greedy, PoolKind::Fair];

    fn make_limited_ctx(
        kind: PoolKind,
        limit: usize,
    ) -> Result<(
        Arc<dyn datafusion_execution::memory_pool::MemoryPool>,
        Arc<TaskContext>,
    )> {
        use datafusion_execution::memory_pool::{
            FairSpillPool, GreedyMemoryPool, MemoryPool,
        };
        use datafusion_execution::runtime_env::RuntimeEnvBuilder;
        let pool: Arc<dyn MemoryPool> = match kind {
            PoolKind::Greedy => Arc::new(GreedyMemoryPool::new(limit)),
            PoolKind::Fair => Arc::new(FairSpillPool::new(limit)),
        };
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::clone(&pool))
            .build_arc()?;
        Ok((pool, Arc::new(TaskContext::default().with_runtime(runtime))))
    }

    fn abc_ordering(schema: &SchemaRef) -> Result<LexOrdering> {
        Ok([
            PhysicalSortExpr::new_default(col("a", schema)?),
            PhysicalSortExpr::new_default(col("b", schema)?),
            PhysicalSortExpr::new_default(col("c", schema)?),
        ]
        .into())
    }

    struct CountingStream {
        schema: SchemaRef,
        items: std::collections::VecDeque<Result<RecordBatch>>,
        polls: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl Stream for CountingStream {
        type Item = Result<RecordBatch>;
        fn poll_next(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Option<Self::Item>> {
            self.polls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Poll::Ready(self.items.pop_front())
        }
    }

    impl RecordBatchStream for CountingStream {
        fn schema(&self) -> SchemaRef {
            Arc::clone(&self.schema)
        }
    }

    fn make_counting_stream(
        schema: SchemaRef,
        items: Vec<Result<RecordBatch>>,
        ordering: LexOrdering,
        common_prefix_length: usize,
        fetch: Option<usize>,
        ctx: &Arc<TaskContext>,
    ) -> (
        SendableRecordBatchStream,
        Arc<std::sync::atomic::AtomicUsize>,
    ) {
        let polls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let input: SendableRecordBatchStream = Box::pin(CountingStream {
            schema,
            items: items.into(),
            polls: Arc::clone(&polls),
        });
        let reservation =
            MemoryConsumer::new("PartialSortStream[0]").register(ctx.memory_pool());
        let stream: SendableRecordBatchStream = Box::pin(PartialSortStream {
            input,
            expr: ordering.clone(),
            common_prefix_length,
            suffix_ordering: LexOrdering::new(
                ordering.iter().skip(common_prefix_length).cloned(),
            ),
            pending_prefix_batches: vec![],
            pending_memory_counter: RecordBatchMemoryCounter::new(),
            reservation,
            fetch,
            is_closed: false,
            baseline_metrics: BaselineMetrics::new(&ExecutionPlanMetricsSet::new(), 0),
        });
        (stream, polls)
    }

    #[tokio::test]
    async fn test_partial_sort_memory_pool_accounting_and_zero_copy() -> Result<()> {
        use datafusion_common::utils::memory::get_record_batch_memory_size;

        for kind in POOL_KINDS {
            // Multi-prefix accounting + exact output parity with SortExec
            let (pool, ctx) = make_limited_ctx(kind, 1024 * 1024)?;
            let mem_exec = prepare_partitioned_input();
            let schema = mem_exec.schema();
            let ordering = abc_ordering(&schema)?;
            let ps = Arc::new(PartialSortExec::new(
                ordering.clone(),
                Arc::clone(&mem_exec),
                1,
            ));
            let mut stream = ps.execute(0, Arc::clone(&ctx))?;
            let mut results = Vec::new();
            let mut saw_nonzero = false;
            while let Some(b) = stream.next().await {
                results.push(b?);
                saw_nonzero |= pool.reserved() > 0;
            }
            assert!(saw_nonzero);
            assert_eq!(pool.reserved(), 0);
            let expected = collect(
                Arc::new(SortExec::new(ordering, mem_exec)),
                Arc::new(TaskContext::default()),
            )
            .await?;
            assert_eq!(expected[0], concat_batches(&schema, &results)?);

            // True zero-copy single-prefix output (no suffix) with shared trailing buffer
            let mut a = vec![1i32; 1024];
            a.push(2);
            let b = (0..1025i32).collect::<Vec<_>>();
            let c = (0..1025i32).collect::<Vec<_>>();
            let batch = test::build_table_i32(("a", &a), ("b", &b), ("c", &c));
            let input_ptr = batch.column(1).to_data().buffers()[0].as_ptr();
            let batch_mem = get_record_batch_memory_size(&batch);
            let (zc_pool, zc_ctx) = make_limited_ctx(kind, batch_mem)?;
            let prefix_only: LexOrdering =
                [PhysicalSortExpr::new_default(col("a", &batch.schema())?)].into();
            let (mut zc_stream, _) = make_counting_stream(
                batch.schema(),
                vec![Ok(batch)],
                prefix_only,
                1,
                None,
                &zc_ctx,
            );

            let first_out = zc_stream.next().await.unwrap()?;
            assert_eq!(first_out.num_rows(), 1024);
            assert_eq!(
                first_out.column(1).to_data().buffers()[0].as_ptr(),
                input_ptr
            );
            // Trailing 1-row slice still retains the single backing buffer.
            assert_eq!(zc_pool.reserved(), batch_mem);
            let tail_out = zc_stream.next().await.unwrap()?;
            assert_eq!(tail_out.num_rows(), 1);
            assert!(zc_stream.next().await.is_none());
            assert_eq!(zc_pool.reserved(), 0);
            // Output held by caller remains readable after stream frees reservation.
            assert_eq!(first_out.num_rows(), 1024);
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_partial_sort_error_closes_stream_and_stops_polling() -> Result<()> {
        use datafusion_common::utils::memory::get_record_batch_memory_size;
        use std::sync::atomic::Ordering;

        let make_batch = |a_val: i32, rev: bool| {
            let b: Vec<i32> = if rev {
                (0..1024).rev().collect()
            } else {
                (0..1024).collect()
            };
            test::build_table_i32(
                ("a", &vec![a_val; 1024]),
                ("b", &b),
                ("c", &(0..1024).collect()),
            )
        };
        let sample = make_batch(1, false);
        let schema = sample.schema();
        let b_mem = get_record_batch_memory_size(&sample);
        let b_sliced = sample.get_sliced_size()?;
        let a_only: LexOrdering =
            [PhysicalSortExpr::new_default(col("a", &schema)?)].into();
        let abc = abc_ordering(&schema)?;

        // Computed suffix expression (`b + 1`) forces new allocation in sort_columns_by_batch.
        let computed_suffix: LexOrdering = [
            PhysicalSortExpr::new_default(col("a", &schema)?),
            PhysicalSortExpr::new_default(Arc::new(crate::expressions::BinaryExpr::new(
                col("b", &schema)?,
                datafusion_expr::Operator::Plus,
                Arc::new(crate::expressions::Literal::new(
                    datafusion_common::ScalarValue::Int32(Some(1)),
                )),
            ))),
        ]
        .into();
        let mut multi_keys = vec![1i32; 512];
        multi_keys.extend(std::iter::repeat_n(2i32, 512));
        multi_keys.push(3i32);
        let multi_batch = test::build_table_i32(
            ("a", &multi_keys),
            ("b", &(0..1025).rev().collect()),
            ("c", &(0..1025).collect()),
        );
        let multi_mem = get_record_batch_memory_size(&multi_batch);
        let indices_bytes = 1024 * size_of::<(usize, usize)>();

        // Cross-batch suffix concat exact boundary (directly isolates gather_sort_columns).
        let cross_b1 = make_batch(1, true).slice(0, 512);
        let mut cross_keys = vec![1i32; 512];
        cross_keys.extend(std::iter::repeat_n(2i32, 512));
        let cross_b2 = test::build_table_i32(
            ("a", &cross_keys),
            ("b", &(0..1024).rev().collect()),
            ("c", &(0..1024).collect()),
        );
        let suffix_ordering = LexOrdering::new(abc.iter().skip(1).cloned()).unwrap();
        let completed_cross = CompletedPrefixes::new(
            vec![cross_b1.clone(), cross_b2.clone()],
            vec![1024, 1536],
        );
        let sort_cols_cross = completed_cross
            .batches
            .iter()
            .map(|batch| {
                suffix_ordering
                    .iter()
                    .map(|expr| expr.evaluate_to_sort_column(batch))
                    .collect::<Result<Vec<_>>>()
            })
            .collect::<Result<Vec<_>>>()?;
        let index_bytes = 1024 * size_of::<u32>();
        let concat_bytes = 2 * 1024 * size_of::<i32>();

        // Multi-batch computed suffix fail-fast: budget fits batch 1's `b + 1` (2048 B)
        // but not batch 2's completed slice `b + 1` (2048 B).
        let cb1 = make_batch(1, true).slice(0, 512);
        let mut cb2_keys = vec![1i32; 256];
        cb2_keys.extend(std::iter::repeat_n(2i32, 256));
        cb2_keys.push(3i32);
        let cb2 = test::build_table_i32(
            ("a", &cb2_keys),
            ("b", &(0..513).rev().collect()),
            ("c", &(0..513).collect()),
        );
        let cb_mem =
            get_record_batch_memory_size(&cb1) + get_record_batch_memory_size(&cb2);
        let cb_indices_bytes = 1024 * size_of::<(usize, usize)>();

        struct ErrorCase<'a> {
            name: &'a str,
            limit: usize,
            items: Vec<Result<RecordBatch>>,
            ordering: LexOrdering,
            expect_oom: bool,
        }

        for kind in POOL_KINDS {
            let cases = [
                ErrorCase {
                    name: "upstream_err",
                    limit: b_mem * 4,
                    items: vec![
                        Ok(make_batch(1, false)),
                        Err(DataFusionError::Execution("upstream boom".to_string())),
                        Ok(make_batch(2, false)),
                    ],
                    ordering: abc.clone(),
                    expect_oom: false,
                },
                ErrorCase {
                    name: "input_buffer_oom",
                    limit: b_mem + b_mem / 2,
                    items: vec![
                        Ok(make_batch(1, false)),
                        Ok(make_batch(1, false)),
                        Ok(make_batch(2, false)),
                    ],
                    ordering: abc.clone(),
                    expect_oom: true,
                },
                ErrorCase {
                    name: "concat_oom",
                    limit: b_mem * 3 + b_sliced,
                    items: vec![
                        Ok(make_batch(1, false)),
                        Ok(make_batch(1, false)),
                        Ok(make_batch(2, false)),
                        Ok(make_batch(3, false)),
                    ],
                    ordering: a_only.clone(),
                    expect_oom: true,
                },
                ErrorCase {
                    name: "sort_oom",
                    limit: b_mem + b_sliced / 2,
                    items: vec![Ok(make_batch(1, true))],
                    ordering: abc.clone(),
                    expect_oom: true,
                },
                ErrorCase {
                    name: "computed_suffix_sort_cols_oom",
                    limit: multi_mem + indices_bytes + 512,
                    items: vec![Ok(multi_batch.clone())],
                    ordering: computed_suffix.clone(),
                    expect_oom: true,
                },
                ErrorCase {
                    name: "computed_suffix_multibatch_fail_fast_oom",
                    limit: cb_mem + cb_indices_bytes + 512 * size_of::<i32>() + 1024,
                    items: vec![Ok(cb1.clone()), Ok(cb2.clone())],
                    ordering: computed_suffix.clone(),
                    expect_oom: true,
                },
            ];

            for case in cases {
                let (pool, ctx) = make_limited_ctx(kind, case.limit)?;
                let (mut stream, polls) = make_counting_stream(
                    Arc::clone(&schema),
                    case.items,
                    case.ordering,
                    1,
                    None,
                    &ctx,
                );
                let err = stream.next().await.unwrap().unwrap_err();
                if case.expect_oom {
                    assert!(
                        matches!(err, DataFusionError::ResourcesExhausted(_)),
                        "{}: expected ResourcesExhausted, got {err:?}",
                        case.name
                    );
                }
                let polled = polls.load(Ordering::SeqCst);
                assert_eq!(pool.reserved(), 0, "{}: leaked memory", case.name);
                assert!(stream.next().await.is_none(), "{}: not closed", case.name);
                assert!(
                    stream.next().await.is_none(),
                    "{}: not idempotent",
                    case.name
                );
                assert_eq!(
                    polls.load(Ordering::SeqCst),
                    polled,
                    "{}: kept polling upstream after error",
                    case.name
                );
            }

            // Direct gather_sort_columns reservation boundary: fails at -1, succeeds at exact.
            let (p_fail, _) = make_limited_ctx(kind, index_bytes + concat_bytes - 1)?;
            let r_fail = MemoryConsumer::new("PartialSortStream[0]").register(&p_fail);
            r_fail.try_resize(index_bytes)?;
            assert!(matches!(
                completed_cross
                    .gather_sort_columns(
                        0..1024,
                        &sort_cols_cross,
                        &suffix_ordering,
                        &r_fail,
                        index_bytes,
                    )
                    .unwrap_err(),
                DataFusionError::ResourcesExhausted(_)
            ));
            drop(r_fail);
            assert_eq!(p_fail.reserved(), 0);

            let (p_ok, _) = make_limited_ctx(kind, index_bytes + concat_bytes)?;
            let r_ok = MemoryConsumer::new("PartialSortStream[0]").register(&p_ok);
            r_ok.try_resize(index_bytes)?;
            let gathered = completed_cross.gather_sort_columns(
                0..1024,
                &sort_cols_cross,
                &suffix_ordering,
                &r_ok,
                index_bytes,
            )?;
            assert_eq!(gathered.len(), 2);
            assert_eq!(p_ok.reserved(), index_bytes + concat_bytes);
            drop(r_ok);
            assert_eq!(p_ok.reserved(), 0);
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_partial_sort_interleave_output_exact_boundary() -> Result<()> {
        use arrow::array::{FixedSizeBinaryArray, Int32Array};
        use arrow::datatypes::{DataType, Field, Schema};
        use datafusion_common::utils::memory::get_record_batch_memory_size;

        let mut keys = Vec::with_capacity(1025);
        keys.extend(std::iter::repeat_n(0i32, 512));
        keys.extend(std::iter::repeat_n(1i32, 512));
        keys.push(2i32);
        let payload = vec![[7u8; 128]; 1025];
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("p", DataType::FixedSizeBinary(128), false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(keys)),
                Arc::new(FixedSizeBinaryArray::try_from_iter(payload.into_iter())?),
            ],
        )?;
        let input_mem = get_record_batch_memory_size(&batch);
        let completed_sliced = batch.slice(0, 1024).get_sliced_size()?;
        let indices_bytes = 1024 * size_of::<(usize, usize)>();
        let exact_limit = input_mem + indices_bytes + completed_sliced;
        let ordering: LexOrdering =
            [PhysicalSortExpr::new_default(col("a", &schema)?)].into();

        for kind in POOL_KINDS {
            // exact_limit - 1: input + interleave_indices fit; output reservation misses by 1 byte.
            let (p_fail, c_fail) = make_limited_ctx(kind, exact_limit - 1)?;
            let exec_fail = Arc::new(PartialSortExec::new(
                ordering.clone(),
                TestMemoryExec::try_new_exec(
                    &[vec![batch.clone()]],
                    Arc::clone(&schema),
                    None,
                )?,
                1,
            ));
            assert!(matches!(
                collect(exec_fail, c_fail).await.unwrap_err(),
                DataFusionError::ResourcesExhausted(_)
            ));
            assert_eq!(p_fail.reserved(), 0);

            // exact_limit: succeeds and emits all rows.
            let (p_ok, c_ok) = make_limited_ctx(kind, exact_limit)?;
            let exec_ok = Arc::new(PartialSortExec::new(
                ordering.clone(),
                TestMemoryExec::try_new_exec(
                    &[vec![batch.clone()]],
                    Arc::clone(&schema),
                    None,
                )?,
                1,
            ));
            let out = collect(exec_ok, c_ok).await?;
            assert_eq!(out.iter().map(RecordBatch::num_rows).sum::<usize>(), 1025);
            assert_eq!(p_ok.reserved(), 0);
        }

        // fetch = Some(1) with suffix ordering must only reserve output bytes up to
        // the processed prefix, not skipped trailing prefixes.
        let mut fetch_a = vec![0i32; 4];
        fetch_a.extend(std::iter::repeat_n(1i32, 1024));
        fetch_a.push(2i32);
        let mut fetch_b = vec![3, 2, 1, 0];
        fetch_b.extend(0..1024i32);
        fetch_b.push(0);
        let fetch_payload = vec![[9u8; 128]; 1029];
        let fetch_schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
            Field::new("p", DataType::FixedSizeBinary(128), false),
        ]));
        let fetch_batch = RecordBatch::try_new(
            Arc::clone(&fetch_schema),
            vec![
                Arc::new(Int32Array::from(fetch_a)),
                Arc::new(Int32Array::from(fetch_b)),
                Arc::new(FixedSizeBinaryArray::try_from_iter(
                    fetch_payload.into_iter(),
                )?),
            ],
        )?;
        let fetch_input_mem = get_record_batch_memory_size(&fetch_batch);
        let fetch_indices_bytes = size_of::<(usize, usize)>();
        let first_prefix_scratch = 4 * size_of::<u32>();
        let first_prefix_output = fetch_batch.slice(0, 4).get_sliced_size()?;
        let full_completed_output = fetch_batch.slice(0, 1028).get_sliced_size()?;
        let tight_limit = fetch_input_mem
            + fetch_indices_bytes
            + first_prefix_scratch.max(first_prefix_output);
        assert!(
            tight_limit < fetch_input_mem + fetch_indices_bytes + full_completed_output
        );
        let fetch_ordering: LexOrdering = [
            PhysicalSortExpr::new_default(col("a", &fetch_schema)?),
            PhysicalSortExpr::new_default(col("b", &fetch_schema)?),
        ]
        .into();

        for kind in POOL_KINDS {
            let (p_fetch, c_fetch) = make_limited_ctx(kind, tight_limit)?;
            let exec_fetch = Arc::new(
                PartialSortExec::new(
                    fetch_ordering.clone(),
                    TestMemoryExec::try_new_exec(
                        &[vec![fetch_batch.clone()]],
                        Arc::clone(&fetch_schema),
                        None,
                    )?,
                    1,
                )
                .with_fetch(Some(1)),
            );
            let out = collect(exec_fetch, c_fetch).await?;
            assert_eq!(out.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
            assert_eq!(
                out[0]
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .value(0),
                0
            );
            assert_eq!(p_fetch.reserved(), 0);
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_partial_sort_fetch_zero_and_early_drop() -> Result<()> {
        use datafusion_common::utils::memory::get_record_batch_memory_size;
        use std::sync::atomic::Ordering;

        let batch = test::build_table_i32(
            ("a", &vec![1; 512]),
            ("b", &(0..512).collect()),
            ("c", &(0..512).collect()),
        );
        let schema = batch.schema();
        let ordering = abc_ordering(&schema)?;
        let b_mem = get_record_batch_memory_size(&batch);
        let mut a2 = vec![1i32; 512];
        a2.push(2);
        let b2 = test::build_table_i32(
            ("a", &a2),
            ("b", &(0..513).collect()),
            ("c", &(0..513).collect()),
        );

        for kind in POOL_KINDS {
            // fetch == Some(0) under 0-byte pool must not poll upstream.
            let (p0, c0) = make_limited_ctx(kind, 0)?;
            let (mut s0, polls0) = make_counting_stream(
                Arc::clone(&schema),
                vec![Ok(batch.clone())],
                ordering.clone(),
                1,
                Some(0),
                &c0,
            );
            assert!(s0.next().await.is_none());
            assert_eq!(polls0.load(Ordering::SeqCst), 0);
            assert_eq!(p0.reserved(), 0);

            // Early drop while pending is non-empty frees reservation back to 0.
            let (p1, c1) = make_limited_ctx(kind, b_mem * 4)?;
            let (mut s1, _) = make_counting_stream(
                Arc::clone(&schema),
                vec![Ok(b2.clone())],
                ordering.clone(),
                1,
                None,
                &c1,
            );
            let _first = s1.next().await.unwrap()?;
            assert!(p1.reserved() > 0);
            drop(s1);
            assert_eq!(p1.reserved(), 0);

            // Mid-stream fetch exhaustion closes upstream and frees pending reservation immediately.
            let (p2, c2) = make_limited_ctx(kind, b_mem * 4)?;
            let (mut s2, polls2) = make_counting_stream(
                Arc::clone(&schema),
                vec![Ok(b2.clone()), Ok(batch.clone())],
                ordering.clone(),
                1,
                Some(128),
                &c2,
            );
            let out = s2.next().await.unwrap()?;
            assert_eq!(out.num_rows(), 128);
            assert_eq!(p2.reserved(), 0);
            let polled = polls2.load(Ordering::SeqCst);
            assert!(s2.next().await.is_none());
            assert_eq!(polls2.load(Ordering::SeqCst), polled);
        }
        Ok(())
    }
}
