// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::cmp::Ordering;
use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use arrow::array::{
    Array, ArrayRef, BooleanArray, DynComparator, RecordBatch, RecordBatchOptions,
    make_comparator, new_null_array,
};
use arrow::buffer::NullBuffer;
use arrow::compute::{SortOptions, interleave};
use arrow::datatypes::{DataType, SchemaRef};
use datafusion_common::float_semantics;
use datafusion_common::utils::memory::RecordBatchMemoryCounter;
use datafusion_common::{JoinSide, NullEquality, Result, internal_err};
use datafusion_execution::memory_pool::MemoryReservation;
use datafusion_expr::Operator;
use datafusion_physical_expr_common::physical_expr::PhysicalExprRef;
use futures::{Stream, StreamExt, ready};

use crate::joins::utils::{ColumnIndex, JoinKeyComparator, matchable_join_keys};
use crate::metrics::{BaselineMetrics, Gauge, RecordOutput, Time};
use crate::{RecordBatchStream, SendableRecordBatchStream};

use super::exec::BroadcastRightInput;

/// Who pays for the input batches a stream holds in the memory pool.
pub(super) enum InputMemory {
    /// Held so the shared batches stay reserved until the last stream
    /// finishes, even if the plan is dropped first.
    Broadcast { _input: Arc<BroadcastRightInput> },
    Streamed {
        reservation: MemoryReservation,
        peak_mem_used: Gauge,
    },
}

/// Last eligible right row for the current left equality group.
///
/// The row and its evaluated keys survive right batch changes and output
/// flushes. It belongs to the join state rather than `InputCursor` because its
/// validity also depends on the current left equality group.
struct Candidate {
    /// Right batch containing the nearest eligible row.
    batch: Arc<RecordBatch>,
    /// Row index within `batch`.
    row: usize,
    /// Evaluated equality keys retained when the right cursor changes batches.
    key_arrays: Arc<[ArrayRef]>,
    /// Identity used to invalidate the cached candidate/left comparator.
    key_batch_id: usize,
}

/// Cursor over one ordered input stream.
///
/// Expressions are evaluated once per non-empty batch. `key_batch_id` changes
/// whenever a new batch is loaded so comparators cannot retain stale arrays.
pub(super) struct InputCursor {
    /// Remaining input batches.
    stream: SendableRecordBatchStream,
    /// Equality expressions evaluated for each batch.
    key_exprs: Vec<PhysicalExprRef>,
    /// Ordered match expression evaluated for each batch.
    match_expr: PhysicalExprRef,
    /// Current non-empty batch.
    batch: Option<Arc<RecordBatch>>,
    /// Evaluated equality-key arrays for `batch`.
    key_arrays: Arc<[ArrayRef]>,
    /// Rows whose equality keys are all non-NULL.
    key_validity: Option<NullBuffer>,
    /// Evaluated and normalized match values for `batch`.
    match_array: Option<ArrayRef>,
    /// Logical NULLs cached separately so row checks avoid constructing
    /// `ScalarValue`s and still handle nested representations such as dictionaries.
    match_validity: Option<NullBuffer>,
    /// Monotonic identity of the current arrays.
    key_batch_id: usize,
    /// Current row within `batch`.
    row: usize,
    /// Whether the input stream has returned EOF.
    eof: bool,
}

impl InputCursor {
    pub(super) fn new(
        stream: SendableRecordBatchStream,
        key_exprs: Vec<PhysicalExprRef>,
        match_expr: PhysicalExprRef,
    ) -> Self {
        Self {
            stream,
            key_exprs,
            match_expr,
            batch: None,
            key_arrays: Arc::from([]),
            key_validity: None,
            match_array: None,
            match_validity: None,
            key_batch_id: 0,
            row: 0,
            eof: false,
        }
    }

    fn has_row(&self) -> bool {
        self.batch
            .as_ref()
            .is_some_and(|batch| self.row < batch.num_rows())
    }

    fn clear_batch(&mut self) {
        self.batch = None;
        self.key_arrays = Arc::from([]);
        self.key_validity = None;
        self.match_array = None;
        self.match_validity = None;
        self.row = 0;
    }

    fn poll_ensure_row(
        &mut self,
        cx: &mut Context<'_>,
        elapsed_compute: &Time,
    ) -> Poll<Result<bool>> {
        loop {
            if self.has_row() {
                return Poll::Ready(Ok(true));
            }
            self.clear_batch();
            if self.eof {
                return Poll::Ready(Ok(false));
            }
            let Some(batch) = ready!(self.stream.poll_next_unpin(cx)).transpose()? else {
                self.eof = true;
                return Poll::Ready(Ok(false));
            };
            if batch.num_rows() == 0 {
                continue;
            }
            let batch = Arc::new(batch);
            let _timer = elapsed_compute.timer();
            let key_arrays = self
                .key_exprs
                .iter()
                .map(|expr| expr.evaluate(&batch)?.into_array(batch.num_rows()))
                .collect::<Result<Vec<_>>>()?;
            self.key_validity =
                matchable_join_keys(&key_arrays, NullEquality::NullEqualsNothing);
            self.key_arrays = key_arrays.into();
            let match_array = self
                .match_expr
                .evaluate(&batch)?
                .into_array(batch.num_rows())?;
            self.match_validity = match_array.logical_nulls();
            // Arrow's comparator distinguishes -0.0 from +0.0, while SQL does
            // not. Normalizing once here is cheaper than fixing every row-level
            // comparison and lets the cached comparator use the arrays directly.
            self.match_array = Some(float_semantics::normalize(match_array));
            self.key_batch_id += 1;
            self.batch = Some(batch);
        }
    }

    fn group_has_null(&self) -> bool {
        self.key_validity
            .as_ref()
            .is_some_and(|validity| validity.is_null(self.row))
    }

    fn match_is_null(&self) -> bool {
        self.match_validity
            .as_ref()
            .is_some_and(|validity| validity.is_null(self.row))
    }

    fn batch_row(&self) -> Result<(Arc<RecordBatch>, usize)> {
        let batch = self.batch.as_ref().ok_or_else(|| {
            datafusion_common::internal_datafusion_err!("ASOF input batch is missing")
        })?;
        Ok((Arc::clone(batch), self.row))
    }

    fn advance(&mut self) {
        self.row += 1;
    }
}

/// Row references accumulated for the next output batch.
///
/// For right output, `None` represents NULL padding for an unmatched left row.
/// For example, indices `[Some((0, 2)), None, Some((1, 0))]` select row 2 from
/// the first source batch, a NULL, and row 0 from the second source batch.
#[derive(Default)]
struct PendingRows {
    /// Distinct source batches referenced by `indices`. `Arc` keeps per-row
    /// clones O(1) and provides stable identity for deduplication.
    sources: Vec<Arc<RecordBatch>>,
    /// Maps an `Arc<RecordBatch>` pointer to its index in `sources`.
    source_by_ptr: HashMap<usize, usize>,
    /// Per-output-row `(source, row)` references or NULL padding.
    indices: Vec<Option<(usize, usize)>>,
}

impl PendingRows {
    fn len(&self) -> usize {
        self.indices.len()
    }

    fn is_empty(&self) -> bool {
        self.indices.is_empty()
    }

    fn push(&mut self, batch: Arc<RecordBatch>, row: usize) {
        let ptr = Arc::as_ptr(&batch) as usize;
        let source = *self.source_by_ptr.entry(ptr).or_insert_with(|| {
            let source = self.sources.len();
            self.sources.push(batch);
            source
        });
        self.indices.push(Some((source, row)));
    }

    fn push_null(&mut self) {
        self.indices.push(None);
    }

    fn materialize_column(
        &self,
        source_column: usize,
        data_type: &DataType,
        interleave_indices: &mut Vec<(usize, usize)>,
    ) -> Result<ArrayRef> {
        if self.indices.is_empty() {
            return internal_err!("ASOF output materialization has no pending rows");
        }

        if self.sources.len() == 1
            && self.indices.iter().all(Option::is_some)
            && let Some((0, first_row)) = self.indices[0]
            && self
                .indices
                .iter()
                .enumerate()
                .all(|(offset, index)| *index == Some((0, first_row + offset)))
        {
            return Ok(self.sources[0]
                .column(source_column)
                .slice(first_row, self.indices.len()));
        }

        let has_null = self.indices.iter().any(Option::is_none);
        let null_array = has_null.then(|| new_null_array(data_type, 1));
        let mut source_arrays: Vec<&dyn Array> =
            Vec::with_capacity(self.sources.len() + usize::from(has_null));
        if let Some(null_array) = &null_array {
            source_arrays.push(null_array.as_ref());
        }
        source_arrays.extend(
            self.sources
                .iter()
                .map(|batch| batch.column(source_column).as_ref()),
        );
        let source_offset = usize::from(has_null);
        interleave_indices.clear();
        interleave_indices.extend(self.indices.iter().map(|index| match index {
            Some((source, row)) => (source + source_offset, *row),
            None => (0, 0),
        }));
        interleave(&source_arrays, interleave_indices).map_err(Into::into)
    }

    fn clear(&mut self) {
        self.sources.clear();
        self.source_by_ptr.clear();
        self.indices.clear();
    }
}

/// Per-left-partition state for the monotonic ASOF scan.
///
/// For left rows `(A, 4), (A, 7)` and right rows `(A, 2), (A, 6)`, the
/// candidate advances from `(A, 2)` to `(A, 6)` without rewinding the right
/// cursor. Cursors and the candidate survive input batch changes and output
/// flushes; a change of equality group clears the candidate before reuse.
///
/// The hot path avoids materializing scalar values: expressions are evaluated
/// once per batch, comparators are cached by batch identity, and both cursors
/// only move forward. Input batches and evaluated arrays remain shared through
/// `Arc`; output can therefore use a zero-copy slice when its rows are contiguous.
pub(super) struct AsOfJoinStream {
    /// Output schema used when pending row references are materialized.
    schema: SchemaRef,
    /// Cursor over the current left partition.
    left: InputCursor,
    /// Independent cursor over the ordered right input.
    right: InputCursor,
    /// How this stream's input batches are counted in the memory pool.
    input_memory: InputMemory,
    /// Validated ordered match operator.
    op: Operator,
    /// Projected output columns and their input sides.
    column_indices: Vec<ColumnIndex>,
    /// Whether any projected column needs a right row reference.
    projects_right: bool,
    /// Nearest eligible right row for the current equality group.
    candidate: Option<Candidate>,
    /// Equality-key ordering shared by the comparator caches.
    group_sort_options: Vec<SortOptions>,
    /// Cached comparator for the current right and left input batches.
    input_group_comparator: Option<(usize, usize, JoinKeyComparator)>,
    /// Cached comparator for the candidate and current left batches.
    candidate_group_comparator: Option<(usize, usize, JoinKeyComparator)>,
    /// Cached match-key comparator for the current right and left batches.
    /// Building it performs type dispatch, so doing so once per batch pair avoids
    /// repeating that work for every candidate comparison.
    input_match_comparator: Option<(usize, usize, DynComparator)>,
    /// Left row references accumulated for the next output batch.
    pending_left: PendingRows,
    /// Matched right row references, aligned with `pending_left`.
    pending_right: PendingRows,
    /// Maximum number of pending rows before an output flush.
    batch_size: usize,
    metrics: BaselineMetrics,
}

impl AsOfJoinStream {
    #[expect(clippy::too_many_arguments)]
    pub(super) fn new(
        schema: SchemaRef,
        left: InputCursor,
        right: InputCursor,
        op: Operator,
        column_indices: Vec<ColumnIndex>,
        batch_size: usize,
        metrics: BaselineMetrics,
        input_memory: InputMemory,
    ) -> Self {
        let group_sort_options = vec![
            SortOptions {
                descending: false,
                nulls_first: true,
            };
            left.key_exprs.len()
        ];
        Self {
            pending_left: PendingRows::default(),
            pending_right: PendingRows::default(),
            schema,
            left,
            right,
            input_memory,
            op,
            projects_right: column_indices
                .iter()
                .any(|column| column.side == JoinSide::Right),
            column_indices,
            candidate: None,
            group_sort_options,
            input_group_comparator: None,
            candidate_group_comparator: None,
            input_match_comparator: None,
            batch_size: batch_size.max(1),
            metrics,
        }
    }

    /// Releases the exhausted right batch and flushes any older pending rows
    /// before polling upstream for the next right batch.
    fn release_exhausted_right(&mut self) -> Result<Option<RecordBatch>> {
        let had_batch = self.right.batch.is_some();
        if had_batch {
            self.right.clear_batch();
            self.input_group_comparator = None;
            self.input_match_comparator = None;
        }
        if matches!(self.input_memory, InputMemory::Streamed { .. }) {
            if self.pending_right.sources.iter().any(|batch| {
                self.candidate
                    .as_ref()
                    .is_none_or(|candidate| !Arc::ptr_eq(batch, &candidate.batch))
            }) {
                return self.flush().map(Some);
            }
            if had_batch {
                self.update_reservation()?;
            }
        }
        Ok(None)
    }

    /// Reserves right-side memory currently held by this stream: the right
    /// cursor's batch, evaluated keys, and validity bitmaps, the candidate's
    /// batch and keys, and any batches referenced by `pending_right`.
    ///
    /// Left batches are not reserved because every left row is emitted in
    /// order, bounding `pending_left` to at most `batch_size` rows.
    fn update_reservation(&mut self) -> Result<()> {
        let InputMemory::Streamed {
            reservation,
            peak_mem_used,
        } = &mut self.input_memory
        else {
            return Ok(());
        };
        let mut counter = RecordBatchMemoryCounter::new();
        for batch in &self.pending_right.sources {
            counter.count_batch(batch);
        }
        if let Some(batch) = &self.right.batch {
            counter.count_batch(batch);
        }
        for array in self
            .right
            .key_arrays
            .iter()
            .chain(self.right.match_array.as_ref())
        {
            counter.count_array(array.as_ref());
        }
        for validity in [&self.right.key_validity, &self.right.match_validity]
            .into_iter()
            .flatten()
        {
            counter.count_array(&BooleanArray::new(validity.inner().clone(), None));
        }
        if let Some(candidate) = &self.candidate {
            counter.count_batch(&candidate.batch);
            for array in candidate.key_arrays.iter() {
                counter.count_array(array.as_ref());
            }
        }
        let size = counter.memory_usage();
        reservation.try_resize(size)?;
        peak_mem_used.set_max(size);
        Ok(())
    }

    fn compare_input_groups(&mut self) -> Result<Ordering> {
        if self.group_sort_options.is_empty() {
            return Ok(Ordering::Equal);
        }
        let _timer = self.metrics.elapsed_compute().timer();
        let right_batch_id = self.right.key_batch_id;
        let left_batch_id = self.left.key_batch_id;
        if self
            .input_group_comparator
            .as_ref()
            .is_none_or(|(right, left, _)| {
                *right != right_batch_id || *left != left_batch_id
            })
        {
            let comparator = JoinKeyComparator::new(
                self.right.key_arrays.as_ref(),
                self.left.key_arrays.as_ref(),
                &self.group_sort_options,
                NullEquality::NullEqualsNothing,
            )?;
            self.input_group_comparator =
                Some((right_batch_id, left_batch_id, comparator));
        }
        let (_, _, comparator) = self
            .input_group_comparator
            .as_ref()
            .expect("ASOF input group comparator must be initialized");
        Ok(comparator.compare(self.right.row, self.left.row))
    }

    fn candidate_is_other_group(&mut self) -> Result<bool> {
        let Some(candidate) = &self.candidate else {
            return Ok(false);
        };
        if self.group_sort_options.is_empty() {
            return Ok(false);
        }
        let _timer = self.metrics.elapsed_compute().timer();
        let candidate_batch_id = candidate.key_batch_id;
        let left_batch_id = self.left.key_batch_id;
        if self
            .candidate_group_comparator
            .as_ref()
            .is_none_or(|(candidate, left, _)| {
                *candidate != candidate_batch_id || *left != left_batch_id
            })
        {
            let comparator = JoinKeyComparator::new(
                candidate.key_arrays.as_ref(),
                self.left.key_arrays.as_ref(),
                &self.group_sort_options,
                NullEquality::NullEqualsNothing,
            )?;
            self.candidate_group_comparator =
                Some((candidate_batch_id, left_batch_id, comparator));
        }
        let (_, _, comparator) = self
            .candidate_group_comparator
            .as_ref()
            .expect("ASOF candidate group comparator must be initialized");
        Ok(comparator.compare(candidate.row, self.left.row) != Ordering::Equal)
    }

    /// Compares the current right match value with the current left match value.
    ///
    /// This always returns natural ascending order (`right.cmp(left)`), regardless
    /// of scan direction. [`is_eligible`] interprets that order for the four ASOF
    /// operators, keeping direction-specific logic out of the comparator cache.
    fn compare_input_matches(&mut self) -> Result<Ordering> {
        let _timer = self.metrics.elapsed_compute().timer();
        let right_batch_id = self.right.key_batch_id;
        let left_batch_id = self.left.key_batch_id;
        if self
            .input_match_comparator
            .as_ref()
            .is_none_or(|(right, left, _)| {
                *right != right_batch_id || *left != left_batch_id
            })
        {
            let right = self.right.match_array.as_ref().ok_or_else(|| {
                datafusion_common::internal_datafusion_err!(
                    "ASOF right match array is missing"
                )
            })?;
            let left = self.left.match_array.as_ref().ok_or_else(|| {
                datafusion_common::internal_datafusion_err!(
                    "ASOF left match array is missing"
                )
            })?;
            let comparator = make_comparator(
                right.as_ref(),
                left.as_ref(),
                SortOptions {
                    descending: false,
                    nulls_first: true,
                },
            )?;
            self.input_match_comparator =
                Some((right_batch_id, left_batch_id, comparator));
        }
        let (_, _, comparator) = self
            .input_match_comparator
            .as_ref()
            .expect("ASOF input match comparator must be initialized");
        Ok(comparator(self.right.row, self.left.row))
    }

    /// Produces the next output batch without resetting the merge state.
    ///
    /// Each left row first validates its equality group, then advances the right
    /// cursor while right groups sort before it or right match values remain
    /// eligible. The last eligible right row becomes the candidate. Empty input
    /// batches are skipped. Right EOF preserves that candidate for later left
    /// rows in the same group; left EOF flushes the final pending rows. NULL keys
    /// and group changes clear the candidate, while output flushes only clear
    /// pending row references.
    ///
    /// ```text
    /// while the output batch is not full:
    ///   load the current left row, or flush/finish at left EOF
    ///   if its match or equality key is NULL, emit it unmatched and advance left
    ///   clear the candidate if the left equality group changed
    ///   while the current right row is before the left group or is eligible:
    ///     remember the nearest eligible row and advance right
    ///   emit the left row with the candidate (or NULLs), then advance left
    /// flush pending rows without resetting either cursor or the candidate
    /// ```
    fn poll_next_impl(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<RecordBatch>>> {
        loop {
            if self.pending_left.len() >= self.batch_size {
                return Poll::Ready(Some(self.flush()));
            }
            // Replacing a candidate can release a right batch. Return its
            // reservation before the left input needs memory for its next batch.
            if self.left.batch.is_some() && !self.left.has_row() {
                self.update_reservation()?;
            }
            if !ready!(
                self.left
                    .poll_ensure_row(cx, self.metrics.elapsed_compute())
            )? {
                if !self.pending_left.is_empty() {
                    return Poll::Ready(Some(self.flush()));
                }
                self.candidate = None;
                self.candidate_group_comparator = None;
                self.input_group_comparator = None;
                self.input_match_comparator = None;
                self.right.clear_batch();
                self.update_reservation()?;
                self.metrics.done();
                return Poll::Ready(None);
            }

            if self.left.match_is_null() || self.left.group_has_null() {
                self.candidate = None;
                self.candidate_group_comparator = None;
                self.push_current_left()?;
                self.left.advance();
                continue;
            }
            if self.candidate_is_other_group()? {
                self.candidate = None;
                self.candidate_group_comparator = None;
            }

            loop {
                if !self.right.has_row() {
                    if self.right.eof {
                        break;
                    }
                    if let Some(batch) = self.release_exhausted_right()? {
                        return Poll::Ready(Some(Ok(batch)));
                    }
                    if !ready!(
                        self.right
                            .poll_ensure_row(cx, self.metrics.elapsed_compute())
                    )? {
                        break;
                    }
                    self.update_reservation()?;
                }
                if self.right.group_has_null() {
                    self.right.advance();
                    continue;
                }
                match self.compare_input_groups()? {
                    Ordering::Less => {
                        self.right.advance();
                        continue;
                    }
                    Ordering::Greater => break,
                    Ordering::Equal => {}
                }
                if self.right.match_is_null() {
                    self.right.advance();
                    continue;
                }
                if !is_eligible(self.op, self.compare_input_matches()?) {
                    break;
                }
                let (batch, row) = self.right.batch_row()?;
                if self
                    .candidate_group_comparator
                    .as_ref()
                    .is_some_and(|(batch_id, _, _)| *batch_id != self.right.key_batch_id)
                {
                    self.candidate_group_comparator = None;
                }
                // Replacing the candidate selects the nearest eligible row.
                // Equal match values have no secondary ordering, so which tied
                // row wins is intentionally nondeterministic.
                self.candidate = Some(Candidate {
                    batch,
                    row,
                    key_arrays: Arc::clone(&self.right.key_arrays),
                    key_batch_id: self.right.key_batch_id,
                });
                self.right.advance();
            }

            self.push_current_left()?;
            self.left.advance();
        }
    }

    fn push_current_left(&mut self) -> Result<()> {
        let _timer = self.metrics.elapsed_compute().timer();
        let (left_batch, left_row) = self.left.batch_row()?;
        self.pending_left.push(left_batch, left_row);
        if self.projects_right {
            match &self.candidate {
                Some(candidate) => {
                    self.pending_right
                        .push(Arc::clone(&candidate.batch), candidate.row);
                }
                None => self.pending_right.push_null(),
            }
        }
        Ok(())
    }

    /// Materializes pending row references while preserving both cursors and the
    /// current equality-group candidate.
    fn flush(&mut self) -> Result<RecordBatch> {
        let batch = {
            let _timer = self.metrics.elapsed_compute().timer();
            let row_count = self.pending_left.len();
            let mut arrays = Vec::with_capacity(self.schema.fields().len());
            let mut interleave_indices = Vec::new();
            for (field, column) in self.schema.fields().iter().zip(&self.column_indices) {
                let pending = match column.side {
                    JoinSide::Left => &self.pending_left,
                    JoinSide::Right => &self.pending_right,
                    JoinSide::None => {
                        return internal_err!(
                            "ASOF projection cannot contain a mark column"
                        );
                    }
                };
                arrays.push(pending.materialize_column(
                    column.index,
                    field.data_type(),
                    &mut interleave_indices,
                )?);
            }
            self.pending_left.clear();
            self.pending_right.clear();
            let options = RecordBatchOptions::new().with_row_count(Some(row_count));
            RecordBatch::try_new_with_options(Arc::clone(&self.schema), arrays, &options)?
        };
        self.update_reservation()?;
        (&batch).record_output(&self.metrics);
        Ok(batch)
    }
}

impl RecordBatchStream for AsOfJoinStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

impl Stream for AsOfJoinStream {
    type Item = Result<RecordBatch>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        self.poll_next_impl(cx)
    }
}

fn is_eligible(op: Operator, right_vs_left: Ordering) -> bool {
    match op {
        Operator::Gt => right_vs_left == Ordering::Less,
        Operator::GtEq => right_vs_left != Ordering::Greater,
        Operator::Lt => right_vs_left == Ordering::Greater,
        Operator::LtEq => right_vs_left != Ordering::Less,
        _ => unreachable!("ASOF match operator is validated by try_new"),
    }
}
