// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Materialization and coalescing for the ASOF join.

use arrow::array::{Array, UInt64Array, new_null_array};
use arrow::compute::{BatchCoalescer, take};
use arrow::datatypes::SchemaRef;
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion_common::{JoinSide, Result, internal_err};

use crate::joins::utils::ColumnIndex;

/// Materializes joined rows and coalesces small output batches.
///
/// Holds no input state: each [`Self::append`] names its left rows and the
/// right batch its matches index, so the caller alone tracks input progress.
///
/// ```text
/// append(left, 0, Some(right_1), [Some(0), Some(1)]) // Left rows 0..2.
/// append(left, 2, Some(right_2), [Some(0), None])    // Left rows 2..4.
/// next_batch()                                       // Drain completed output until None.
///
/// // Once the left input reaches EOF:
/// finish()                                           // Flush the final partial output batch.
/// next_batch()                                       // Drain remaining output until None.
/// ```
pub(super) struct AsOfOutput {
    /// Column index projection from [left_batch, right_batch] to final output.
    column_indices: Vec<ColumnIndex>,
    output_batch: BatchCoalescer,
}

impl AsOfOutput {
    pub(super) fn new(
        schema: SchemaRef,
        column_indices: Vec<ColumnIndex>,
        batch_size: usize,
    ) -> Self {
        let batch_size = batch_size.max(1);
        Self {
            column_indices,
            output_batch: BatchCoalescer::new(schema, batch_size)
                .with_biggest_coalesce_batch_size(Some(batch_size / 2)),
        }
    }

    /// Appends one output row per left row starting at `left_start`.
    ///
    /// Each entry selects a right row for the next left row, or null right
    /// columns for `None`. The right batch may be absent when all entries are null.
    pub(super) fn append(
        &mut self,
        left: &RecordBatch,
        left_start: usize,
        right: Option<&RecordBatch>,
        right_matches: &[Option<u64>],
    ) -> Result<()> {
        if right_matches.is_empty() {
            return Ok(());
        }
        let batch = self.join_batch(left, left_start, right, right_matches)?;
        self.output_batch.push_batch(batch)?;
        Ok(())
    }

    /// Left rows are consecutive; only right rows need an indexed gather.
    fn join_batch(
        &self,
        left: &RecordBatch,
        left_start: usize,
        right: Option<&RecordBatch>,
        right_matches: &[Option<u64>],
    ) -> Result<RecordBatch> {
        let num_rows = right_matches.len();
        debug_assert!(left_start + num_rows <= left.num_rows());
        debug_assert!(right_matches.iter().all(|row| {
            row.is_none_or(|row| right.is_some_and(|right| row < right.num_rows() as u64))
        }));
        let right_indices = UInt64Array::from_iter(right_matches.iter().copied());
        let all_unmatched = right_indices.null_count() == num_rows;
        if right.is_none() && !all_unmatched {
            return internal_err!("ASOF matches require a right batch");
        }
        let schema = self.output_batch.schema();
        let mut columns = Vec::with_capacity(self.column_indices.len());
        for (output_index, column) in self.column_indices.iter().enumerate() {
            columns.push(match column.side {
                JoinSide::Left => left.column(column.index).slice(left_start, num_rows),
                JoinSide::Right => match right.filter(|_| !all_unmatched) {
                    Some(right) => {
                        take(right.column(column.index).as_ref(), &right_indices, None)?
                    }
                    None => {
                        new_null_array(schema.field(output_index).data_type(), num_rows)
                    }
                },
                JoinSide::None => {
                    return internal_err!("ASOF output columns must be left or right");
                }
            });
        }
        let options = RecordBatchOptions::new().with_row_count(Some(num_rows));
        Ok(RecordBatch::try_new_with_options(
            schema, columns, &options,
        )?)
    }

    pub(super) fn next_batch(&mut self) -> Option<RecordBatch> {
        self.output_batch.next_completed_batch()
    }

    pub(super) fn finish(&mut self) -> Result<()> {
        self.output_batch.finish_buffered_batch()?;
        Ok(())
    }
}
