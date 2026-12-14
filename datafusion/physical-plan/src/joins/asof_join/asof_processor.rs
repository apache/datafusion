// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Synchronous batch-pair merge and output for the ASOF join.
//!
//! # Design
//!
//! ## Idea
//!
//! Both inputs are sorted on the match key, and the processor holds one batch
//! per side. Each step finishes one of the two batches: a fast-forward does it
//! by comparing only a boundary row, and a merge goes row by row.
//!
//! ```text
//! ASOF condition: left.ts >= right.ts
//!
//! Side with input batches:
//!
//! Left:   L1 [10, 11, 12]   L2 [21, 23, 25]   L3 [30, 31, 32]
//! Right:  R1 [ 1,  2,  3]   R2 [20, 22, 26]   R3 [40, 41, 42]
//!
//! Pair    Step                 Why                    Output (left, right)
//! L1 R1   fast-forward right   R1 ends at 3 <= 10     -
//! L1 R2   fast-forward left    R2 starts at 20 > 12   (10, 3) (11, 3) (12, 3)
//! L2 R2   merge                L2 and R2 overlap      (21, 20) (23, 22) (25, 22)
//! L3 R2   fast-forward right   R2 ends at 26 <= 30    -
//! L3 R3   fast-forward left    R3 starts at 40 > 32   (30, 26) (31, 26) (32, 26)
//! ```
//!
//! For simplicity, the example has no equality keys. With equality keys, the
//! inputs are sorted on `(equality keys, match key)` and each step compares
//! that pair, so a fast-forward also skips batches of unrelated equality keys.
//!
//! ## Architecture
//!
//! Key functions
//!
//! ```text
//! AsOfProcessor                      Synchronous state machine
//! ├─ next_output_batch()             Entry point for execution
//! │  ├─ fast_forward_right()         Can we skip the current right batch?
//! │  ├─ fast_forward_left()          Can we skip the current left batch?
//! │  └─ merge_current_batch_pair()   Processing until current left/right batch ends
//! └─ AsOfOutput                      Materialize final output
//! ```

use std::cmp::Ordering;

use arrow::array::{ArrayRef, BooleanArray, DynComparator, make_comparator};
use arrow::buffer::NullBuffer;
use arrow::compute::{SortOptions, filter, filter_record_batch};
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use datafusion_common::{
    JoinSide, NullEquality, Result, assert_or_internal_err, float_semantics, internal_err,
};
use datafusion_expr::Operator;
use datafusion_physical_expr::PhysicalExprRef;

use super::AsOfMatchExpr;
use super::output::AsOfOutput;
use crate::joins::utils::{ColumnIndex, JoinKeyComparator, matchable_join_keys};

pub(super) enum JoinStep {
    NeedInput(JoinSide),
    Output(RecordBatch),
    Finished,
}

/// Merges ascending inputs until one side needs another batch.
///
/// For `left >= right`, the right cursor moves past every row the left row can
/// match, and the match is the row just before the cursor. A later right row
/// (or EOF) proves that this row is the nearest match:
///
/// ```text
/// Left: [4, 7]
/// Right batch 1: [2, 6]
/// Right batch 2: [9]
/// Output: [(4, 2), (7, 6)]
/// ```
///
/// Left 7 remains unresolved when right batch 1 ends. The right cursor keeps
/// batch 1 as its previous batch, so row 6 is still the row before the cursor
/// once batch 2 is loaded. For `<` and `<=`, the row at the cursor is selected
/// instead.
///
/// Each scan collects right-row matches and submits them to [`AsOfOutput`] as a
/// slice. A change of right source submits the preceding matches first. Only
/// materialized output carries over between scans, and output size never
/// interrupts a batch-pair scan.
///
/// # Example
///
/// For `left >= right` with no equality keys and `batch_size = 2`, a `None`
/// batch reports EOF for the requested side:
///
/// ```text
/// next_output_batch() -> NeedInput(Left)
/// push_batch(Left, Some([4, 7]))
/// next_output_batch() -> NeedInput(Right)
/// push_batch(Right, Some([2, 6]))
/// next_output_batch() -> NeedInput(Right) // (4, 2) is buffered; 7 is unresolved.
/// push_batch(Right, Some([9]))
/// next_output_batch() -> Output([(4, 2), (7, 6)])
/// next_output_batch() -> NeedInput(Left)
///
/// push_batch(Left, Some([10]))
/// next_output_batch() -> NeedInput(Right)
/// push_batch(Right, None)
/// next_output_batch() -> NeedInput(Left) // (10, 9) is buffered.
/// push_batch(Left, None)
/// next_output_batch() -> Output([(10, 9)])
/// next_output_batch() -> Finished
/// ```
pub(super) struct AsOfProcessor {
    left: Cursor,
    right: Cursor,
    op: Operator,
    comparisons: Comparisons,
    right_matches: Vec<Option<u64>>,
    output: AsOfOutput,
}

impl AsOfProcessor {
    pub(super) fn new(
        left_keys: Vec<PhysicalExprRef>,
        right_keys: Vec<PhysicalExprRef>,
        match_condition: AsOfMatchExpr,
        schema: SchemaRef,
        column_indices: Vec<ColumnIndex>,
        batch_size: usize,
    ) -> Self {
        let comparisons = Comparisons::new(left_keys.len());
        Self {
            left: Cursor::new(JoinSide::Left, left_keys, match_condition.left),
            right: Cursor::new(JoinSide::Right, right_keys, match_condition.right),
            op: match_condition.op,
            comparisons,
            right_matches: Vec::new(),
            output: AsOfOutput::new(schema, column_indices, batch_size),
        }
    }

    /// Drain completed output before requesting input or scanning another pair.
    pub(super) fn next_output_batch(&mut self) -> Result<JoinStep> {
        if let Some(batch) = self.output.next_batch() {
            return Ok(JoinStep::Output(batch));
        }
        if self.left.eof {
            return Ok(JoinStep::Finished);
        }
        if self.left.current_batch_exhausted() {
            return Ok(JoinStep::NeedInput(JoinSide::Left));
        }

        let needs_input = if self.fast_forward_right()? {
            JoinSide::Right
        } else if self.fast_forward_left()? {
            JoinSide::Left
        } else {
            self.merge_current_batch_pair()?
        };
        self.flush_matches()?;
        Ok(match self.output.next_batch() {
            Some(batch) => JoinStep::Output(batch),
            None => JoinStep::NeedInput(needs_input),
        })
    }

    /// Accept a requested batch, or EOF, only after that side's batch is drained.
    pub(super) fn push_batch(
        &mut self,
        side: JoinSide,
        batch: Option<RecordBatch>,
    ) -> Result<()> {
        // Buffered matches index the batches being replaced.
        debug_assert!(self.right_matches.is_empty());
        match side {
            JoinSide::Left => {
                self.left.push_batch(batch)?;
                if self.left.eof {
                    self.output.finish()?;
                }
            }
            JoinSide::Right => self.right.push_batch(batch)?,
            JoinSide::None => return internal_err!("ASOF input must be left or right"),
        }
        self.comparisons.retain_batches(
            self.left.batch.as_ref().map(|batch| batch.id),
            self.right.batch.as_ref().map(|batch| batch.id),
            self.right.prev_batch.as_ref().map(|batch| batch.id),
        );
        Ok(())
    }

    /// Merges the batch pair row by row until one side runs out, and returns
    /// that side.
    ///
    /// # Example
    ///
    /// This function does:
    /// - Begin: both left and right are at row 0
    /// - Left row 0: move right past 2, stop at 6, and emit (4, 2)
    /// - Left row 1: move right past 6, and run out of right rows before knowing
    ///   whether the next right batch holds a closer match
    /// - End: return `Right`, with left row 1 still unresolved
    ///
    /// ```text
    /// ASOF condition: left.ts >= right.ts
    ///
    /// Left
    /// 4    <- cursor before
    /// 7    <- cursor after (unresolved)
    ///
    /// Right
    /// 2    <- cursor before
    /// 6
    ///      <- cursor after (`right.row == num_rows`)
    /// ```
    fn merge_current_batch_pair(&mut self) -> Result<JoinSide> {
        while !self.left.current_batch_exhausted() {
            if !self.left.batch().is_matchable(self.left.row) {
                self.right_matches.push(None);
                self.left.row += 1;
                continue;
            }
            if self.right.current_batch_exhausted() {
                if !self.right.eof {
                    return Ok(JoinSide::Right);
                }
            } else if self.should_advance_right(self.left.row, self.right.row)? {
                self.advance_right(self.right.row + 1)?;
                continue;
            }
            let selected = self.select_match(self.left.row)?;
            self.right_matches.push(selected.map(|row| row as u64));
            self.left.row += 1;
        }
        Ok(JoinSide::Left)
    }

    /// Skips the rest of the right batch after comparing only its last row.
    ///
    /// The skip emits no joined pairs.
    ///
    /// # Example
    ///
    /// This function does:
    /// - Begin: both left and right are at row 0
    /// - Check: compare left row 0, with right last row in the batch, and find out
    ///   the whole right batch can get skipped
    /// - Fast-forward: skip the current right batch by setting its index
    ///
    /// ```text
    /// ASOF condition: left.ts >= right.ts
    ///
    /// Left
    /// 10   <- cursor
    /// 12
    ///
    /// Right
    /// 1    <- cursor before
    /// 3
    /// 5    
    ///      <- cursor after (`right.row == num_rows`)
    /// ```
    fn fast_forward_right(&mut self) -> Result<bool> {
        if self.right.current_batch_exhausted()
            || !self.left.batch().is_matchable(self.left.row)
        {
            return Ok(false);
        }
        let end = self.right.batch().num_rows();
        if !self.should_advance_right(self.left.row, end - 1)? {
            return Ok(false);
        }
        self.advance_right(end)?;
        Ok(true)
    }

    /// Resolves the rest of the left batch after comparing only its first and
    /// last rows.
    ///
    /// The skip emits one joined pair per left row: all share the same right
    /// row, or all are unmatched.
    ///
    /// # Example
    ///
    /// This function does:
    /// - Begin: left is at row 0, right is at row 2
    /// - Check: compare left last row in the batch, with right row 2, and find out
    ///   no left row can move the right cursor, so they all share one match
    /// - Fast-forward: emit that match for every left row, and skip the current
    ///   left batch by setting its index
    ///
    /// ```text
    /// ASOF condition: left.ts >= right.ts
    ///
    /// Left
    /// 10   <- cursor before
    /// 12
    /// 14
    ///      <- cursor after (`left.row == num_rows`)
    ///
    /// Right
    /// 1
    /// 5    <- match for 10, 12 and 14
    /// 20   <- cursor
    /// ```
    fn fast_forward_left(&mut self) -> Result<bool> {
        if self.right.current_batch_exhausted() {
            return Ok(false);
        }
        let first = self.left.row;
        let last = self.left.batch().num_rows() - 1;
        if !self.left.batch().is_matchable(first)
            || !self.left.batch().is_matchable(last)
            || self.should_advance_right(last, self.right.row)?
        {
            return Ok(false);
        }

        let left = self.left.batch();
        let before_cursor = self.matches_before_cursor();
        let selected = match self.right.candidate(before_cursor) {
            Some((right, row)) => {
                let first_group = self.comparisons.groups(left, first, right, row)?;
                let last_group = self.comparisons.groups(left, last, right, row)?;
                match (first_group, last_group) {
                    (Ordering::Equal, Ordering::Equal) => Some(row as u64),
                    // The candidate is outside the entire valid left group range.
                    (Ordering::Less, _) | (_, Ordering::Greater) => None,
                    _ => return Ok(false),
                }
            }
            None => None,
        };
        let end = left.num_rows();
        self.right_matches.extend((self.left.row..end).map(|row| {
            if left.is_matchable(row) {
                selected
            } else {
                None
            }
        }));
        self.left.row = end;
        Ok(true)
    }

    fn should_advance_right(
        &mut self,
        left_row: usize,
        right_row: usize,
    ) -> Result<bool> {
        let left = self.left.batch();
        let right = self.right.batch();
        match self.comparisons.groups(left, left_row, right, right_row)? {
            Ordering::Less => Ok(true),
            Ordering::Greater => Ok(false),
            Ordering::Equal => {
                let order = self.comparisons.values(left, left_row, right, right_row)?;
                Ok(match self.op {
                    Operator::Lt | Operator::GtEq => order != Ordering::Greater,
                    Operator::LtEq | Operator::Gt => order == Ordering::Less,
                    _ => unreachable!("ASOF operator is validated by try_new"),
                })
            }
        }
    }

    /// `>` and `>=` match the row before the right cursor, `<` and `<=` the row
    /// at it.
    fn matches_before_cursor(&self) -> bool {
        matches!(self.op, Operator::Gt | Operator::GtEq)
    }

    /// Moves the right cursor forward to `row` of its batch.
    fn advance_right(&mut self, row: usize) -> Result<()> {
        if self.right.row == 0 && self.matches_before_cursor() {
            // Matches buffered so far index the previous batch.
            self.flush_matches()?;
        }
        self.right.row = row;
        Ok(())
    }

    fn select_match(&mut self, left_row: usize) -> Result<Option<usize>> {
        let before_cursor = self.matches_before_cursor();
        let Some((right, row)) = self.right.candidate(before_cursor) else {
            return Ok(None);
        };
        let group = self
            .comparisons
            .groups(self.left.batch(), left_row, right, row)?;
        Ok((group == Ordering::Equal).then_some(row))
    }

    fn flush_matches(&mut self) -> Result<()> {
        if self.right_matches.is_empty() {
            return Ok(());
        }
        let right = if self.matches_before_cursor() {
            self.right.batch_before()
        } else {
            self.right.batch.as_ref()
        };
        // Every left row before the cursor has a match, buffered or already output.
        let left_start = self.left.row - self.right_matches.len();
        self.output.append(
            &self.left.batch().payload,
            left_start,
            right.map(|batch| &batch.payload),
            &self.right_matches,
        )?;
        self.right_matches.clear();
        Ok(())
    }
}

struct EvaluatedBatch {
    id: usize,
    payload: RecordBatch,
    keys: Vec<ArrayRef>,
    match_key: ArrayRef,
    /// Combined logical validity of equality keys and the match key. Always
    /// `None` on the right side, which drops rows with a null key on load.
    matchable: Option<NullBuffer>,
}

impl EvaluatedBatch {
    fn num_rows(&self) -> usize {
        self.payload.num_rows()
    }

    fn is_matchable(&self, row: usize) -> bool {
        self.matchable
            .as_ref()
            .is_none_or(|valid| valid.is_valid(row))
    }
}

/// One input's loaded batches and its position in them.
struct Cursor {
    side: JoinSide,
    key_exprs: Vec<PhysicalExprRef>,
    match_expr: PhysicalExprRef,
    /// Stays loaded after it is exhausted, until a non-empty batch replaces it.
    batch: Option<EvaluatedBatch>,
    /// Right side only: the batch before `batch`, it's needed when the match is the
    /// last row of previous batch.
    prev_batch: Option<EvaluatedBatch>,
    /// Indexes `batch`.
    row: usize,
    eof: bool,
    next_batch_id: usize,
}

impl Cursor {
    fn new(
        side: JoinSide,
        key_exprs: Vec<PhysicalExprRef>,
        match_expr: PhysicalExprRef,
    ) -> Self {
        Self {
            side,
            key_exprs,
            match_expr,
            batch: None,
            prev_batch: None,
            row: 0,
            eof: false,
            next_batch_id: 0,
        }
    }

    fn push_batch(&mut self, batch: Option<RecordBatch>) -> Result<()> {
        assert_or_internal_err!(
            self.current_batch_exhausted() && !self.eof,
            "ASOF input must be exhausted before loading another batch"
        );
        let Some(batch) = batch else {
            self.eof = true;
            return Ok(());
        };
        // A batch without rows leaves the cursor at the end of the loaded one.
        let Some(batch) = self.evaluate_batch(batch)? else {
            return Ok(());
        };
        let exhausted = self.batch.replace(batch);
        if self.side == JoinSide::Right {
            self.prev_batch = exhausted;
        }
        self.row = 0;
        Ok(())
    }

    /// Evaluates the key expressions, or returns `None` if no row remains.
    ///
    /// For right side, nulls will get filtered at this step.
    fn evaluate_batch(
        &mut self,
        mut payload: RecordBatch,
    ) -> Result<Option<EvaluatedBatch>> {
        if payload.num_rows() == 0 {
            return Ok(None);
        }
        let mut keys = self
            .key_exprs
            .iter()
            .map(|expr| expr.evaluate(&payload)?.into_array(payload.num_rows()))
            .collect::<Result<Vec<_>>>()?;
        let match_key = self
            .match_expr
            .evaluate(&payload)?
            .into_array(payload.num_rows())?;
        // SQL treats signed zero as equal, unlike Arrow's ordering comparator.
        keys.push(float_semantics::normalize(match_key));
        let mut matchable = matchable_join_keys(&keys, NullEquality::NullEqualsNothing);
        if self.side == JoinSide::Right
            && let Some(valid) = matchable.take()
        {
            // A right row with a null key matches nothing. Dropping it makes the
            // row before the cursor always a comparable row.
            let valid = BooleanArray::new(valid.into_inner(), None);
            payload = filter_record_batch(&payload, &valid)?;
            if payload.num_rows() == 0 {
                return Ok(None);
            }
            for key in &mut keys {
                *key = filter(key, &valid)?;
            }
        }
        let match_key = keys.pop().expect("the match key was pushed last");
        let batch = EvaluatedBatch {
            id: self.next_batch_id,
            payload,
            keys,
            match_key,
            matchable,
        };
        self.next_batch_id += 1;
        Ok(Some(batch))
    }

    fn current_batch_exhausted(&self) -> bool {
        self.batch
            .as_ref()
            .is_none_or(|batch| self.row >= batch.num_rows())
    }

    fn batch(&self) -> &EvaluatedBatch {
        self.batch.as_ref().expect("ASOF cursor has a loaded batch")
    }

    /// The batch that holds the row before the cursor.
    fn batch_before(&self) -> Option<&EvaluatedBatch> {
        if self.row > 0 {
            self.batch.as_ref()
        } else {
            self.prev_batch.as_ref()
        }
    }

    /// The right row that a left row of the same key group matches: the row
    /// before the cursor, or the row at it.
    fn candidate(&self, before_cursor: bool) -> Option<(&EvaluatedBatch, usize)> {
        if before_cursor {
            let batch = self.batch_before()?;
            let last = batch.num_rows() - 1;
            Some((batch, self.row.checked_sub(1).unwrap_or(last)))
        } else {
            let batch = self.batch.as_ref()?;
            (self.row < batch.num_rows()).then_some((batch, self.row))
        }
    }
}

type BatchPair = (usize, usize);

/// Arrow comparators capture arrays; cache by (right, left) batch identity.
struct Comparisons {
    options: Vec<SortOptions>,
    groups: [Option<(BatchPair, JoinKeyComparator)>; 2],
    next_slot: usize,
    values: Option<(BatchPair, DynComparator)>,
}

impl Comparisons {
    fn new(num_keys: usize) -> Self {
        Self {
            options: vec![SortOptions::default(); num_keys],
            groups: [None, None],
            next_slot: 0,
            values: None,
        }
    }

    fn groups(
        &mut self,
        left: &EvaluatedBatch,
        left_row: usize,
        right: &EvaluatedBatch,
        right_row: usize,
    ) -> Result<Ordering> {
        if self.options.is_empty() {
            return Ok(Ordering::Equal);
        }
        let pair = (right.id, left.id);
        let slot =
            match self.groups.iter().position(|entry| {
                entry.as_ref().is_some_and(|(cached, _)| *cached == pair)
            }) {
                Some(slot) => slot,
                None => {
                    let slot = self
                        .groups
                        .iter()
                        .position(Option::is_none)
                        .unwrap_or(self.next_slot);
                    self.next_slot = (slot + 1) % self.groups.len();
                    self.groups[slot] = Some((
                        pair,
                        JoinKeyComparator::new(
                            &right.keys,
                            &left.keys,
                            &self.options,
                            NullEquality::NullEqualsNothing,
                        )?,
                    ));
                    slot
                }
            };
        Ok(self.groups[slot]
            .as_ref()
            .unwrap()
            .1
            .compare(right_row, left_row))
    }

    fn values(
        &mut self,
        left: &EvaluatedBatch,
        left_row: usize,
        right: &EvaluatedBatch,
        right_row: usize,
    ) -> Result<Ordering> {
        let pair = (right.id, left.id);
        if self
            .values
            .as_ref()
            .is_none_or(|(cached, _)| *cached != pair)
        {
            self.values = Some((
                pair,
                make_comparator(
                    right.match_key.as_ref(),
                    left.match_key.as_ref(),
                    SortOptions::default(),
                )?,
            ));
        }
        Ok(self.values.as_ref().unwrap().1(right_row, left_row))
    }

    fn retain_batches(
        &mut self,
        left: Option<usize>,
        right: Option<usize>,
        previous: Option<usize>,
    ) {
        for slot in &mut self.groups {
            if slot.as_ref().is_some_and(|((r, l), _)| {
                Some(*l) != left || (Some(*r) != right && Some(*r) != previous)
            }) {
                *slot = None;
            }
        }
        if self
            .values
            .as_ref()
            .is_some_and(|((r, l), _)| Some(*l) != left || Some(*r) != right)
        {
            self.values = None;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use arrow::array::{AsArray, Int32Array};
    use arrow::datatypes::{DataType, Field, Int32Type, Schema};
    use datafusion_physical_expr::expressions::Column;

    fn batch(ts: &[i32]) -> Option<RecordBatch> {
        let ts: ArrayRef = Arc::new(Int32Array::from(ts.to_vec()));
        Some(RecordBatch::try_from_iter([("ts", ts)]).unwrap())
    }

    /// Renders a step the way the [`AsOfProcessor`] docs write it.
    fn step(processor: &mut AsOfProcessor) -> Result<String> {
        Ok(match processor.next_output_batch()? {
            JoinStep::NeedInput(side) => format!("NeedInput({side:?})"),
            JoinStep::Output(batch) => {
                let ts = |column| batch.column(column).as_primitive::<Int32Type>();
                let pairs: Vec<_> = ts(0).values().iter().zip(ts(1).values()).collect();
                format!("Output({pairs:?})")
            }
            JoinStep::Finished => "Finished".to_string(),
        })
    }

    /// Replays the example in the [`AsOfProcessor`] docs.
    #[test]
    fn processor_example() -> Result<()> {
        let ts = || -> PhysicalExprRef { Arc::new(Column::new("ts", 0)) };
        let schema = Arc::new(Schema::new(vec![
            Field::new("left_ts", DataType::Int32, false),
            Field::new("right_ts", DataType::Int32, true),
        ]));
        let column_indices = [JoinSide::Left, JoinSide::Right]
            .map(|side| ColumnIndex { index: 0, side })
            .to_vec();
        // `left.ts >= right.ts`, no equality keys, `batch_size = 2`.
        let mut processor = AsOfProcessor::new(
            vec![],
            vec![],
            AsOfMatchExpr::new(ts(), Operator::GtEq, ts()),
            schema,
            column_indices,
            2,
        );

        assert_eq!(step(&mut processor)?, "NeedInput(Left)");
        processor.push_batch(JoinSide::Left, batch(&[4, 7]))?;
        assert_eq!(step(&mut processor)?, "NeedInput(Right)");
        processor.push_batch(JoinSide::Right, batch(&[2, 6]))?;
        // (4, 2) is buffered; 7 is unresolved.
        assert_eq!(step(&mut processor)?, "NeedInput(Right)");
        processor.push_batch(JoinSide::Right, batch(&[9]))?;
        assert_eq!(step(&mut processor)?, "Output([(4, 2), (7, 6)])");
        assert_eq!(step(&mut processor)?, "NeedInput(Left)");

        processor.push_batch(JoinSide::Left, batch(&[10]))?;
        assert_eq!(step(&mut processor)?, "NeedInput(Right)");
        processor.push_batch(JoinSide::Right, None)?;
        // (10, 9) is buffered.
        assert_eq!(step(&mut processor)?, "NeedInput(Left)");
        processor.push_batch(JoinSide::Left, None)?;
        assert_eq!(step(&mut processor)?, "Output([(10, 9)])");
        assert_eq!(step(&mut processor)?, "Finished");
        Ok(())
    }
}
