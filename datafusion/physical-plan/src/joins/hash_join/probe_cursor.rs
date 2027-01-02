// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Expand duplicate groups at output-batch granularity.
//!
//! Lookup results contain only successful matches, with their original probe
//! indices. The cursor remembers the next result and the next member of its group.
//! See [`GroupCursor`] for an example.
//!
//! Completion means all key matches were enumerated. It does not say whether
//! any pair survived the residual ON predicate; that is the join's decision.

use std::ops::Range;

use arrow::array::{UInt32Array, UInt64Array};
use arrow::buffer::ScalarBuffer;
use datafusion_common::{Result, internal_err};

use crate::joins::join_index::{
    GroupRows, JoinIndexMap, LookupResult, MatchHandles, RowId,
};

/// At most one batch of key-equal pairs, before residual filtering.
pub(super) struct MatchChunk {
    pub(super) build_rows: UInt64Array,
    pub(super) probe_rows: UInt32Array,
    /// Probe rows whose first equality pair was enumerated in this chunk.
    /// Continuing a large group must not count that probe row again.
    pub(super) newly_matched_probe_rows: usize,
}

/// Consecutive candidate pairs that share a probe row.
#[derive(Clone, Debug)]
pub(super) enum BuildRun {
    /// `rows` is the part of `group` in this chunk. Both are positions in the
    /// index's [`GroupRows`], not build-row IDs.
    Group {
        group: Range<usize>,
        rows: Range<usize>,
    },
    /// The build-row ID of a key that has a single build row.
    Row(usize),
}

impl BuildRun {
    pub(super) fn len(&self) -> usize {
        match self {
            Self::Group { rows, .. } => rows.len(),
            Self::Row(_) => 1,
        }
    }
}

/// Like [`MatchChunk`], with build rows left unresolved in [`PairBuffer::runs`].
pub(super) struct RunChunk {
    pub(super) probe_rows: UInt32Array,
    pub(super) newly_matched_probe_rows: usize,
}

/// Expands lookup results into build/probe pairs, remembering the next pair to emit.
///
/// # Example
///
/// For handle `1` matching probe row `1`, with `batch_size = 2`,
/// [`next_batch`](Self::next_batch) moves the cursor from `pos1` to `pos2`,
/// emitting the build row IDs in between (`[22, 33]`).
///
/// ```text
/// MatchHandles:
/// 0 -> [...]
/// 1 -> [22, 33, 44, 55]
///       ^       ^
///       pos1    pos2
///
/// Before:
///     pos1: (match_index, offset_in_group) = (1, 0)
///
/// After `next_batch()`:
///     pos2: (match_index, offset_in_group) = (1, 2)
///     emitted build rows: [22, 33]
///     emitted probe rows: [1, 1]
/// ```
pub(super) struct GroupCursor {
    matches: LookupResult,
    position: GroupPosition,
}

/// Position of the next build/probe pair to emit.
///
/// See [`GroupCursor`] for an example.
#[derive(Default)]
struct GroupPosition {
    match_index: usize,
    offset_in_group: usize,
}

impl GroupCursor {
    pub(super) fn new(matches: LookupResult) -> Self {
        Self {
            matches,
            position: GroupPosition::default(),
        }
    }

    pub(super) fn is_finished(&self) -> bool {
        self.position.match_index == self.matches.len()
    }

    pub(super) fn has_groups(&self) -> bool {
        match &self.matches {
            LookupResult::U32(matches) => matches.has_groups(),
            LookupResult::U64(matches) => matches.has_groups(),
        }
    }

    /// Like [`Self::next_batch`], but describes the build rows as runs in
    /// `buffers.runs` instead of reading their IDs. Requires [`Self::has_groups`].
    pub(super) fn next_runs(
        &mut self,
        batch_size: usize,
        buffers: &mut PairBuffer,
    ) -> Result<RunChunk> {
        if batch_size == 0 {
            return internal_err!("Join pair batch size must be positive");
        }
        buffers.clear_for(0, batch_size);
        buffers.runs.clear();
        let PairBuffer {
            probe_rows, runs, ..
        } = buffers;
        let newly_matched_probe_rows = match &self.matches {
            LookupResult::U32(matches) => {
                self.position
                    .expand(matches, batch_size, probe_rows, |run| runs.push(run))
            }
            LookupResult::U64(matches) => {
                self.position
                    .expand(matches, batch_size, probe_rows, |run| runs.push(run))
            }
        }?;
        let (_, probe_rows) = buffers.finish();
        Ok(RunChunk {
            probe_rows,
            newly_matched_probe_rows,
        })
    }

    /// Return the next chunk of at most `batch_size` build/probe row-index pairs,
    /// resuming from the saved position, which may be partway through a group.
    ///
    /// See [`GroupCursor`] for an example.
    pub(super) fn next_batch(
        &mut self,
        index: &JoinIndexMap,
        batch_size: usize,
        buffers: &mut PairBuffer,
    ) -> Result<MatchChunk> {
        if batch_size == 0 {
            return internal_err!("Join pair batch size must be positive");
        }
        if self.is_finished() {
            return Ok(MatchChunk {
                build_rows: UInt64Array::new_null(0),
                probe_rows: UInt32Array::new_null(0),
                newly_matched_probe_rows: 0,
            });
        }

        // Case 1: All matches are singletons.
        // By convention, upstream batches follow the configured `batch_size`,
        // so materialize all matches directly without slicing or coalescing.
        let singletons = match &self.matches {
            LookupResult::U32(matches) if !matches.has_groups() => {
                buffers.clear_for(matches.len(), 0);
                buffers
                    .build_rows
                    .extend(matches.row_or_start().iter().map(|&row| u64::from(row)));
                let (build_rows, _) = buffers.finish();
                Some((
                    build_rows,
                    UInt32Array::new(matches.probe_indices().clone(), None),
                ))
            }
            LookupResult::U64(matches) if !matches.has_groups() => Some((
                UInt64Array::new(matches.row_or_start().clone(), None),
                UInt32Array::new(matches.probe_indices().clone(), None),
            )),
            _ => None,
        };
        if let Some((build_rows, probe_rows)) = singletons {
            self.position.match_index = self.matches.len();
            return Ok(MatchChunk {
                build_rows,
                probe_rows,
                newly_matched_probe_rows: self.matches.len(),
            });
        }

        // Case 2: Probe rows have multiple matches
        buffers.clear_for(batch_size, batch_size);
        let newly_matched_probe_rows = match (&self.matches, index.group_rows()) {
            (LookupResult::U32(matches), GroupRows::U32(rows)) => self
                .position
                .expand_rows(rows, matches, batch_size, buffers),
            (LookupResult::U64(matches), GroupRows::U64(rows)) => self
                .position
                .expand_rows(rows, matches, batch_size, buffers),
            _ => {
                return internal_err!(
                    "Join matches and group rows have different ID widths"
                );
            }
        }?;
        let (build_rows, probe_rows) = buffers.finish();
        Ok(MatchChunk {
            build_rows,
            probe_rows,
            newly_matched_probe_rows,
        })
    }
}

impl GroupPosition {
    /// Fill empty `output` with up to `batch_size` build/probe pairs, advancing
    /// `self` to the next pair.
    ///
    /// See [`GroupCursor`] for an example.
    fn expand_rows<T: RowId>(
        &mut self,
        group_rows: &[T],
        matches: &MatchHandles<T>,
        batch_size: usize,
        output: &mut PairBuffer,
    ) -> Result<usize> {
        let build_rows = &mut output.build_rows;
        self.expand(
            matches,
            batch_size,
            &mut output.probe_rows,
            |run| match run {
                BuildRun::Group { rows, .. } => {
                    build_rows.extend(group_rows[rows].iter().map(|&row| row.as_u64()));
                }
                BuildRun::Row(row) => build_rows.push(row as u64),
            },
        )
    }

    /// Fill empty `probe_rows` with up to `batch_size` entries, passing the build
    /// side of the same pairs to `emit`, and advance `self` to the next pair.
    #[inline]
    fn expand<T: RowId>(
        &mut self,
        matches: &MatchHandles<T>,
        batch_size: usize,
        probe_rows: &mut Vec<u32>,
        mut emit: impl FnMut(BuildRun),
    ) -> Result<usize> {
        // The caller handles singleton-only batches; mixed batches use zero ends for singletons.
        let Some(ends) = matches.group_ends() else {
            return internal_err!("Group expansion requires group metadata");
        };
        let row_or_start = matches.row_or_start();
        let probe_indices = matches.probe_indices();
        let mut newly_matched = 0;
        let mut match_index = self.match_index;
        let mut offset_in_group = self.offset_in_group;

        // Process one handle at a time until the batch is full or matches run out.
        let first = self.match_index;
        for ((&row_or_start, &group_end), &probe_row) in row_or_start[first..]
            .iter()
            .zip(&ends[first..])
            .zip(&probe_indices[first..])
        {
            if probe_rows.len() == batch_size {
                break;
            }

            // Count a probe match once, even when its group spans several batches.
            if offset_in_group == 0 {
                newly_matched += 1;
            }

            let group_end = group_end.as_index();
            if group_end != 0 {
                // Copy as much of this group as fits, resuming at the saved offset.
                let group_start = row_or_start.as_index();
                let start = group_start + offset_in_group;
                let available = batch_size - probe_rows.len();
                let count = (group_end - start).min(available);
                let end = start + count;
                emit(BuildRun::Group {
                    group: group_start..group_end,
                    rows: start..end,
                });
                probe_rows.resize(probe_rows.len() + count, probe_row);
                if end != group_end {
                    offset_in_group += count;
                    break;
                }
            } else {
                emit(BuildRun::Row(row_or_start.as_index()));
                probe_rows.push(probe_row);
            }

            // Finish this match before advancing to the next probe row.
            match_index += 1;
            offset_in_group = 0;
        }
        self.match_index = match_index;
        self.offset_in_group = offset_in_group;
        Ok(newly_matched)
    }
}

/// Own both reusable vectors and their Arrow views. Retaining the views lets
/// the next chunk reclaim their allocation after the caller materializes output.
pub(super) struct PairBuffer {
    build_rows: Vec<u64>,
    probe_rows: Vec<u32>,
    /// Filled by [`GroupCursor::next_runs`].
    pub(super) runs: Vec<BuildRun>,
    retained: Option<(ScalarBuffer<u64>, ScalarBuffer<u32>)>,
}

impl PairBuffer {
    pub(super) fn new() -> Self {
        Self {
            build_rows: vec![],
            probe_rows: vec![],
            runs: vec![],
            retained: None,
        }
    }

    fn clear_for(&mut self, build_capacity: usize, probe_capacity: usize) {
        if let Some((build, probe)) = self.retained.take() {
            self.build_rows = build.into();
            self.probe_rows = probe.into();
        }
        self.build_rows.clear();
        self.probe_rows.clear();
        if self.build_rows.capacity() < build_capacity {
            self.build_rows.reserve_exact(build_capacity);
        }
        if self.probe_rows.capacity() < probe_capacity {
            self.probe_rows.reserve_exact(probe_capacity);
        }
    }

    fn finish(&mut self) -> (UInt64Array, UInt32Array) {
        let build: UInt64Array = std::mem::take(&mut self.build_rows).into();
        let probe: UInt32Array = std::mem::take(&mut self.probe_rows).into();
        self.retained = Some((build.values().clone(), probe.values().clone()));
        (build, probe)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{ArrayRef, Int32Array};
    use datafusion_common::NullEquality;
    use datafusion_common::hash_utils::RandomState;
    use datafusion_execution::memory_pool::{
        MemoryConsumer, MemoryPool, UnboundedMemoryPool,
    };

    use super::*;
    use crate::joins::join_index::LookupScratch;

    #[test]
    fn expand_group_across_chunks() -> Result<()> {
        let build: [ArrayRef; 1] = [Arc::new(Int32Array::from(vec![10, 20, 10]))];
        let probe: [ArrayRef; 1] = [Arc::new(Int32Array::from(vec![20, 99, 10]))];
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let reservation = MemoryConsumer::new("cursor test").register(&pool);
        let index = JoinIndexMap::try_new(
            &build,
            &RandomState::default(),
            NullEquality::NullEqualsNothing,
            None,
            build[0].len(),
            &reservation,
        )?;
        let mut scratch = LookupScratch::new();
        let mut cursor =
            GroupCursor::new(index.lookup_batch(&build, &probe, &mut scratch)?);
        let mut buffers = PairBuffer::new();

        // Emit the singleton 20 and the first member of group 10. Probe row 1 misses.
        let first = cursor.next_batch(&index, 2, &mut buffers)?;
        assert_eq!(first.build_rows.values().as_ref(), &[1, 0]);
        assert_eq!(first.probe_rows.values().as_ref(), &[0, 2]);
        assert_eq!(first.newly_matched_probe_rows, 2);
        assert!(!cursor.is_finished());

        // Resume group 10 without counting probe row 2 again.
        let second = cursor.next_batch(&index, 2, &mut buffers)?;
        assert_eq!(second.build_rows.values().as_ref(), &[2]);
        assert_eq!(second.probe_rows.values().as_ref(), &[2]);
        assert_eq!(second.newly_matched_probe_rows, 0);
        assert!(cursor.is_finished());
        Ok(())
    }
}
