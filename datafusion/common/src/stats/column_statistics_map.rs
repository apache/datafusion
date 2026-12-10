// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! [`ColumnStatisticsMap`]: per-column statistics keyed by column index.

use std::fmt::{self, Debug};
use std::ops::{Index, IndexMut};

use super::{ColumnStatistics, Precision};

/// The value that [`ColumnStatisticsMap`] returns for a column without stored
/// statistics.
static UNKNOWN: ColumnStatistics = ColumnStatistics {
    null_count: Precision::Absent,
    max_value: Precision::Absent,
    min_value: Precision::Absent,
    sum_value: Precision::Absent,
    distinct_count: Precision::Absent,
    byte_size: Precision::Absent,
};

/// The [`ColumnStatistics`] of each column of a schema, keyed by column index.
///
/// A map has a length: the number of columns in the schema it describes.
/// Every index below the length has statistics. A column without stored
/// statistics reads as [`ColumnStatistics::new_unknown`].
///
/// A map stores only the columns that it was given. This keeps wide schemas
/// cheap: [`Self::new_unknown`] allocates nothing, and [`Self::project`] costs
/// time in the number of stored and projected columns, not in the width of
/// the schema.
///
/// # Example
/// ```
/// # use datafusion_common::{ColumnStatistics, ColumnStatisticsMap};
/// # use datafusion_common::stats::Precision;
/// let mut stats = ColumnStatisticsMap::new_unknown(100_000);
/// stats.set(7, ColumnStatistics::new_unknown().with_null_count(Precision::Exact(3)));
///
/// let projected = stats.project(&[7, 42]);
/// assert_eq!(projected.len(), 2);
/// assert_eq!(projected[0].null_count, Precision::Exact(3));
/// assert_eq!(projected[1], ColumnStatistics::new_unknown());
/// ```
#[derive(Clone, Default)]
pub struct ColumnStatisticsMap {
    len: usize,
    /// Invariant: sorted by index, each index unique and below `len`.
    /// An entry may hold unknown statistics.
    entries: Vec<(usize, ColumnStatistics)>,
}

impl ColumnStatisticsMap {
    /// Returns a map of `len` columns that all have unknown statistics.
    pub fn new_unknown(len: usize) -> Self {
        Self {
            len,
            entries: Vec::new(),
        }
    }

    /// Returns a map of `len` columns from `(index, statistics)` pairs in any
    /// order. Columns without a pair have unknown statistics. When an index
    /// repeats, the last pair wins.
    ///
    /// # Panics
    /// Panics if an index is not below `len`.
    pub fn from_entries(
        len: usize,
        entries: impl IntoIterator<Item = (usize, ColumnStatistics)>,
    ) -> Self {
        let mut entries: Vec<_> = entries.into_iter().collect();
        if !entries.is_sorted_by(|a, b| a.0 < b.0) {
            // A stable sort keeps the pairs for one index in input order.
            entries.sort_by_key(|(i, _)| *i);
            entries.reverse();
            entries.dedup_by_key(|(i, _)| *i);
            entries.reverse();
        }
        if let Some((last, _)) = entries.last() {
            assert!(*last < len, "column index {last} out of bounds for {len}");
        }
        Self { len, entries }
    }

    /// Returns the number of columns.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Returns `true` if the map has no columns.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    fn position(&self, index: usize) -> Result<usize, usize> {
        self.entries.binary_search_by_key(&index, |(i, _)| *i)
    }

    /// Returns the statistics of column `index`, or `None` if `index` is not
    /// below [`Self::len`].
    pub fn get(&self, index: usize) -> Option<&ColumnStatistics> {
        if index >= self.len {
            return None;
        }
        Some(match self.position(index) {
            Ok(p) => &self.entries[p].1,
            Err(_) => &UNKNOWN,
        })
    }

    /// Returns the statistics of column `index` for update, or `None` if
    /// `index` is not below [`Self::len`]. A column without stored statistics
    /// gets a stored unknown entry.
    pub fn get_mut(&mut self, index: usize) -> Option<&mut ColumnStatistics> {
        if index >= self.len {
            return None;
        }
        let p = match self.position(index) {
            Ok(p) => p,
            Err(p) => {
                self.entries
                    .insert(p, (index, ColumnStatistics::new_unknown()));
                p
            }
        };
        Some(&mut self.entries[p].1)
    }

    /// Replaces the statistics of column `index`.
    ///
    /// # Panics
    /// Panics if `index` is not below [`Self::len`].
    pub fn set(&mut self, index: usize, stats: ColumnStatistics) {
        assert!(
            index < self.len,
            "column index {index} out of bounds for {}",
            self.len
        );
        match self.position(index) {
            Ok(p) => self.entries[p].1 = stats,
            Err(p) => self.entries.insert(p, (index, stats)),
        }
    }

    /// Appends a column.
    pub fn push(&mut self, stats: ColumnStatistics) {
        if stats != UNKNOWN {
            self.entries.push((self.len, stats));
        }
        self.len += 1;
    }

    /// Removes the last column and returns its statistics, or `None` if the
    /// map is empty.
    pub fn pop(&mut self) -> Option<ColumnStatistics> {
        let last = self.len.checked_sub(1)?;
        self.len = last;
        match self.entries.last() {
            Some((i, _)) if *i == last => self.entries.pop().map(|(_, c)| c),
            _ => Some(ColumnStatistics::new_unknown()),
        }
    }

    /// Keeps the first `len` columns and drops the rest. Does nothing if
    /// `len` is not below [`Self::len`].
    pub fn truncate(&mut self, len: usize) {
        if len < self.len {
            let end = self.entries.partition_point(|(i, _)| *i < len);
            self.entries.truncate(end);
            self.len = len;
        }
    }

    /// Appends the columns of `other` after the columns of `self`.
    pub fn append(&mut self, other: Self) {
        let offset = self.len;
        self.entries
            .extend(other.entries.into_iter().map(|(i, c)| (i + offset, c)));
        self.len += other.len;
    }

    /// Returns an iterator over the statistics of every column, in index
    /// order.
    pub fn iter(&self) -> Iter<'_> {
        Iter {
            next: 0,
            end: self.len,
            entries: &self.entries,
        }
    }

    /// Returns an iterator over the `(index, statistics)` pairs of the stored
    /// columns, in index order. Columns not visited have unknown statistics.
    pub fn iter_known(
        &self,
    ) -> impl ExactSizeIterator<Item = (usize, &ColumnStatistics)> {
        self.entries.iter().map(|(i, c)| (*i, c))
    }

    /// Applies `f` to the statistics of every column and returns the
    /// results, or `None` if `f` returns `None` for any column.
    ///
    /// A column without stored statistics counts as `f` returning `None`, so
    /// this costs time in the stored columns only. `f` must return `None` for
    /// unknown statistics.
    pub fn all_known<'a, T>(
        &'a self,
        f: impl FnMut(&'a ColumnStatistics) -> Option<T>,
    ) -> Option<std::vec::IntoIter<T>> {
        if self.entries.len() != self.len {
            return None;
        }
        self.entries
            .iter()
            .map(|(_, c)| c)
            .map(f)
            .collect::<Option<Vec<_>>>()
            .map(Vec::into_iter)
    }

    /// Returns an iterator over the `(index, statistics)` pairs of the stored
    /// columns for update, in index order.
    ///
    /// To update a column without stored statistics too, call
    /// [`Self::get_mut`] for it first: that stores an entry.
    pub fn iter_known_mut(
        &mut self,
    ) -> impl ExactSizeIterator<Item = (usize, &mut ColumnStatistics)> {
        self.entries.iter_mut().map(|(i, c)| (*i, c))
    }

    /// Returns an iterator over the statistics of every column for update, in
    /// index order.
    ///
    /// This stores an entry for every column, so it costs time and memory in
    /// [`Self::len`]. Prefer [`Self::map_known`] when an unknown column stays
    /// unknown.
    pub fn iter_mut(&mut self) -> impl ExactSizeIterator<Item = &mut ColumnStatistics> {
        if self.entries.len() != self.len {
            let mut sparse = std::mem::take(&mut self.entries).into_iter().peekable();
            self.entries = (0..self.len)
                .map(|i| match sparse.next_if(|(j, _)| *j == i) {
                    Some(entry) => entry,
                    None => (i, ColumnStatistics::new_unknown()),
                })
                .collect();
        }
        self.entries.iter_mut().map(|(_, c)| c)
    }

    /// Applies `f` to the statistics of every stored column.
    ///
    /// `f` must map unknown statistics to unknown statistics, because it does
    /// not see the columns without stored statistics.
    pub fn map_known(
        mut self,
        mut f: impl FnMut(ColumnStatistics) -> ColumnStatistics,
    ) -> Self {
        for (_, c) in &mut self.entries {
            *c = f(std::mem::take(c));
        }
        self
    }

    /// Returns the statistics of the columns at `projection`: column `j` of
    /// the result is column `projection[j]` of `self`. `projection` may be in
    /// any order and may repeat an index.
    ///
    /// # Panics
    /// Panics if an index in `projection` is not below [`Self::len`].
    pub fn project(mut self, projection: &[usize]) -> Self {
        // `taken[p]` is the result position that took entry `p`. A repeated
        // index clones from there.
        const FREE: usize = usize::MAX;
        let mut taken = vec![FREE; self.entries.len()];
        let mut out = Vec::with_capacity(projection.len().min(self.entries.len()));
        for (j, &i) in projection.iter().enumerate() {
            assert!(
                i < self.len,
                "projection index {i} out of bounds for {}",
                self.len
            );
            let Ok(p) = self.position(i) else { continue };
            let stats = if taken[p] == FREE {
                taken[p] = out.len();
                std::mem::take(&mut self.entries[p].1)
            } else {
                let prev: &(usize, ColumnStatistics) = &out[taken[p]];
                prev.1.clone()
            };
            out.push((j, stats));
        }
        Self {
            len: projection.len(),
            entries: out,
        }
    }

    /// Merges `other` into `self` column by column with `f`. A column
    /// without stored statistics on either side has none in the result, so
    /// `f` must return unknown statistics when either input is unknown.
    ///
    /// # Panics
    /// Panics if the maps have different lengths.
    pub(crate) fn merge_known_with(
        &mut self,
        other: &Self,
        mut f: impl FnMut(&mut ColumnStatistics, &ColumnStatistics),
    ) {
        assert_eq!(self.len, other.len);
        let mut rhs = other.entries.iter().peekable();
        self.entries.retain_mut(|(i, lhs)| {
            while rhs.next_if(|(j, _)| j < i).is_some() {}
            match rhs.next_if(|(j, _)| j == i) {
                Some((_, r)) => {
                    f(lhs, r);
                    true
                }
                None => false,
            }
        });
    }

    /// Returns the statistics of every column as a `Vec`.
    pub fn to_vec(&self) -> Vec<ColumnStatistics> {
        self.iter().cloned().collect()
    }
}

/// Builds a map from the statistics of every column, in index order.
impl From<Vec<ColumnStatistics>> for ColumnStatisticsMap {
    fn from(columns: Vec<ColumnStatistics>) -> Self {
        columns.into_iter().collect()
    }
}

impl crate::heap_size::DFHeapSize for ColumnStatisticsMap {
    fn heap_size(&self, ctx: &mut crate::heap_size::DFHeapSizeCtx) -> usize {
        self.entries.heap_size(ctx)
    }
}

impl Extend<ColumnStatistics> for ColumnStatisticsMap {
    fn extend<I: IntoIterator<Item = ColumnStatistics>>(&mut self, iter: I) {
        iter.into_iter().for_each(|c| self.push(c));
    }
}

/// Builds a map from the statistics of every column, in index order. Stores
/// no entry for a column with unknown statistics.
impl FromIterator<ColumnStatistics> for ColumnStatisticsMap {
    fn from_iter<I: IntoIterator<Item = ColumnStatistics>>(iter: I) -> Self {
        let iter = iter.into_iter();
        let mut entries = Vec::with_capacity(iter.size_hint().0);
        let mut len = 0;
        for stats in iter {
            if stats != UNKNOWN {
                entries.push((len, stats));
            }
            len += 1;
        }
        // Gives back the reservation for the unknown columns of a mostly
        // unknown input.
        if entries.len() < entries.capacity() / 2 {
            entries.shrink_to_fit();
        }
        Self { len, entries }
    }
}

impl Index<usize> for ColumnStatisticsMap {
    type Output = ColumnStatistics;

    fn index(&self, index: usize) -> &ColumnStatistics {
        self.get(index).unwrap_or_else(|| {
            panic!("column index {index} out of bounds for {}", self.len)
        })
    }
}

/// Stores an unknown entry for a column without stored statistics, like
/// [`ColumnStatisticsMap::get_mut`].
impl IndexMut<usize> for ColumnStatisticsMap {
    fn index_mut(&mut self, index: usize) -> &mut ColumnStatistics {
        let len = self.len;
        self.get_mut(index)
            .unwrap_or_else(|| panic!("column index {index} out of bounds for {len}"))
    }
}

/// Compares column by column: a stored unknown entry equals a missing one.
impl PartialEq for ColumnStatisticsMap {
    fn eq(&self, other: &Self) -> bool {
        self.len == other.len && self.iter().eq(other.iter())
    }
}

impl Eq for ColumnStatisticsMap {}

/// Formats as a list of every column, like `Vec<ColumnStatistics>`.
impl Debug for ColumnStatisticsMap {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_list().entries(self.iter()).finish()
    }
}

impl<'a> IntoIterator for &'a ColumnStatisticsMap {
    type Item = &'a ColumnStatistics;
    type IntoIter = Iter<'a>;

    fn into_iter(self) -> Iter<'a> {
        self.iter()
    }
}

impl IntoIterator for ColumnStatisticsMap {
    type Item = ColumnStatistics;
    type IntoIter = IntoIter;

    fn into_iter(self) -> IntoIter {
        IntoIter {
            next: 0,
            end: self.len,
            entries: self.entries.into_iter().peekable(),
        }
    }
}

/// Iterator over the statistics of every column of a [`ColumnStatisticsMap`].
///
/// Returned by [`ColumnStatisticsMap::iter`].
#[derive(Clone)]
pub struct Iter<'a> {
    next: usize,
    end: usize,
    /// The stored entries with index at or above `next`.
    entries: &'a [(usize, ColumnStatistics)],
}

impl<'a> Iterator for Iter<'a> {
    type Item = &'a ColumnStatistics;

    fn next(&mut self) -> Option<&'a ColumnStatistics> {
        if self.next >= self.end {
            return None;
        }
        let i = self.next;
        self.next += 1;
        match self.entries.split_first() {
            Some(((j, c), rest)) if *j == i => {
                self.entries = rest;
                Some(c)
            }
            _ => Some(&UNKNOWN),
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let n = self.end - self.next;
        (n, Some(n))
    }
}

impl DoubleEndedIterator for Iter<'_> {
    fn next_back(&mut self) -> Option<Self::Item> {
        if self.next >= self.end {
            return None;
        }
        self.end -= 1;
        match self.entries.split_last() {
            Some(((j, c), rest)) if *j == self.end => {
                self.entries = rest;
                Some(c)
            }
            _ => Some(&UNKNOWN),
        }
    }
}

impl ExactSizeIterator for Iter<'_> {}

/// Owning iterator over the statistics of every column of a
/// [`ColumnStatisticsMap`].
pub struct IntoIter {
    next: usize,
    end: usize,
    entries: std::iter::Peekable<std::vec::IntoIter<(usize, ColumnStatistics)>>,
}

impl Iterator for IntoIter {
    type Item = ColumnStatistics;

    fn next(&mut self) -> Option<ColumnStatistics> {
        if self.next >= self.end {
            return None;
        }
        let i = self.next;
        self.next += 1;
        Some(match self.entries.next_if(|(j, _)| *j == i) {
            Some((_, c)) => c,
            None => ColumnStatistics::new_unknown(),
        })
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let n = self.end - self.next;
        (n, Some(n))
    }
}

impl ExactSizeIterator for IntoIter {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ScalarValue;

    fn col(n: usize) -> ColumnStatistics {
        ColumnStatistics::new_unknown()
            .with_null_count(Precision::Exact(n))
            .with_min_value(Precision::Exact(ScalarValue::Int64(Some(n as i64))))
    }

    fn unknown() -> ColumnStatistics {
        ColumnStatistics::new_unknown()
    }

    /// Map of 6 columns with stored entries at 1 and 4.
    fn sparse() -> ColumnStatisticsMap {
        ColumnStatisticsMap::from_entries(6, [(4, col(4)), (1, col(1))])
    }

    #[test]
    fn collect_skips_unknown_columns() {
        let m: ColumnStatisticsMap = vec![unknown(), col(1), unknown()].into();
        assert_eq!(m.len(), 3);
        assert_eq!(
            m.iter_known()
                .map(|(i, c)| (i, c.clone()))
                .collect::<Vec<_>>(),
            vec![(1, col(1))]
        );
    }

    #[test]
    fn new_unknown_reads_unknown() {
        let m = ColumnStatisticsMap::new_unknown(3);
        assert_eq!(m.len(), 3);
        assert_eq!(m.iter_known().count(), 0);
        assert_eq!(m.to_vec(), vec![unknown(); 3]);
        assert_eq!(m.get(3), None);
    }

    #[test]
    fn from_entries_sorts_and_last_wins() {
        let m =
            ColumnStatisticsMap::from_entries(3, [(2, col(1)), (0, col(0)), (2, col(2))]);
        assert_eq!(m.to_vec(), vec![col(0), unknown(), col(2)]);
    }

    #[test]
    #[should_panic(expected = "out of bounds")]
    fn from_entries_out_of_bounds() {
        ColumnStatisticsMap::from_entries(2, [(2, col(0))]);
    }

    #[test]
    fn iter_both_ends() {
        let m = sparse();
        let expected = vec![unknown(), col(1), unknown(), unknown(), col(4), unknown()];
        assert_eq!(m.iter().cloned().collect::<Vec<_>>(), expected);
        let mut rev = expected.clone();
        rev.reverse();
        assert_eq!(m.iter().rev().cloned().collect::<Vec<_>>(), rev);
        assert_eq!(m.iter().len(), 6);
        assert_eq!(m.clone().into_iter().collect::<Vec<_>>(), expected);
        let mut it = m.iter();
        assert_eq!(it.next(), Some(&unknown()));
        assert_eq!(it.next_back(), Some(&unknown()));
        assert_eq!(it.next_back(), Some(&col(4)));
        assert_eq!(it.len(), 3);
    }

    #[test]
    fn get_set_index() {
        let mut m = sparse();
        assert_eq!(m[1], col(1));
        assert_eq!(m[2], unknown());
        m.set(2, col(9));
        m.set(1, col(8));
        assert_eq!(
            m.iter_known()
                .map(|(i, c)| (i, c.clone()))
                .collect::<Vec<_>>(),
            vec![(1, col(8)), (2, col(9)), (4, col(4))]
        );
        m.get_mut(5).unwrap().null_count = Precision::Exact(7);
        assert_eq!(m[5].null_count, Precision::Exact(7));
        assert!(m.get_mut(6).is_none());
    }

    #[test]
    fn push_pop_truncate_append() {
        let mut m = sparse();
        m.push(unknown());
        m.push(col(7));
        assert_eq!(m.len(), 8);
        assert_eq!(m.iter_known().count(), 3);
        assert_eq!(m.pop(), Some(col(7)));
        assert_eq!(m.pop(), Some(unknown()));
        m.truncate(2);
        assert_eq!(m.to_vec(), vec![unknown(), col(1)]);
        m.truncate(5);
        assert_eq!(m.len(), 2);
        m.append(ColumnStatisticsMap::from_entries(2, [(1, col(3))]));
        assert_eq!(m.to_vec(), vec![unknown(), col(1), unknown(), col(3)]);
        let mut e = ColumnStatisticsMap::default();
        assert_eq!(e.pop(), None);
    }

    #[test]
    fn iter_known_mut_visits_stored_columns() {
        let mut m = sparse();
        m.get_mut(2);
        for (i, c) in m.iter_known_mut() {
            c.distinct_count = Precision::Exact(i);
        }
        assert_eq!(
            m.iter_known()
                .map(|(i, c)| (i, c.distinct_count))
                .collect::<Vec<_>>(),
            vec![
                (1, Precision::Exact(1)),
                (2, Precision::Exact(2)),
                (4, Precision::Exact(4))
            ]
        );
    }

    #[test]
    fn iter_mut_fills_every_column() {
        let mut m = sparse();
        for c in m.iter_mut() {
            c.distinct_count = Precision::Exact(1);
        }
        assert_eq!(m.iter_known().count(), 6);
        assert_eq!(m[3].distinct_count, Precision::Exact(1));
        assert_eq!(m[4].null_count, Precision::Exact(4));
    }

    #[test]
    fn project_reorders_and_repeats() {
        let m = sparse().project(&[4, 0, 1, 4, 5]);
        assert_eq!(
            m.to_vec(),
            vec![col(4), unknown(), col(1), col(4), unknown()]
        );
        assert_eq!(m.iter_known().count(), 3);
        assert_eq!(sparse().project(&[]).len(), 0);
    }

    #[test]
    #[should_panic(expected = "out of bounds")]
    fn project_out_of_bounds() {
        sparse().project(&[6]);
    }

    #[test]
    fn merge_keeps_columns_known_on_both_sides() {
        let mut a =
            ColumnStatisticsMap::from_entries(5, [(0, col(1)), (2, col(2)), (4, col(4))]);
        let b =
            ColumnStatisticsMap::from_entries(5, [(1, col(1)), (2, col(5)), (4, col(6))]);
        a.merge_known_with(&b, |l, r| l.null_count = l.null_count.add(&r.null_count));
        assert_eq!(
            a.iter_known()
                .map(|(i, c)| (i, c.null_count))
                .collect::<Vec<_>>(),
            vec![(2, Precision::Exact(7)), (4, Precision::Exact(10))]
        );
    }

    #[test]
    fn eq_ignores_stored_unknown_entries() {
        let mut dense = ColumnStatisticsMap::from_entries(2, [(1, col(1))]);
        dense.get_mut(0);
        assert_eq!(dense.iter_known().len(), 2);
        let sparse = ColumnStatisticsMap::from_entries(2, [(1, col(1))]);
        assert_eq!(dense, sparse);
        assert_ne!(sparse, ColumnStatisticsMap::from_entries(3, [(1, col(1))]));
        assert_eq!(
            format!("{dense:?}"),
            format!("{:?}", vec![unknown(), col(1)])
        );
    }
}
