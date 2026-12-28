// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! The limit on expression growth when a filter moves below a projection.

use std::collections::{HashMap, HashSet};
use std::hash::Hash;

/// Maximum number of extra expression nodes that a filter may add when it moves
/// below a projection. The value matches the default of Apache Calcite.
#[doc(hidden)]
pub const MAX_PROJECTION_INLINING_BLOAT: usize = 100;

/// Decides which predicates must stay above a projection because inlining the
/// projected expressions would copy them too many times.
///
/// The logical `PushDownFilter` rule and the physical
/// `ProjectionExec::gather_filters_for_pushdown` both call this function. If
/// they used different rules, the physical optimizer could push down a filter
/// that the logical optimizer kept above.
///
/// `references[i]` maps each projected column that predicate `i` uses to the
/// number of uses. `kept_columns` holds the columns that predicates which cannot
/// move for another reason use. `node_count` returns the size of the projected
/// expression.
///
/// A column with `k` uses and an expression of `s` nodes adds
/// `(k - 1) * (s - 1)` nodes. The first use is free, because one evaluation is
/// always necessary. So a filter that uses a large expression one time still
/// reaches the scan. For a column in `kept_columns` the projection already does
/// that evaluation, and every use counts.
///
/// A predicate stays above if one of these is over the limit:
///
/// - the nodes that the predicate adds, summed over its columns
/// - the nodes that all predicates together add for one of its columns
///
/// The second check is per column, so the result is stable. All predicates that
/// use an over-limit column stay, and the next optimizer pass finds the same
/// count again.
#[doc(hidden)]
pub fn exceeds_projection_inlining_bloat<C: Copy + Eq + Hash>(
    references: &[HashMap<C, usize>],
    kept_columns: &HashSet<C>,
    node_count: impl Fn(C) -> usize,
) -> Vec<bool> {
    let mut totals = HashMap::<C, usize>::new();
    for (&column, &uses) in references.iter().flatten() {
        *totals.entry(column).or_default() += uses;
    }
    let extra_nodes: HashMap<C, usize> = totals
        .keys()
        .map(|&column| (column, node_count(column).saturating_sub(1)))
        .collect();
    let bloat = |column: C, uses: usize| {
        let free = usize::from(!kept_columns.contains(&column));
        uses.saturating_sub(free)
            .saturating_mul(extra_nodes[&column])
    };

    references
        .iter()
        .map(|uses_by_column| {
            let own = uses_by_column.iter().fold(0usize, |sum, (&column, &uses)| {
                sum.saturating_add(bloat(column, uses))
            });
            own > MAX_PROJECTION_INLINING_BLOAT
                || uses_by_column.keys().any(|&column| {
                    bloat(column, totals[&column]) > MAX_PROJECTION_INLINING_BLOAT
                })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Columns are 0, 1, ... and `sizes[column]` is the size of the expression.
    fn check(
        predicates: &[&[(usize, usize)]],
        kept: &[usize],
        sizes: &[usize],
    ) -> Vec<bool> {
        let references: Vec<HashMap<usize, usize>> = predicates
            .iter()
            .map(|uses| uses.iter().copied().collect())
            .collect();
        let kept = kept.iter().copied().collect();
        exceeds_projection_inlining_bloat(&references, &kept, |column| sizes[column])
    }

    #[test]
    fn first_use_is_free() {
        assert_eq!(check(&[&[(0, 1)]], &[], &[1000]), [false]);
        assert_eq!(check(&[&[(0, 2)]], &[], &[1000]), [true]);
        assert_eq!(check(&[&[(0, 1)]], &[0], &[1000]), [true]);
    }

    #[test]
    fn limit_is_inclusive() {
        // (51 - 1) * (3 - 1) = 100
        assert_eq!(check(&[&[(0, 51)]], &[], &[3]), [false]);
        assert_eq!(check(&[&[(0, 52)]], &[], &[3]), [true]);
    }

    #[test]
    fn plain_columns_never_count() {
        assert_eq!(check(&[&[(0, 1_000_000)]], &[0], &[1]), [false]);
    }

    #[test]
    fn uses_add_up_across_predicates_per_column() {
        // Column 0 is over the limit through many small predicates. Column 1 is
        // not, so the predicate that uses only column 1 can still move.
        let mut predicates: Vec<&[(usize, usize)]> = vec![&[(0, 1)]; 60];
        predicates.push(&[(1, 1)]);
        let mut expected = vec![true; 60];
        expected.push(false);
        assert_eq!(check(&predicates, &[], &[3, 3]), expected);
    }

    #[test]
    fn columns_add_up_within_one_predicate() {
        // Each column adds 60 nodes. Together they are over the limit.
        assert_eq!(check(&[&[(0, 31), (1, 31)]], &[], &[3, 3]), [true]);
        assert_eq!(
            check(&[&[(0, 31)], &[(1, 31)]], &[], &[3, 3]),
            [false, false]
        );
    }
}
