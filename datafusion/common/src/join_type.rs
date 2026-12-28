// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Defines the [`JoinType`], [`JoinConstraint`] and [`JoinSide`] types.

use std::{
    fmt::{self, Display, Formatter},
    str::FromStr,
};

use crate::error::_not_impl_err;
use crate::{DataFusionError, Result};

/// Defines the semantics of a join: the rows and schema returned.
///
/// # Output Schema
///
/// Fields from each input retain their order and field-level metadata. When
/// both inputs contribute fields, the left fields come first and the join
/// retains both copies of each `USING` key. An unqualified `SELECT *` includes
/// each such key only once.
///
/// The output schema includes schema-level metadata from both inputs, even when
/// only one input contributes fields. If a key appears in both schemas, the
/// left input's value takes precedence except for when the right input's value
/// takes precedence: [`Right`](Self::Right), [`RightSemi`](Self::RightSemi),
/// [`RightAnti`](Self::RightAnti), [`RightMark`](Self::RightMark), and
/// [`RightSingle`](Self::RightSingle)
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Hash)]
pub enum JoinType {
    /// Inner Join - Returns only rows where there is a matching value in both tables based on the join condition.
    /// For example, if joining table A and B on A.id = B.id, only rows where A.id equals B.id will be included.
    /// All columns from both tables are returned for the matching rows. Non-matching rows are excluded entirely.
    ///
    /// Note a cross join is an inner join with no condition, so every pair matches.
    ///
    /// Output schema: all left fields followed by all right fields, with their
    /// original nullability.
    Inner,
    /// Left Join - Returns all rows from the left table and matching rows from the right table.
    /// If no match, NULL values are returned for columns from the right table.
    ///
    /// Output schema: all left fields unchanged, followed by all right fields
    /// made nullable.
    Left,
    /// Right Join - Returns all rows from the right table and matching rows from the left table.
    /// If no match, NULL values are returned for columns from the left table.
    ///
    /// Output schema: all left fields made nullable, followed by all right
    /// fields unchanged.
    Right,
    /// Full Join (also called Full Outer Join) - Returns all rows from both tables, matching rows where possible.
    /// When a row from either table has no match in the other table, the missing columns are filled with NULL values.
    /// For example, if table A has row X with no match in table B, the result will contain row X with NULL values for all of table B's columns.
    /// This join type preserves all records from both tables, making it useful when you need to see all data regardless of matches.
    ///
    /// Output schema: all left fields followed by all right fields, all
    /// nullable.
    Full,
    /// Left Semi Join - Returns rows from the left table that have matching rows in the right table.
    /// Only columns from the left table are returned.
    ///
    /// Output schema: only the left fields, unchanged.
    LeftSemi,
    /// Right Semi Join - Returns rows from the right table that have matching rows in the left table.
    /// Only columns from the right table are returned.
    ///
    /// Output schema: only the right fields, unchanged.
    RightSemi,
    /// Left Anti Join - Returns rows from the left table that do not have a matching row in the right table.
    ///
    /// Output schema: only the left fields, unchanged.
    LeftAnti,
    /// Right Anti Join - Returns rows from the right table that do not have a matching row in the left table.
    ///
    /// Output schema: only the right fields, unchanged.
    RightAnti,
    /// Left Mark join
    ///
    /// Returns one record for each record from the left input. The output contains an additional
    /// column "mark" which is true if there is at least one match in the right input where the
    /// join condition evaluates to true. Otherwise, the mark column is false. For more details see
    /// [1]. This join type is used to decorrelate EXISTS subqueries used inside disjunctive
    /// predicates.
    ///
    /// For scalar `NOT IN`, DataFusion can plan a null-aware hash mark join where the
    /// mark column is nullable: TRUE for a match, NULL for SQL UNKNOWN, and FALSE
    /// otherwise. Row-valued multi-column `NOT IN` and non-hash residual predicate
    /// null-aware mark semantics are not implemented.
    ///
    /// Output schema: all left fields unchanged, followed by a nullable Boolean
    /// field named `mark`.
    ///
    /// [1]: http://btw2017.informatik.uni-stuttgart.de/slidesandpapers/F1-10-37/paper_web.pdf
    LeftMark,
    /// Right Mark Join
    ///
    /// Same logic as the LeftMark Join above, however it returns a record for each record from the
    /// right input.
    ///
    /// Output schema: all right fields unchanged, followed by a
    /// nullable Boolean field named `mark`.
    RightMark,
    /// Returns one row for each left row. If no right row satisfies the full
    /// join condition, the right fields are NULL. If more than one right row
    /// matches, the join returns an error (even if the matches are identical).
    ///
    /// Note this join type is used to rewrite scalar subqueries into joins.
    ///
    /// Output fields have the same order and nullability as for [`Self::Left`].
    /// Unique keys from the left input remain unique.
    LeftSingle,
    /// Returns one row for each right row. If no left row satisfies the full
    /// join condition, the left fields are NULL. If more than one left row
    /// matches, the join returns an error (even if the matches are identical).
    ///
    /// Note this join type is used to rewrite scalar subqueries into joins.
    ///
    /// Output fields have the same order and nullability as for [`Self::Right`].
    /// Unique keys from the right input remain unique.
    RightSingle,
}

impl JoinType {
    /// Returns true if the join pads unmatched rows with NULLs.
    pub fn is_outer(self) -> bool {
        self == JoinType::Left
            || self == JoinType::Right
            || self == JoinType::Full
            || self == JoinType::LeftSingle
            || self == JoinType::RightSingle
    }

    /// Returns the `JoinType` if the (2) inputs were swapped
    pub fn swap(&self) -> JoinType {
        match self {
            JoinType::Inner => JoinType::Inner,
            JoinType::Full => JoinType::Full,
            JoinType::Left => JoinType::Right,
            JoinType::Right => JoinType::Left,
            JoinType::LeftSemi => JoinType::RightSemi,
            JoinType::RightSemi => JoinType::LeftSemi,
            JoinType::LeftAnti => JoinType::RightAnti,
            JoinType::RightAnti => JoinType::LeftAnti,
            JoinType::LeftMark => JoinType::RightMark,
            JoinType::RightMark => JoinType::LeftMark,
            JoinType::LeftSingle => JoinType::RightSingle,
            JoinType::RightSingle => JoinType::LeftSingle,
        }
    }

    /// Whether each side of the join is preserved for filters applied after the
    /// join (`WHERE` clause).
    ///
    /// It is only correct to push these filters below a join for preserved
    /// inputs.
    ///
    /// # Difference from [`Self::on_lr_is_preserved`]
    ///
    /// That method is for filters in the `ON` clause. The same filter can be safe
    /// to push down from a `WHERE` but not from an `ON`:
    ///
    /// ```sql
    /// -- Only returns EU customers, so customers can be filtered before the join
    /// SELECT * FROM customers c LEFT JOIN orders o ON o.cid = c.id
    /// WHERE c.region = 'EU'
    ///
    /// -- Returns every customer, with NULLs for the ones outside the EU, so
    /// -- customers cannot be filtered before the join
    /// SELECT * FROM customers c LEFT JOIN orders o ON o.cid = c.id AND c.region = 'EU'
    /// ```
    ///
    /// So for a left join this method returns `(true, false)`, and
    /// [`Self::on_lr_is_preserved`] returns `(false, true)`.
    ///
    /// # "Preserved" input definition
    ///
    /// A join side is preserved if the join returns all or a subset of the rows
    /// from that side, such that each output row directly maps to an input row.
    /// If a side is not preserved, the join can produce extra null rows that
    /// don't map to any input row.
    ///
    /// # Return Value
    ///
    /// A tuple of booleans - (left_preserved, right_preserved).
    ///
    /// # Public Only for Internal Use:
    ///
    /// This is not a public API and is for internal use only; see [API policy] for details.
    ///
    /// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
    #[doc(hidden)]
    pub fn lr_is_preserved(&self) -> (bool, bool) {
        match self {
            JoinType::Inner => (true, true),
            JoinType::Left => (true, false),
            JoinType::Right => (false, true),
            JoinType::Full => (false, false),
            // No columns from the right side of the join can be referenced in output
            // predicates for semi/anti joins. The right side must stay `false`:
            // `PullUpCorrelatedExpr` uses it to refuse to pull a correlated filter
            // out of a side that the join does not output.
            JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark => (true, false),
            // No columns from the left side of the join can be referenced in output
            // predicates for semi/anti joins. The left side must stay `false`:
            // `PullUpCorrelatedExpr` uses it to refuse to pull a correlated filter
            // out of a side that the join does not output.
            JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark => {
                (false, true)
            }
            // Pushing filters into the outer side would be correct, but it must
            // stay `false`: `PullUpCorrelatedExpr` uses it to pull correlated
            // filters above the join. The join would then see rows those filters
            // used to remove, and a second match for one of them would fail a
            // query that should succeed.
            JoinType::LeftSingle | JoinType::RightSingle => (false, false),
        }
    }

    /// Whether each side of the join is preserved for ON-clause filter pushdown.
    ///
    /// It is only correct to push ON-clause filters below a join for preserved
    /// inputs.
    ///
    /// # "Preserved" input definition
    ///
    /// A join side is preserved if the join returns all or a subset of the rows
    /// from that side, such that each output row directly maps to an input row.
    /// If a side is not preserved, the join can produce extra null rows that
    /// don't map to any input row.
    ///
    /// # Return Value
    ///
    /// A tuple of booleans - (left_preserved, right_preserved).
    pub fn on_lr_is_preserved(&self) -> (bool, bool) {
        match self {
            JoinType::Inner => (true, true),
            JoinType::Left | JoinType::LeftSingle => (false, true),
            JoinType::Right | JoinType::RightSingle => (true, false),
            JoinType::Full => (false, false),
            JoinType::LeftSemi | JoinType::RightSemi => (true, true),
            JoinType::LeftAnti => (false, true),
            JoinType::RightAnti => (true, false),
            JoinType::LeftMark => (false, true),
            JoinType::RightMark => (true, false),
        }
    }

    /// Does the join type support swapping inputs?
    pub fn supports_swap(&self) -> bool {
        matches!(
            self,
            JoinType::Inner
                | JoinType::Left
                | JoinType::Right
                | JoinType::Full
                | JoinType::LeftSemi
                | JoinType::RightSemi
                | JoinType::LeftAnti
                | JoinType::RightAnti
                | JoinType::LeftMark
                | JoinType::RightMark
        )
    }

    /// Returns true when an empty build side necessarily produces an empty
    /// result for this join type.
    pub fn empty_build_side_produces_empty_result(self) -> bool {
        matches!(
            self,
            JoinType::Inner
                | JoinType::Left
                | JoinType::LeftSemi
                | JoinType::LeftAnti
                | JoinType::LeftMark
                | JoinType::RightSemi
        )
    }

    /// Returns true when an empty build-side map necessarily produces an empty
    /// result for this join type, even if the build side still contains rows.
    ///
    /// Every output row of these join types requires a matching build row, so
    /// when the map has no matchable keys the result is empty regardless of the
    /// probe side. Note this is a subset of
    /// [`Self::empty_build_side_produces_empty_result`]: an empty build side
    /// yields an empty map, but the map can also be empty when every build row
    /// has a NULL join key under [`NullEquality::NullEqualsNothing`].
    ///
    /// [`NullEquality::NullEqualsNothing`]: crate::NullEquality::NullEqualsNothing
    pub fn empty_map_produces_empty_result(self) -> bool {
        matches!(
            self,
            JoinType::Inner | JoinType::LeftSemi | JoinType::RightSemi
        )
    }
}

impl Display for JoinType {
    fn fmt(&self, f: &mut Formatter) -> fmt::Result {
        let join_type = match self {
            JoinType::Inner => "Inner",
            JoinType::Left => "Left",
            JoinType::Right => "Right",
            JoinType::Full => "Full",
            JoinType::LeftSemi => "LeftSemi",
            JoinType::RightSemi => "RightSemi",
            JoinType::LeftAnti => "LeftAnti",
            JoinType::RightAnti => "RightAnti",
            JoinType::LeftMark => "LeftMark",
            JoinType::RightMark => "RightMark",
            JoinType::LeftSingle => "LeftSingle",
            JoinType::RightSingle => "RightSingle",
        };
        write!(f, "{join_type}")
    }
}

impl FromStr for JoinType {
    type Err = DataFusionError;

    fn from_str(s: &str) -> Result<Self> {
        let s = s.to_uppercase();
        match s.as_str() {
            "INNER" => Ok(JoinType::Inner),
            "LEFT" => Ok(JoinType::Left),
            "RIGHT" => Ok(JoinType::Right),
            "FULL" => Ok(JoinType::Full),
            "LEFTSEMI" => Ok(JoinType::LeftSemi),
            "RIGHTSEMI" => Ok(JoinType::RightSemi),
            "LEFTANTI" => Ok(JoinType::LeftAnti),
            "RIGHTANTI" => Ok(JoinType::RightAnti),
            "LEFTMARK" => Ok(JoinType::LeftMark),
            "RIGHTMARK" => Ok(JoinType::RightMark),
            "LEFTSINGLE" => Ok(JoinType::LeftSingle),
            "RIGHTSINGLE" => Ok(JoinType::RightSingle),
            _ => _not_impl_err!("The join type {s} does not exist or is not implemented"),
        }
    }
}

/// Join constraint
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Hash)]
pub enum JoinConstraint {
    /// Join ON
    On,
    /// Join USING
    Using,
}

impl Display for JoinSide {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            JoinSide::Left => write!(f, "left"),
            JoinSide::Right => write!(f, "right"),
            JoinSide::None => write!(f, "none"),
        }
    }
}

/// Join side.
/// Stores the referred table side during calculations
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum JoinSide {
    /// Left side of the join
    Left,
    /// Right side of the join
    Right,
    /// Neither side of the join, used for Mark joins where the mark column does not belong to
    /// either side of the join
    None,
}

impl JoinSide {
    /// Inverse the join side
    pub fn negate(&self) -> Self {
        match self {
            JoinSide::Left => JoinSide::Right,
            JoinSide::Right => JoinSide::Left,
            JoinSide::None => JoinSide::None,
        }
    }
}
