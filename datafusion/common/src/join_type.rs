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

/// Determines which rows and fields a join returns.
///
/// # Output Schema
///
/// Each variant describes which fields the join returns and their nullability.
/// Fields from each input retain their order and field-level metadata. When
/// both inputs contribute fields, the left fields come first and the join
/// retains both copies of each `USING` key. An unqualified `SELECT *` includes
/// each such key only once.
///
/// The output schema includes schema-level metadata from both inputs, even
/// when only one input contributes fields. If a key appears in both schemas,
/// the right input's value takes precedence for [`Right`](Self::Right),
/// [`RightSemi`](Self::RightSemi), [`RightAnti`](Self::RightAnti), and
/// [`RightMark`](Self::RightMark). The left input's value takes precedence
/// for all other joins, including inner and cross joins.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Hash)]
pub enum JoinType {
    /// An inner join returns each pair of rows that satisfies the join condition.
    /// A cross join is an inner join with no condition, so every pair matches.
    ///
    /// The output schema contains all left fields followed by all right fields,
    /// with their original nullability.
    Inner,
    /// A left outer join returns all matching pairs and every unmatched left
    /// row padded with NULLs on the right.
    ///
    /// The output schema contains all left fields unchanged, followed by all
    /// right fields made nullable.
    Left,
    /// A right outer join returns all matching pairs and every unmatched right
    /// row padded with NULLs on the left.
    ///
    /// The output schema contains all left fields made nullable, followed by
    /// all right fields unchanged.
    Right,
    /// A full outer join returns all matching pairs and every unmatched row
    /// from either input, padded with NULLs on the missing side.
    ///
    /// The output schema contains all left fields followed by all right fields.
    /// All fields are nullable.
    Full,
    /// A left semi join returns each left row that has at least one match on the right.
    ///
    /// The output schema contains only the left fields, unchanged.
    LeftSemi,
    /// A right semi join returns each right row that has at least one match on the left.
    ///
    /// The output schema contains only the right fields, unchanged.
    RightSemi,
    /// A left anti join returns left rows that have no match on the right.
    ///
    /// The output schema contains only the left fields, unchanged.
    LeftAnti,
    /// A right anti join returns right rows that have no match on the left.
    ///
    /// The output schema contains only the right fields, unchanged.
    RightAnti,
    /// A left mark join returns one row for each left row.
    ///
    /// The output schema contains all left fields unchanged, followed by a
    /// nullable Boolean field named `mark`.
    ///
    /// Normally, `mark` is TRUE if at least one right row matches and FALSE
    /// otherwise. DataFusion uses this join to decorrelate `EXISTS` subqueries
    /// in disjunctive predicates. See [1] for details.
    ///
    /// For scalar `NOT IN`, DataFusion can plan a null-aware hash mark join
    /// where `mark` is TRUE for a match, NULL for SQL UNKNOWN, and FALSE
    /// otherwise. Row-valued multi-column `NOT IN` and non-hash residual predicate
    /// null-aware mark semantics are not implemented.
    ///
    /// [1]: http://btw2017.informatik.uni-stuttgart.de/slidesandpapers/F1-10-37/paper_web.pdf
    LeftMark,
    /// A right mark join returns one row for each right row.
    ///
    /// The output schema contains all right fields unchanged, followed by a
    /// nullable Boolean field named `mark`. It is TRUE if at least one left
    /// row matches and FALSE otherwise.
    RightMark,
}

impl JoinType {
    pub fn is_outer(self) -> bool {
        self == JoinType::Left || self == JoinType::Right || self == JoinType::Full
    }

    /// Returns the `JoinType` if the (2) inputs were swapped
    ///
    /// Panics if [`Self::supports_swap`] returns false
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
            JoinType::Left => (false, true),
            JoinType::Right => (true, false),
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
