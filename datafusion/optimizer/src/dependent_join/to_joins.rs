// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Replaces dependent joins with ordinary joins.

use std::sync::Arc;

use datafusion_common::Result;
use datafusion_common::alias::AliasGenerator;
use datafusion_expr::{JoinType, LogicalPlanBuilder, lit};

use super::Removal;
use super::node::{DependentJoin, DependentJoinKind};

/// Replaces a dependent join whose right input reads no binding with an
/// ordinary join.
pub(super) fn remove_dependent_join(
    join: &DependentJoin,
    alias_generator: &AliasGenerator,
) -> Result<Removal> {
    if !join.bindings.is_empty() {
        let bindings = join
            .bindings
            .iter()
            .map(|c| c.flat_name())
            .collect::<Vec<_>>()
            .join(", ");
        return Ok(Removal::Declined(format!(
            "the {} subquery `{}` reads the bindings [{bindings}], and removal stopped at its root",
            join.kind,
            join.right.display()
        )));
    }
    let join_type = match join.kind {
        DependentJoinKind::Semi => JoinType::LeftSemi,
        DependentJoinKind::Anti => JoinType::LeftAnti,
        kind @ (DependentJoinKind::Inner
        | DependentJoinKind::Left
        | DependentJoinKind::Mark
        | DependentJoinKind::Single) => {
            return Ok(Removal::Declined(format!(
                "dependent joins of kind {kind} are not supported"
            )));
        }
    };

    // The alias keeps the columns of the right input apart from those of the
    // left input when both read the same table.
    let right = LogicalPlanBuilder::from(Arc::unwrap_or_clone(Arc::clone(&join.right)))
        .alias(alias_generator.next("__correlated_sq"))?
        .build()?;
    // The builder refuses a semi or anti join without a condition, so the
    // condition is `true`, as in `DecorrelatePredicateSubquery`.
    let plan = LogicalPlanBuilder::from(Arc::unwrap_or_clone(Arc::clone(&join.left)))
        .join_on(right, join_type, [lit(true)])?
        .build()?;
    Ok(Removal::Removed(plan))
}
