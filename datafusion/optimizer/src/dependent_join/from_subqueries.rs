// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Replaces subqueries with dependent joins.

use std::sync::Arc;

use datafusion_common::tree_node::Transformed;
use datafusion_common::{Column, Result, internal_err};
use datafusion_expr::expr::Exists;
use datafusion_expr::utils::{conjunction, split_conjunction, split_conjunction_owned};
use datafusion_expr::{Expr, Filter, LogicalPlan};

use super::node::{DependentJoin, DependentJoinKind};

/// Replaces a `Filter` with `EXISTS` or `NOT EXISTS` conjuncts with a dependent
/// join of kind semi or anti for each of them, above a `Filter` with the other
/// conjuncts.
///
/// The other conjuncts go below the dependent joins, so that they filter the
/// left input. Each semi or anti join keeps or drops a row of its left input
/// on its own, so the order gives the same rows. A comma-separated `FROM` is
/// a cross join below the filter until `push_down_filter` turns it into
/// joins, and the left input must contain the join conditions for that.
pub(super) fn create_dependent_joins(
    plan: LogicalPlan,
) -> Result<Transformed<LogicalPlan>> {
    let LogicalPlan::Filter(filter) = plan else {
        return Ok(Transformed::no(plan));
    };
    let has_exists_conjunct = split_conjunction(&filter.predicate)
        .into_iter()
        .any(|expr| matches!(expr, Expr::Exists(_)));
    if !has_exists_conjunct {
        return Ok(Transformed::no(LogicalPlan::Filter(filter)));
    }

    let (exists, others): (Vec<_>, Vec<_>) = split_conjunction_owned(filter.predicate)
        .into_iter()
        .partition(|expr| matches!(expr, Expr::Exists(_)));
    let mut input = match conjunction(others) {
        Some(predicate) => LogicalPlan::Filter(Filter::try_new(predicate, filter.input)?),
        None => Arc::unwrap_or_clone(filter.input),
    };
    for expr in exists {
        let Expr::Exists(Exists { subquery, negated }) = expr else {
            return internal_err!("expected an EXISTS conjunct, got {expr}");
        };
        let kind = if negated {
            DependentJoinKind::Anti
        } else {
            DependentJoinKind::Semi
        };
        let bindings = subquery
            .outer_ref_columns
            .iter()
            .map(|expr| match expr {
                Expr::OuterReferenceColumn(_, column) => Ok(column.clone()),
                other => internal_err!("outer reference is not a column: {other}"),
            })
            .collect::<Result<Vec<Column>>>()?;
        input = DependentJoin::try_new(
            Arc::new(input),
            subquery.subquery,
            kind,
            bindings,
            None,
            None,
        )?
        .into_plan();
    }

    Ok(Transformed::yes(input))
}
