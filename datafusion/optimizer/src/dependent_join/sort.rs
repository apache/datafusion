// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! [`MoveSubqueriesOutOfSort`] moves the subqueries of a `Sort` into a
//! projection below it, where [`DecorrelateDependentJoins`] replaces them.
//!
//! [`DecorrelateDependentJoins`]: super::DecorrelateDependentJoins

use std::sync::Arc;

use datafusion_common::Result;
use datafusion_common::config::{ConfigOptions, DependentJoinDecorrelation};
use datafusion_common::tree_node::{Transformed, TransformedResult};
use datafusion_expr::logical_plan::Sort;
use datafusion_expr::{Expr, LogicalPlan, LogicalPlanBuilder, col};

use super::Names;
use super::from_subqueries::has_supported_subquery;
use crate::analyzer::AnalyzerRule;

/// Moves each sort expression that holds a subquery of a `Sort` into a new
/// column of a projection below the `Sort`, and drops that column again in a
/// projection above it.
///
/// The analyzer's checks reject a correlated scalar subquery in a `Sort`, and
/// they run before the optimizer, so this has to be an analyzer rule. It does
/// nothing when `dependent_join_decorrelation` is off, so that `main`'s plans
/// and errors stay as they are.
#[derive(Debug, Default)]
pub(crate) struct MoveSubqueriesOutOfSort;

impl MoveSubqueriesOutOfSort {
    pub(crate) fn new() -> Self {
        Self
    }
}

impl AnalyzerRule for MoveSubqueriesOutOfSort {
    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        if config.optimizer.dependent_join_decorrelation
            == DependentJoinDecorrelation::Off
        {
            return Ok(plan);
        }
        let names = Names::for_plan(&plan)?;
        plan.transform_up_with_subqueries(|plan| match plan {
            LogicalPlan::Sort(sort)
                if sort
                    .expr
                    .iter()
                    .any(|sort| has_supported_subquery(&sort.expr)) =>
            {
                move_subqueries(sort, &names).map(Transformed::yes)
            }
            other => Ok(Transformed::no(other)),
        })
        .data()
    }

    fn name(&self) -> &str {
        "move_subqueries_out_of_sort"
    }
}

fn move_subqueries(sort: Sort, names: &Names) -> Result<LogicalPlan> {
    let Sort { expr, input, fetch } = sort;
    let columns: Vec<Expr> = input
        .schema()
        .columns()
        .into_iter()
        .map(Expr::Column)
        .collect();
    let mut moved = vec![];
    let expr = expr
        .into_iter()
        .map(|sort| {
            if !has_supported_subquery(&sort.expr) {
                return sort;
            }
            let name = names.next("sort");
            moved.push(sort.expr.clone().alias(&name));
            sort.with_expr(col(name))
        })
        .collect::<Vec<_>>();
    LogicalPlanBuilder::from(Arc::unwrap_or_clone(input))
        .project(columns.iter().cloned().chain(moved))?
        .sort_with_limit(expr, fetch)?
        .project(columns)?
        .build()
}
