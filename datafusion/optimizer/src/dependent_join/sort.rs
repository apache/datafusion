// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! [`MoveSubqueriesOutOfSort`] moves the subqueries of a `Sort` into a
//! projection below it, where [`DecorrelateDependentJoins`] replaces them.
//!
//! [`DecorrelateDependentJoins`]: super::DecorrelateDependentJoins

use std::sync::Arc;

use datafusion_common::config::{ConfigOptions, DependentJoinDecorrelation};
use datafusion_common::tree_node::{
    Transformed, TransformedResult, TreeNode, TreeNodeRecursion,
};
use datafusion_common::{Column, Result};
use datafusion_expr::expr::{Exists, InSubquery};
use datafusion_expr::logical_plan::Sort;
use datafusion_expr::{Expr, LogicalPlan, LogicalPlanBuilder, Projection, col};

use super::from_subqueries::{ScalarSubqueries, has_supported_subquery};
use super::{Names, free_outer_references};
use crate::analyzer::AnalyzerRule;

/// Moves each sort expression that holds a subquery of a `Sort` into a new
/// column of a projection below the `Sort`, and drops that column again in a
/// projection above it.
///
/// The analyzer's checks reject a correlated scalar subquery in a `Sort`, and
/// any `EXISTS`, `IN` or set comparison subquery. They run before the
/// optimizer, so this has to be an analyzer rule. It does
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
        let scalar = ScalarSubqueries::from_options(config);
        plan.transform_up_with_subqueries(|plan| match plan {
            LogicalPlan::Sort(sort)
                if sort
                    .expr
                    .iter()
                    .any(|sort| has_supported_subquery(&sort.expr, scalar)) =>
            {
                move_subqueries(sort, &names, scalar).map(Transformed::yes)
            }
            other => Ok(Transformed::no(other)),
        })
        .data()
    }

    fn name(&self) -> &str {
        "move_subqueries_out_of_sort"
    }
}

/// Moves the sort expressions of `sort` that hold a subquery into a
/// projection below it.
///
/// A subquery can read a column of the `FROM` clause that the select list
/// leaves out, and the SQL planner doesn't add such a column to the projection
/// below the `Sort`. If the input of the `Sort` is such a projection, and its
/// own input has the column, the moved expressions go into that projection
/// instead. A column that neither has belongs to an enclosing query.
fn move_subqueries(
    sort: Sort,
    names: &Names,
    scalar: ScalarSubqueries,
) -> Result<LogicalPlan> {
    let mut read = vec![];
    for sort_expr in &sort.expr {
        if has_supported_subquery(&sort_expr.expr, scalar) {
            collect_read_columns(&sort_expr.expr, &mut read)?;
        }
    }
    let into_projection = match sort.input.as_ref() {
        LogicalPlan::Projection(projection) => {
            let output = &projection.schema;
            let input = projection.input.schema();
            let reads_left_out_column = read
                .iter()
                .any(|column| !output.has_column(column) && input.has_column(column));
            // A column the projection returns must be the same column there.
            let returns_input_columns = read.iter().all(|column| {
                !output.has_column(column)
                    || projection.expr.contains(&Expr::Column(column.clone()))
            });
            reads_left_out_column && returns_input_columns
        }
        _ => false,
    };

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
            if !has_supported_subquery(&sort.expr, scalar) {
                return sort;
            }
            let name = names.next("sort");
            moved.push(sort.expr.clone().alias(&name));
            sort.with_expr(col(name))
        })
        .collect::<Vec<_>>();
    let below = match Arc::unwrap_or_clone(input) {
        LogicalPlan::Projection(projection) if into_projection => {
            let Projection {
                expr: projected,
                input,
                ..
            } = projection;
            LogicalPlanBuilder::from(Arc::unwrap_or_clone(input))
                .project(projected.into_iter().chain(moved))?
        }
        input => LogicalPlanBuilder::from(input)
            .project(columns.iter().cloned().chain(moved))?,
    };
    below
        .sort_with_limit(expr, fetch)?
        .project(columns)?
        .build()
}

/// Adds the columns that `expr` reads to `read`: its own columns, and the
/// outer references of its subqueries that the subqueries don't bind
/// themselves.
fn collect_read_columns(expr: &Expr, read: &mut Vec<Column>) -> Result<()> {
    read.extend(expr.column_refs().into_iter().cloned());
    expr.apply(|expr| {
        match expr {
            Expr::ScalarSubquery(subquery)
            | Expr::Exists(Exists { subquery, .. })
            | Expr::InSubquery(InSubquery { subquery, .. }) => {
                read.extend(free_outer_references(&subquery.subquery)?);
            }
            _ => {}
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(())
}
