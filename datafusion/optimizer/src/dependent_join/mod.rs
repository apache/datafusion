// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! [`DecorrelateDependentJoins`] decorrelates subqueries through dependent
//! joins.
//!
//! The rule works in two phases: [`from_subqueries`] replaces subqueries with
//! dependent joins, and [`to_joins`] replaces the dependent joins with ordinary
//! joins.

mod from_subqueries;
mod node;
mod pull_up;
mod push_down;
mod sort;
mod to_joins;

use std::sync::Arc;

use datafusion_common::alias::AliasGenerator;
use datafusion_common::config::DependentJoinDecorrelation;
use datafusion_common::float_semantics::has_float_leaf;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, Result, internal_err};
use datafusion_expr::{Expr, LogicalPlan, MaterializedCtePlan};
use log::debug;

use crate::optimizer::ApplyOrder;
use crate::push_down_filter::lr_is_preserved;
use crate::{OptimizerConfig, OptimizerRule};

use from_subqueries::{ScalarSubqueries, create_dependent_joins};
use node::DependentJoin;
pub(crate) use sort::MoveSubqueriesOutOfSort;
use to_joins::remove_dependent_join;

/// Decorrelates subqueries by replacing each with a [`DependentJoin`], then
/// removing all dependent joins.
///
/// If any dependent join cannot be removed, the rule returns its input plan
/// unchanged.
///
/// The rule creates dependent joins for the `EXISTS` and `IN` subqueries and the
/// correlated scalar subqueries of filters, projections and aggregate functions,
/// and for correlated `LATERAL` joins. When
/// `enable_physical_uncorrelated_scalar_subquery` is off, it also creates them
/// for uncorrelated scalar subqueries.
#[derive(Default, Debug)]
pub(crate) struct DecorrelateDependentJoins {}

impl DecorrelateDependentJoins {
    pub(crate) fn new() -> Self {
        Self::default()
    }
}

impl OptimizerRule for DecorrelateDependentJoins {
    fn name(&self) -> &str {
        "decorrelate_dependent_joins"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        None
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        if config.options().optimizer.dependent_join_decorrelation
            == DependentJoinDecorrelation::Off
        {
            return Ok(Transformed::no(plan));
        }

        // Replace each supported subquery with a dependent join, the innermost
        // subqueries first, so that the right input of a dependent join already
        // holds the dependent joins of the subqueries nested in it.
        let names = Names::for_plan(&plan)?;
        let scalar = ScalarSubqueries::from_options(&config.options());
        let with_joins = plan.clone().transform_up_with_subqueries(|plan| {
            create_dependent_joins(plan, &names, scalar)
        })?;
        if !with_joins.transformed {
            return Ok(Transformed::no(plan));
        }

        // An outer reference resolves to the nearest enclosing query whose
        // input has its column. `push_down_filter` can move a filter that
        // holds a subquery below the `SubqueryAlias` that names that column,
        // and then no enclosing query has it.
        if let Some(column) = free_outer_references(&with_joins.data)?.first() {
            debug!(
                "decorrelate_dependent_joins left the plan unchanged: the outer reference {} is not a column of any enclosing query",
                column.flat_name()
            );
            return Ok(Transformed::no(plan));
        }

        // Remove the dependent joins from the top down, and stop at the first
        // one that cannot be removed. Removing a dependent join through D also
        // removes the dependent joins nested in its right input.
        let mut declined = None;
        let removed = with_joins.data.transform_down_with_subqueries(|plan| {
            let Some(join) = DependentJoin::from_plan(&plan) else {
                return Ok(Transformed::no(plan));
            };
            match remove_dependent_join(join, &names, config.function_registry())? {
                Removal::Removed(new_plan) => Ok(Transformed::yes(new_plan)),
                Removal::Declined(reason) => {
                    declined = Some(reason);
                    Ok(Transformed::new(plan, false, TreeNodeRecursion::Stop))
                }
            }
        })?;
        if let Some(reason) = declined {
            debug!("decorrelate_dependent_joins left the plan unchanged: {reason}");
            return Ok(Transformed::no(plan));
        }

        let mut remaining = None;
        removed.data.apply_with_subqueries(|plan| {
            if DependentJoin::from_plan(plan).is_some() {
                remaining = Some(plan.display().to_string());
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        if let Some(remaining) = remaining {
            return internal_err!(
                "decorrelate_dependent_joins returned a plan that contains a dependent join: {remaining}"
            );
        }
        Ok(Transformed::yes(removed.data))
    }
}

/// Returns the outer references in `plan` that nothing inside `plan` binds:
/// those that are not columns of the left input of a dependent join whose
/// right input contains them, or of the input of an operator whose subquery
/// expression contains them. The outer references in the condition and the
/// guard of a dependent join read an enclosing query, see [`DependentJoin`].
/// Each column appears once.
fn free_outer_references(plan: &LogicalPlan) -> Result<Vec<Column>> {
    let mut found = vec![];
    collect_free_outer_references(plan, &mut found)?;
    let mut unique = Vec::with_capacity(found.len());
    for column in found {
        if !unique.contains(&column) {
            unique.push(column);
        }
    }
    Ok(unique)
}

fn collect_free_outer_references(
    plan: &LogicalPlan,
    found: &mut Vec<Column>,
) -> Result<()> {
    if let Some(join) = DependentJoin::from_plan(plan) {
        collect_free_outer_references(&join.left, found)?;
        let mut inner = vec![];
        collect_free_outer_references(&join.right, &mut inner)?;
        let left_schema = join.left.schema();
        found.extend(
            inner
                .into_iter()
                .filter(|column| !left_schema.has_column(column)),
        );
        for expr in join.condition.iter().chain(&join.guard) {
            collect_outer_references(expr, found)?;
        }
        return Ok(());
    }

    let input_schemas = plan
        .inputs()
        .into_iter()
        .map(|input| Arc::clone(input.schema()))
        .collect::<Vec<_>>();
    plan.apply_expressions(|expr| {
        collect_outer_references(expr, found)?;
        Ok(TreeNodeRecursion::Continue)
    })?;
    plan.apply_subqueries(|subquery| {
        let mut inner = vec![];
        collect_free_outer_references(subquery, &mut inner)?;
        found.extend(inner.into_iter().filter(|column| {
            !input_schemas.iter().any(|schema| schema.has_column(column))
        }));
        Ok(TreeNodeRecursion::Continue)
    })?;
    for input in plan.inputs() {
        collect_free_outer_references(input, found)?;
    }
    Ok(())
}

/// Adds the columns of the outer references in `expr`, outside its subquery
/// expressions, to `found`.
pub(super) fn collect_outer_references(
    expr: &Expr,
    found: &mut Vec<Column>,
) -> Result<()> {
    expr.apply(|expr| {
        if let Expr::OuterReferenceColumn(_, column) = expr {
            found.push(column.clone());
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(())
}

/// Returns, for each input of `plan` in the order of [`LogicalPlan::inputs`],
/// whether a filter on columns of that input gives the same rows above `plan`
/// as below it. That holds for an input whose rows `plan` handles each on its
/// own, returning the row, rows made from it alone, or nothing:
/// - filters, projections and aliases;
/// - unnests, for a filter that reads no column the unnest replaces with its
///   elements;
/// - windows and aggregates with [`key_columns`], for a filter that reads only
///   those, which keeps or drops whole partitions or groups;
/// - the inputs of a join that the join preserves (see [`lr_is_preserved`]),
///   which it returns with their columns unchanged or not at all;
/// - the left input of an ASOF join, which it matches with at most one row of
///   its right input;
/// - the left input of a dependent join, which it matches with the rows its
///   right input returns for that row alone;
/// - the continuation of a materialized CTE, whose rows the CTE returns.
///
/// Both the pull-up and substitution rely on this: the pull-up moves a filter
/// up through such inputs, and substitution uses an equality filter below
/// them as if it sat directly above the subtree it substitutes.
///
/// Every other operator, such as a limit, sees all the rows of its input at
/// once.
pub(super) fn filter_passes_into(plan: &LogicalPlan) -> Vec<bool> {
    match plan {
        LogicalPlan::Filter(_)
        | LogicalPlan::Projection(_)
        | LogicalPlan::SubqueryAlias(_)
        | LogicalPlan::Unnest(_)
        | LogicalPlan::Window(_)
        | LogicalPlan::Aggregate(_) => vec![true],
        LogicalPlan::Join(join) if !join.null_aware => {
            let (left, right) = lr_is_preserved(join.join_type);
            vec![left, right]
        }
        LogicalPlan::AsOfJoin(_) => vec![true, false],
        LogicalPlan::Extension(_) if DependentJoin::from_plan(plan).is_some() => {
            vec![true, false]
        }
        LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(_)) => vec![false, true],
        _ => vec![false; plan.inputs().len()],
    }
}

/// Returns the columns of the input of a window or an aggregate that have one
/// value in each partition or group: the columns that every window function
/// partitions by, or the columns that the aggregate groups by. Returns none
/// for an aggregate with grouping sets, whose groups don't all have the
/// columns, and for any other operator.
///
/// Leaves out float columns: `GROUP BY` puts `-0.0` and `0.0` in one group,
/// and a filter such as `1 / c > 0` tells them apart.
pub(super) fn key_columns(plan: &LogicalPlan) -> Vec<Column> {
    let keys: Vec<&Expr> = match plan {
        LogicalPlan::Window(window) => {
            let Some(partition_bys) = window
                .window_expr
                .iter()
                .map(partition_by)
                .collect::<Option<Vec<_>>>()
            else {
                return vec![];
            };
            let Some((first, rest)) = partition_bys.split_first() else {
                return vec![];
            };
            first
                .iter()
                .filter(|key| rest.iter().all(|other| other.contains(key)))
                .collect()
        }
        LogicalPlan::Aggregate(aggregate)
            if !aggregate
                .group_expr
                .iter()
                .any(|expr| matches!(expr, Expr::GroupingSet(_))) =>
        {
            aggregate.group_expr.iter().collect()
        }
        _ => return vec![],
    };
    let input_schema = plan.inputs()[0].schema();
    keys.into_iter()
        .filter_map(|key| match key {
            Expr::Column(column) => input_schema
                .qualified_field_from_column(column)
                .is_ok_and(|(_, field)| !has_float_leaf(field.data_type()))
                .then(|| column.clone()),
            _ => None,
        })
        .collect()
}

/// Returns the `PARTITION BY` of `expr`, a window function under any aliases.
fn partition_by(expr: &Expr) -> Option<&[Expr]> {
    match expr {
        Expr::Alias(alias) => partition_by(&alias.expr),
        Expr::WindowFunction(function) => Some(&function.params.partition_by),
        _ => None,
    }
}

/// The result of trying to remove one dependent join.
enum Removal {
    /// The plan that replaces the dependent join.
    Removed(LogicalPlan),
    /// The dependent join cannot be removed, for the given reason.
    Declined(String),
}

/// The start of every name that the rule gives a column, an alias or a CTE.
const NAME_PREFIX: &str = "__dj_";

/// Generates the names that the rule gives columns, aliases and CTEs, such as
/// `__dj_binding_3`.
///
/// The rule doesn't use the optimizer's shared [`AliasGenerator`]. It takes
/// names before it knows whether it will decline, and names taken from the
/// shared generator would change the names that later rules give, even when
/// this rule leaves the plan unchanged.
struct Names(AliasGenerator);

impl Names {
    /// Returns a generator whose names differ from every name that an earlier
    /// run of the rule left in `plan`.
    fn for_plan(plan: &LogicalPlan) -> Result<Self> {
        let generator = AliasGenerator::new();
        let note = |name: &str| {
            if let Some(id) = name
                .strip_prefix(NAME_PREFIX)
                .and_then(|rest| rest.rsplit_once('_'))
                .and_then(|(_, id)| id.parse::<usize>().ok())
            {
                generator.update_min_id(id);
            }
        };
        plan.apply_with_subqueries(|node| {
            for (qualifier, field) in node.schema().iter() {
                note(field.name());
                if let Some(qualifier) = qualifier {
                    note(qualifier.table());
                }
            }
            if let LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(cte)) = node {
                note(cte.name());
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(Self(generator))
    }

    /// Returns a new name for the given role, such as `binding`.
    fn next(&self, role: &str) -> String {
        self.0.next(&format!("{NAME_PREFIX}{role}"))
    }
}
