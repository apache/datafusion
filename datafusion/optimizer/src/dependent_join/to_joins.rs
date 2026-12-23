// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Replaces dependent joins with ordinary joins.

use std::sync::Arc;

use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, NullEquality, Result};
use datafusion_expr::{
    Expr, JoinType, LogicalPlan, LogicalPlanBuilder, MaterializedCteBuilder, lit,
};

use super::node::{DependentJoin, DependentJoinKind};
use super::pull_up::{PulledUp, pull_up};
use super::push_down::Domain;
use super::{Names, Removal};

/// Replaces a dependent join with ordinary joins.
///
/// If the right input reads bindings only in filters that can move up to the
/// join, the dependent join becomes an ordinary join with those filters as its
/// condition. Otherwise the right input is evaluated once for each row of the
/// binding domain $D$, and a join matches the results to the rows of the left
/// input (Neumann and Kemper 2015, §3.2):
///
/// $L \bowtie^{dep} R \equiv L \bowtie_{L =_{A(D)} D} (D \bowtie^{dep} R)$
pub(super) fn remove_dependent_join(
    join: &DependentJoin,
    names: &Names,
) -> Result<Removal> {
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

    // The bindings are the outer references of the right input's own
    // operators. A subquery inside the right input can read columns of the
    // left input as well, which no binding stands for.
    if let Some(column) = find_left_column_read_by_subquery(join)? {
        return Ok(Removal::Declined(format!(
            "a subquery inside the {} subquery reads the column {} of the left input `{}`",
            join.kind,
            column.flat_name(),
            join.left.display()
        )));
    }

    // `push_down_filter` can move a filter with a subquery below the
    // `SubqueryAlias` that names the columns its outer references read.
    if let Some(binding) = join
        .bindings
        .iter()
        .find(|binding| !join.left.schema().has_column(binding))
    {
        return Ok(Removal::Declined(format!(
            "the binding {} of the {} subquery is not a column of the left input `{}`",
            binding.flat_name(),
            join.kind,
            join.left.display()
        )));
    }

    // If the right input reads bindings only in filters that can move up to
    // the join, join on those filters and build no D.
    if let Some(pulled_up) = pull_up(
        Arc::unwrap_or_clone(Arc::clone(&join.right)),
        &join.bindings,
    )? {
        return Ok(Removal::Removed(join_on_pulled_up_predicates(
            join, join_type, pulled_up, names,
        )?));
    }

    if let Some(subquery) = find_correlated_subquery(&join.right)? {
        return Ok(Removal::Declined(format!(
            "the {} subquery contains the correlated subquery `{subquery}`",
            join.kind
        )));
    }

    // Build D from the left input. Each binding gets a column with a fresh
    // name, which no column of the right input has.
    let left = SharedLeft::new(
        Arc::unwrap_or_clone(Arc::clone(&join.left)),
        names.next("left"),
    );
    let bindings = join
        .bindings
        .iter()
        .map(|column| (column.clone(), names.next("binding")))
        .collect::<Vec<_>>();
    let domain_body = LogicalPlanBuilder::from(left.read())
        .project(
            bindings
                .iter()
                .map(|(column, name)| Expr::Column(column.clone()).alias(name)),
        )?
        .distinct()?
        .build()?;
    let domain_cte = MaterializedCteBuilder::new(names.next("domain"), domain_body);

    let domain = Domain {
        cte: &domain_cte,
        bindings: &bindings,
    };
    let right = match domain.push_down(Arc::unwrap_or_clone(Arc::clone(&join.right)))? {
        Removal::Removed(right) => right,
        declined @ Removal::Declined(_) => return Ok(declined),
    };

    // Match each row of the left input with the results for its bindings.
    // NULL equals NULL here: a row of D stands for one combination of binding
    // values, including combinations that contain NULL.
    let alias = names.next("right");
    let left_keys = bindings
        .iter()
        .map(|(column, _)| column.clone())
        .collect::<Vec<_>>();
    let right_keys = bindings
        .iter()
        .map(|(_, name)| Column::new(Some(alias.as_str()), name))
        .collect::<Vec<_>>();
    let right = LogicalPlanBuilder::from(right).alias(alias)?.build()?;
    let joined = LogicalPlanBuilder::from(left.read())
        .join_detailed(
            right,
            join_type,
            (left_keys, right_keys),
            None,
            NullEquality::NullEqualsNull,
        )?
        .build()?;

    let plan = domain_cte.build(joined)?.into();
    Ok(Removal::Removed(left.wrap(plan)?))
}

/// Joins the left input of `join` with the right input from which [`pull_up()`]
/// removed the predicates that read bindings, on those predicates.
fn join_on_pulled_up_predicates(
    join: &DependentJoin,
    join_type: JoinType,
    pulled_up: PulledUp,
    names: &Names,
) -> Result<LogicalPlan> {
    let PulledUp { plan, predicates } = pulled_up;

    // The alias keeps the columns of the right input apart from those of the
    // left input when both read the same table. The predicates read columns of
    // the right input by their names under the alias, and the bindings as
    // columns of the left input.
    let alias = names.next("right");
    let mut condition = vec![];
    for predicate in predicates {
        let predicate = predicate.transform_up(|expr| match expr {
            Expr::Column(column) => Ok(Transformed::yes(Expr::Column(Column::new(
                Some(alias.as_str()),
                column.name,
            )))),
            Expr::OuterReferenceColumn(_, column) => {
                Ok(Transformed::yes(Expr::Column(column)))
            }
            other => Ok(Transformed::no(other)),
        })?;
        condition.push(predicate.data);
    }
    // The builder refuses a semi or anti join without a condition, so an
    // empty condition is `true`, as in `DecorrelatePredicateSubquery`.
    if condition.is_empty() {
        condition.push(lit(true));
    }

    let right = LogicalPlanBuilder::from(plan).alias(alias)?.build()?;
    LogicalPlanBuilder::from(Arc::unwrap_or_clone(Arc::clone(&join.left)))
        .join_on(right, join_type, condition)?
        .build()
}

/// How the rule reads the left input of a dependent join twice: once to build
/// $D$, and once for the join that replaces the dependent join.
///
/// The rule materializes the left input, so that it is evaluated once.
struct SharedLeft {
    cte: MaterializedCteBuilder,
}

impl SharedLeft {
    fn new(left: LogicalPlan, name: String) -> Self {
        Self {
            cte: MaterializedCteBuilder::new(name, left),
        }
    }

    /// A plan that returns the rows of the left input.
    fn read(&self) -> LogicalPlan {
        self.cte.scan().into()
    }

    /// Wraps `plan`, which reads the left input through [`Self::read`], so
    /// that the left input is evaluated for it.
    fn wrap(self, plan: LogicalPlan) -> Result<LogicalPlan> {
        Ok(self.cte.build(plan)?.into())
    }
}

/// Returns a column of the left input of `join` that a subquery inside its
/// right input reads, at any depth.
///
/// A column that both the left input and the right input provide counts as a
/// column of the left input, so the rule declines a dependent join that it
/// could remove.
fn find_left_column_read_by_subquery(join: &DependentJoin) -> Result<Option<Column>> {
    let left_schema = join.left.schema();
    let mut found = None;
    join.right.apply(|node| {
        node.apply_subqueries(|subquery| {
            subquery.apply_with_subqueries(|node| {
                node.apply_expressions(|expr| {
                    expr.apply(|expr| {
                        if let Expr::OuterReferenceColumn(_, column) = expr
                            && left_schema.has_column(column)
                        {
                            found = Some(column.clone());
                            return Ok(TreeNodeRecursion::Stop);
                        }
                        Ok(TreeNodeRecursion::Continue)
                    })
                })
            })
        })
    })?;
    Ok(found)
}

/// Returns the first subquery expression in `plan` whose subquery reads
/// columns of an enclosing query.
fn find_correlated_subquery(plan: &LogicalPlan) -> Result<Option<String>> {
    let mut found = None;
    plan.apply(|node| {
        node.apply_subqueries(|subquery| match subquery {
            LogicalPlan::Subquery(subquery) if !subquery.outer_ref_columns.is_empty() => {
                found = Some(subquery.subquery.display().to_string());
                Ok(TreeNodeRecursion::Stop)
            }
            _ => Ok(TreeNodeRecursion::Continue),
        })
    })?;
    Ok(found)
}
