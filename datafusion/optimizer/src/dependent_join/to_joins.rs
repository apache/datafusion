// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Replaces dependent joins with ordinary joins.

use std::sync::Arc;

use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, DFSchemaRef, NullEquality, Result};
use datafusion_expr::logical_plan::{Projection, SubqueryAlias};
use datafusion_expr::{
    Expr, Filter, JoinType, LogicalPlan, LogicalPlanBuilder, MaterializedCteBuilder, lit,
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
        // DataFusion has no join that fails when a row of the left input finds
        // a second match. Until it has one, the rule accepts only a right input
        // that returns at most one row for each binding, for which a left join
        // gives the same rows.
        DependentJoinKind::Single if returns_one_row_per_binding(&join.right) => {
            JoinType::Left
        }
        DependentJoinKind::Single => {
            return Ok(Removal::Declined(format!(
                "the scalar subquery `{}` doesn't end in an aggregate without GROUP BY",
                join.right.display()
            )));
        }
        kind @ (DependentJoinKind::Inner
        | DependentJoinKind::Left
        | DependentJoinKind::Mark) => {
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
    let left = SharedLeft::new(Arc::unwrap_or_clone(Arc::clone(&join.left)), names)?;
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
        names,
    };
    let right = match domain.push_down(Arc::unwrap_or_clone(Arc::clone(&join.right)))? {
        Removal::Removed(right) => right,
        declined @ Removal::Declined(_) => return Ok(declined),
    };

    // Match each row of the left input with the results for its bindings.
    // NULL equals NULL here: a row of D stands for one combination of binding
    // values, including combinations that contain NULL.
    let right = AliasedRight::new(right, &names.next("right"))?;
    let left_keys = bindings
        .iter()
        .map(|(column, _)| column.clone())
        .collect::<Vec<_>>();
    let right_keys = bindings
        .iter()
        .map(|(_, name)| right.column(&Column::new_unqualified(name)))
        .collect::<Result<Vec<_>>>()?;
    let joined = LogicalPlanBuilder::from(left.read())
        .join_detailed(
            right.plan.clone(),
            join_type,
            (left_keys, right_keys),
            None,
            NullEquality::NullEqualsNull,
        )?
        .build()?;
    let joined = restore_schema(joined, join, &right)?;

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

    // The predicates read columns of the right input as columns of `plan`,
    // and the bindings as outer references to columns of the left input.
    let right = AliasedRight::new(plan, &names.next("right"))?;
    let mut condition = vec![];
    for predicate in predicates {
        let predicate = predicate.transform_up(|expr| match expr {
            Expr::Column(column) => {
                Ok(Transformed::yes(Expr::Column(right.column(&column)?)))
            }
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

    let joined = LogicalPlanBuilder::from(Arc::unwrap_or_clone(Arc::clone(&join.left)))
        .join_on(right.plan.clone(), join_type, condition)?
        .build()?;
    restore_schema(joined, join, &right)
}

/// The right input of the join that replaces a dependent join, under an alias
/// that keeps its columns apart from those of the left input when both read
/// the same table.
///
/// The alias renames the columns whose names repeat (`k`, `k:1`), so a column
/// of the aliased plan is found by its position in the plan before the alias.
struct AliasedRight {
    plan: LogicalPlan,
    unaliased: DFSchemaRef,
}

impl AliasedRight {
    fn new(plan: LogicalPlan, alias: &str) -> Result<Self> {
        let unaliased = Arc::clone(plan.schema());
        let plan = LogicalPlanBuilder::from(plan).alias(alias)?.build()?;
        Ok(Self { plan, unaliased })
    }

    /// Returns the column of the aliased plan that is `column` of the plan
    /// before the alias.
    fn column(&self, column: &Column) -> Result<Column> {
        let index = self.unaliased.index_of_column(column)?;
        Ok(Column::from(self.plan.schema().qualified_field(index)))
    }
}

/// Returns `joined`, the join that replaces `join`, with the schema of `join`.
///
/// For a kind that returns the columns of the right input, `joined` also
/// returns the columns that the rule added to the right input, and returns the
/// right input's columns under the alias of `right`.
fn restore_schema(
    joined: LogicalPlan,
    join: &DependentJoin,
    right: &AliasedRight,
) -> Result<LogicalPlan> {
    match join.kind {
        DependentJoinKind::Semi | DependentJoinKind::Anti => return Ok(joined),
        DependentJoinKind::Inner
        | DependentJoinKind::Left
        | DependentJoinKind::Mark
        | DependentJoinKind::Single => {}
    }
    let left_columns = join.left.schema().columns().into_iter().map(Expr::Column);
    let right_columns = join
        .right
        .schema()
        .iter()
        .map(|(qualifier, field)| {
            let column = right.column(&Column::from((qualifier, field)))?;
            Ok(Expr::Column(column).alias_qualified(qualifier.cloned(), field.name()))
        })
        .collect::<Result<Vec<_>>>()?;
    LogicalPlanBuilder::from(joined)
        .project(left_columns.chain(right_columns))?
        .build()
}

/// Returns true if `plan` ends in an aggregate without `GROUP BY`, through
/// operators that return at most as many rows as their input, so that it
/// returns at most one row for each binding.
fn returns_one_row_per_binding(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Projection(Projection { input, .. })
        | LogicalPlan::Filter(Filter { input, .. })
        | LogicalPlan::SubqueryAlias(SubqueryAlias { input, .. }) => {
            returns_one_row_per_binding(input)
        }
        LogicalPlan::Aggregate(aggregate) => aggregate.group_expr.is_empty(),
        _ => false,
    }
}

/// How the rule reads the left input of a dependent join twice: once to build
/// $D$, and once for the join that replaces the dependent join.
enum SharedLeft {
    /// The left input is evaluated twice. It's cheap to evaluate again and
    /// returns the same rows each time.
    EvaluatedTwice(LogicalPlan),
    /// The left input is materialized, so that it is evaluated once.
    Materialized(MaterializedCteBuilder),
}

impl SharedLeft {
    /// Evaluates `left` twice if it consists only of scans, filters,
    /// projections and aliases whose expressions are deterministic, and
    /// materializes it otherwise.
    fn new(left: LogicalPlan, names: &Names) -> Result<Self> {
        if can_evaluate_twice(&left)? {
            Ok(Self::EvaluatedTwice(left))
        } else {
            Ok(Self::Materialized(MaterializedCteBuilder::new(
                names.next("left"),
                left,
            )))
        }
    }

    /// A plan that returns the rows of the left input.
    fn read(&self) -> LogicalPlan {
        match self {
            Self::EvaluatedTwice(left) => left.clone(),
            Self::Materialized(cte) => cte.scan().into(),
        }
    }

    /// Wraps `plan`, which reads the left input through [`Self::read`], so
    /// that the left input is evaluated for it.
    fn wrap(self, plan: LogicalPlan) -> Result<LogicalPlan> {
        match self {
            Self::EvaluatedTwice(_) => Ok(plan),
            Self::Materialized(cte) => Ok(cte.build(plan)?.into()),
        }
    }
}

/// Returns true if `plan` is cheap to evaluate a second time and returns the
/// same rows each time.
///
/// A scan with a `fetch` returns any rows up to the limit, and a subquery
/// expression can be expensive or volatile itself, so neither qualifies.
fn can_evaluate_twice(plan: &LogicalPlan) -> Result<bool> {
    let disqualified = plan.exists(|node| {
        let shape_qualifies = match node {
            LogicalPlan::TableScan(scan) => scan.fetch.is_none(),
            LogicalPlan::Filter(_)
            | LogicalPlan::Projection(_)
            | LogicalPlan::SubqueryAlias(_) => true,
            _ => false,
        };
        if !shape_qualifies {
            return Ok(true);
        }
        let mut has_subquery = false;
        node.apply_subqueries(|_| {
            has_subquery = true;
            Ok(TreeNodeRecursion::Stop)
        })?;
        let mut has_volatile_expression = false;
        node.apply_expressions(|expr| {
            has_volatile_expression = expr.is_volatile();
            Ok(if has_volatile_expression {
                TreeNodeRecursion::Stop
            } else {
                TreeNodeRecursion::Continue
            })
        })?;
        Ok(has_subquery || has_volatile_expression)
    })?;
    Ok(!disqualified)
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
