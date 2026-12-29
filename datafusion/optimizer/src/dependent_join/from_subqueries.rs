// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Replaces subqueries with dependent joins: the first phase of
//! [`DecorrelateDependentJoins`](super::DecorrelateDependentJoins).
//!
//! [`create_dependent_joins`] walks the plan from the bottom up, innermost
//! subqueries first, so when it replaces a subquery, the dependent joins of
//! the subqueries nested in it already exist in the subquery's plan. The
//! second phase, in [`super::to_joins`], removes the dependent joins again.
//!
//! # What this phase builds
//!
//! Each [`DependentJoin`] gets the query that contains the subquery as left
//! input and the subquery's plan as right input. Its fields:
//!
//! | Field       | Contents                                                                                     |
//! | ----------- | -------------------------------------------------------------------------------------------- |
//! | `kind`      | `Semi` or `Anti` for a whole `EXISTS`, `NOT EXISTS`, `IN` or `NOT IN` conjunct of a filter, `Single` for a scalar subquery, `Mark` for `EXISTS` or `IN` inside a larger expression, `Inner` or `Left` for `LATERAL` |
//! | `right_alias` | A fresh name, under which the condition reads the columns of the right input |
//! | `bindings`  | The columns of the left input that the right input reads as outer references ([`bindings_of`]) |
//! | `condition` | `probe = value` for `IN` and `NOT IN`, one such equality per tuple element for a multi-column `IN`, the join condition for `LATERAL` |
//! | `guard`     | For a subquery in a part of a `CASE` that isn't always evaluated, or in the arguments or `ORDER BY` of an aggregate function with `FILTER`, the condition under which the expression evaluates it |
//!
//! [`create_for_node`] handles four operators:
//!
//! | Operator     | Function                    | Subqueries it replaces                                        |
//! | ------------ | --------------------------- | ------------------------------------------------------------- |
//! | `Filter`     | [`create_for_filter`]       | In the predicate                                              |
//! | `Projection` | [`create_for_projection`]   | In the projected expressions                                  |
//! | `Aggregate`  | [`create_for_aggregate`]    | In the arguments, `FILTER` and `ORDER BY` of aggregate functions |
//! | `Join`       | [`create_for_lateral_join`] | The correlated subquery that is the right input of an inner or left join |
//!
//! [`has_supported_subquery`] decides whether an expression holds a subquery
//! that the rule tries to replace. The analyzer rule in `sort.rs` uses it as
//! well.
//!
//! # Whole conjuncts and extracted subqueries
//!
//! In a filter, a conjunct that is exactly `EXISTS` or `NOT EXISTS`, or an
//! `IN` or `NOT IN` whose comparison [`in_condition`] can build, becomes a
//! dependent join of kind semi or anti. For `IN` and `NOT IN`, the comparison
//! is the condition: a filter drops a row for which `IN` is NULL, as a semi
//! join does, and a row for which `NOT IN` is NULL, as an anti join with a
//! condition does (see [`DependentJoinKind::Anti`]).
//!
//! Every other subquery is extracted: [`Extractor`] replaces it in its
//! expression with a column with a fresh name, and records an [`Extracted`],
//! whose [`Replacement`] says which column:
//!
//! | Subquery               | Column                                | Kind                               |
//! | ---------------------- | ------------------------------------- | ---------------------------------- |
//! | Scalar                 | `__dj_scalar_N`, the subquery's value | `Single`                           |
//! | `EXISTS`               | `__dj_mark_N`                         | `Mark`, without condition          |
//! | `IN`                   | `__dj_mark_N`                         | `Mark`, with the comparison        |
//! | `NOT EXISTS`, `NOT IN` | `NOT __dj_mark_N`                     | As above                           |
//!
//! An `IN` whose comparison [`in_condition`] can't build stays in the
//! expression. So does an uncorrelated scalar subquery, unless
//! `enable_physical_uncorrelated_scalar_subquery` is off ([`ScalarSubqueries`]).
//! When that option is off, the dependent join that replaces the subquery has
//! no bindings, and the second phase removes it as a left join on `true`.
//!
//! [`add_dependent_joins`] then stacks one dependent join for each
//! [`Extracted`] on the operator's input, in the order of extraction.
//!
//! [`Extractor::extract`] extracts the subqueries in the order in which the
//! expression evaluates them: the children of an expression before the
//! expression itself, and in a `CASE` each `WHEN` before its `THEN`. A guard
//! can read the column of a subquery in an earlier `WHEN`, whose dependent
//! join then sits lower.
//!
//! # Guards
//!
//! An expression that evaluates a part of itself only for some rows must
//! evaluate a subquery in that part only for those rows: a subquery that
//! raises an error, such as a division by zero, must not raise it for a row
//! that never needed it. The guard is the condition under which the
//! expression evaluates the subquery.
//!
//! [`Extractor::extract_case`] gives guards to the subqueries of a `CASE`,
//! built by [`branch_guard`]. [`create_for_aggregate`] gives the subqueries in
//! the arguments and `ORDER BY` of an aggregate function the guard
//! `FILTER IS TRUE`. The second phase builds the binding domain only from the
//! rows for which the guard is true, or, when it builds no binding domain,
//! puts the guard first in the join condition. On both paths, it evaluates the
//! parts of the join condition that read only the left input under the guard.
//!
//! # Example
//!
//! Nothing prints the plan with dependent joins, because the second phase
//! runs right after this one, so this plan follows the code. For
//!
//! ```sql
//! SELECT t1.a, CASE WHEN t1.a > 1 THEN (SELECT max(t2.v) FROM t2 WHERE t2.k > t1.k) END FROM t1
//! ```
//!
//! [`create_for_projection`] extracts the scalar subquery. It sits in the
//! `THEN` of the first `WHEN`, so its guard is `t1.a > 1 IS TRUE`:
//!
//! ```text
//! Projection: t1.a, CASE WHEN t1.a > Int32(1) THEN __dj_scalar_2 END AS <original name>
//!   DependentJoin: kind=single, bindings=[t1.k], right_alias=__dj_right_1, guard=t1.a > Int32(1) IS TRUE
//!     TableScan: t1
//!     Projection: max(t2.v) AS __dj_scalar_2
//!       Projection: max(t2.v)
//!         Aggregate: groupBy=[[]], aggr=[[max(t2.v)]]
//!           Filter: t2.k > outer_ref(t1.k)
//!             TableScan: t2
//! ```
//!
//! The module docs of [`super::to_joins`] continue with this query.

use std::sync::Arc;

use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{
    Transformed, TransformedResult, TreeNode, TreeNodeRecursion,
};
use datafusion_common::{Column, DFSchema, NullEquality, Result};
use datafusion_expr::expr::{
    AggregateFunction, AggregateFunctionParams, BinaryExpr, Case, Exists, InSubquery,
    in_subquery_tuple_values,
};
use datafusion_expr::logical_plan::{
    Aggregate, Join, Projection, Subquery, SubqueryAlias,
};
use datafusion_expr::utils::{conjunction, split_conjunction, split_conjunction_owned};
use datafusion_expr::{
    Expr, Filter, JoinType, LogicalPlan, LogicalPlanBuilder, Operator, binary_expr, lit,
    not,
};

use super::node::{DependentJoin, DependentJoinKind};
use super::{Names, free_outer_references};

/// Replaces the supported subqueries of `plan` with dependent joins, the
/// innermost first, so that the right input of a dependent join already holds
/// the dependent joins of the subqueries nested in it.
pub(super) fn create_dependent_joins(
    plan: LogicalPlan,
    names: &Names,
    scalar: ScalarSubqueries,
) -> Result<Transformed<LogicalPlan>> {
    plan.transform_up_with_subqueries(|plan| create_for_node(plan, names, scalar))
}

/// Replaces the supported subqueries of a `Filter`, a `Projection` or an
/// `Aggregate` with dependent joins below it, and a lateral join with a
/// dependent join.
fn create_for_node(
    plan: LogicalPlan,
    names: &Names,
    scalar: ScalarSubqueries,
) -> Result<Transformed<LogicalPlan>> {
    match plan {
        LogicalPlan::Filter(filter) => create_for_filter(filter, names, scalar),
        LogicalPlan::Projection(projection) => {
            create_for_projection(projection, names, scalar)
        }
        LogicalPlan::Aggregate(aggregate) => {
            create_for_aggregate(aggregate, names, scalar)
        }
        LogicalPlan::Join(join) => create_for_lateral_join(join, names),
        other => Ok(Transformed::no(other)),
    }
}

/// Replaces the subqueries of a filter with dependent joins below it.
///
/// An `EXISTS`, `NOT EXISTS`, `IN` or `NOT IN` conjunct becomes a dependent
/// join of kind semi or anti. A NULL `IN` or `NOT IN` result drops the row as
/// FALSE does, so a semi or anti join with the comparison as its condition
/// returns the same rows. Each other conjunct that contains a subquery stays
/// in the filter above: its subqueries become dependent joins of kind single
/// or mark, and the conjunct reads their columns.
///
/// The conjuncts without a subquery go below the dependent joins, so that they
/// filter the left input. Each dependent join keeps or drops a row of its left
/// input on its own, so the order gives the same rows. A comma-separated
/// `FROM` is a cross join below the filter until `push_down_filter` turns it
/// into joins, and the left input must contain the join conditions for that.
fn create_for_filter(
    filter: Filter,
    names: &Names,
    scalar: ScalarSubqueries,
) -> Result<Transformed<LogicalPlan>> {
    if !split_conjunction(&filter.predicate)
        .into_iter()
        .any(|conjunct| has_supported_subquery(conjunct, scalar))
    {
        return Ok(Transformed::no(LogicalPlan::Filter(filter)));
    }

    let Filter {
        predicate, input, ..
    } = filter;
    let input_schema = Arc::clone(input.schema());
    let mut semi_joins = vec![];
    let mut below = vec![];
    let mut above = vec![];
    let mut extracted = vec![];
    for conjunct in split_conjunction_owned(predicate) {
        let conjunct = match conjunct {
            Expr::Exists(Exists { subquery, negated }) => {
                let kind = if negated {
                    DependentJoinKind::Anti
                } else {
                    DependentJoinKind::Semi
                };
                semi_joins.push((subquery, names.next("right"), kind, None));
                continue;
            }
            Expr::InSubquery(in_subquery) => {
                let right_alias = names.next("right");
                let condition = in_condition(
                    &in_subquery.expr,
                    &in_subquery.subquery,
                    &input_schema,
                    &[],
                    scalar,
                    &right_alias,
                );
                match condition {
                    Some(condition) => {
                        let kind = if in_subquery.negated {
                            DependentJoinKind::Anti
                        } else {
                            DependentJoinKind::Semi
                        };
                        let subquery = in_subquery.subquery;
                        semi_joins.push((subquery, right_alias, kind, Some(condition)));
                        continue;
                    }
                    None => Expr::InSubquery(in_subquery),
                }
            }
            conjunct => conjunct,
        };
        let (conjunct, found) = extract_subqueries(
            conjunct,
            &input_schema,
            ReadAs::FilterCondition,
            names,
            scalar,
        )?;
        if found.is_empty() {
            below.push(conjunct);
        } else {
            above.push(conjunct);
            extracted.extend(found);
        }
    }

    let mut input = match conjunction(below) {
        Some(predicate) => LogicalPlan::Filter(Filter::try_new(predicate, input)?),
        None => Arc::unwrap_or_clone(input),
    };
    for (subquery, right_alias, kind, condition) in semi_joins {
        let bindings = bindings_of(&subquery, &input_schema)?;
        input = DependentJoin::try_new(
            Arc::new(input),
            subquery.subquery,
            right_alias,
            kind,
            bindings,
            condition,
            None,
        )?
        .into_plan();
    }
    if extracted.is_empty() {
        return Ok(Transformed::yes(input));
    }

    // The single and mark joins add a column for each subquery, which the
    // filter's output must not have.
    let input = add_dependent_joins(input, extracted)?;
    let filtered = match conjunction(above) {
        Some(predicate) => {
            LogicalPlan::Filter(Filter::try_new(predicate, Arc::new(input))?)
        }
        None => input,
    };
    let plan = LogicalPlanBuilder::from(filtered)
        .project(input_schema.columns().into_iter().map(Expr::Column))?
        .build()?;
    Ok(Transformed::yes(plan))
}

/// Replaces the subqueries of a projection with dependent joins of kind single
/// or mark below it.
fn create_for_projection(
    projection: Projection,
    names: &Names,
    scalar: ScalarSubqueries,
) -> Result<Transformed<LogicalPlan>> {
    if !projection
        .expr
        .iter()
        .any(|expr| has_supported_subquery(expr, scalar))
    {
        return Ok(Transformed::no(LogicalPlan::Projection(projection)));
    }

    let Projection {
        expr,
        input,
        schema,
        ..
    } = projection;
    let mut extracted = vec![];
    let mut new_expr = Vec::with_capacity(expr.len());
    for (expr, (qualifier, field)) in expr.into_iter().zip(schema.iter()) {
        let (expr, found) =
            extract_subqueries(expr, input.schema(), ReadAs::Value, names, scalar)?;
        if found.is_empty() {
            new_expr.push(expr);
        } else {
            // Keep the output column's name, which operators above read.
            new_expr.push(
                expr.unalias()
                    .alias_qualified(qualifier.cloned(), field.name()),
            );
            extracted.extend(found);
        }
    }
    let input = add_dependent_joins(Arc::unwrap_or_clone(input), extracted)?;
    let projection = Projection::try_new(new_expr, Arc::new(input))?;
    Ok(Transformed::yes(LogicalPlan::Projection(projection)))
}

/// Replaces the subqueries in the aggregate functions of an aggregate with
/// dependent joins of kind single or mark below it.
///
/// An aggregate function evaluates its arguments and its `ORDER BY` only for
/// the rows for which its `FILTER` is true, so the subqueries in them get the
/// `FILTER` as their guard. Subqueries in the grouping expressions stay.
fn create_for_aggregate(
    aggregate: Aggregate,
    names: &Names,
    scalar: ScalarSubqueries,
) -> Result<Transformed<LogicalPlan>> {
    if !aggregate
        .aggr_expr
        .iter()
        .any(|expr| has_supported_subquery(expr, scalar))
    {
        return Ok(Transformed::no(LogicalPlan::Aggregate(aggregate)));
    }

    let Aggregate {
        input,
        group_expr,
        aggr_expr,
        schema,
        ..
    } = aggregate;
    let input_schema = Arc::clone(input.schema());
    let mut extractor = Extractor {
        input_schema: &input_schema,
        names,
        scalar,
        found: vec![],
    };
    let aggr_fields = schema.iter().skip(schema.fields().len() - aggr_expr.len());
    let mut new_aggr_expr = Vec::with_capacity(aggr_expr.len());
    for (expr, (qualifier, field)) in aggr_expr.into_iter().zip(aggr_fields) {
        if !has_supported_subquery(&expr, scalar) {
            new_aggr_expr.push(expr);
            continue;
        }
        let expr = expr
            .transform_down(|expr| {
                let Expr::AggregateFunction(AggregateFunction { func, params }) = expr
                else {
                    return Ok(Transformed::no(expr));
                };
                let AggregateFunctionParams {
                    args,
                    distinct,
                    filter,
                    order_by,
                    null_treatment,
                } = params;
                let filter = filter
                    .map(|filter| {
                        extractor
                            .extract(*filter, None, ReadAs::Value)
                            .map(Box::new)
                    })
                    .transpose()?;
                let guard = filter
                    .as_ref()
                    .map(|filter| filter.as_ref().clone().is_true());
                let args = args
                    .into_iter()
                    .map(|arg| extractor.extract(arg, guard.as_ref(), ReadAs::Value))
                    .collect::<Result<_>>()?;
                let order_by = order_by
                    .into_iter()
                    .map(|sort| {
                        let expr = extractor.extract(
                            sort.expr.clone(),
                            guard.as_ref(),
                            ReadAs::Value,
                        )?;
                        Ok(sort.with_expr(expr))
                    })
                    .collect::<Result<_>>()?;
                let function = Expr::AggregateFunction(AggregateFunction {
                    func,
                    params: AggregateFunctionParams {
                        args,
                        distinct,
                        filter,
                        order_by,
                        null_treatment,
                    },
                });
                Ok(Transformed::new(function, true, TreeNodeRecursion::Jump))
            })?
            .data;
        // Keep the output column's name, which operators above read.
        new_aggr_expr.push(
            expr.unalias()
                .alias_qualified(qualifier.cloned(), field.name()),
        );
    }
    let input = add_dependent_joins(Arc::unwrap_or_clone(input), extractor.found)?;
    let aggregate = Aggregate::try_new(Arc::new(input), group_expr, new_aggr_expr)?;
    Ok(Transformed::yes(LogicalPlan::Aggregate(aggregate)))
}

/// Replaces a lateral join, an inner or left join whose right input is a
/// correlated subquery, with a dependent join of the same kind.
///
/// The join's condition becomes the dependent join's condition, which reads
/// the columns of the right input under a fresh alias, see
/// [`DependentJoin::condition`].
///
/// A subquery that reads no column of an enclosing query is a derived table,
/// which the SQL planner doesn't wrap in a `Subquery`. One that read only the
/// outer columns of a nested `LATERAL` has lost them once that `LATERAL` is a
/// dependent join, and its `Subquery` is removed in the same way.
fn create_for_lateral_join(
    join: Join,
    names: &Names,
) -> Result<Transformed<LogicalPlan>> {
    let kind = match join.join_type {
        JoinType::Inner => DependentJoinKind::Inner,
        JoinType::Left => DependentJoinKind::Left,
        _ => return Ok(Transformed::no(LogicalPlan::Join(join))),
    };
    let (subquery, alias) = match join.right.as_ref() {
        LogicalPlan::Subquery(subquery) => (subquery.clone(), None),
        LogicalPlan::SubqueryAlias(SubqueryAlias { input, alias, .. }) => match input
            .as_ref()
        {
            LogicalPlan::Subquery(subquery) => (subquery.clone(), Some(alias.clone())),
            _ => return Ok(Transformed::no(LogicalPlan::Join(join))),
        },
        _ => return Ok(Transformed::no(LogicalPlan::Join(join))),
    };
    let right = match alias {
        Some(alias) => LogicalPlan::SubqueryAlias(SubqueryAlias::try_new(
            Arc::clone(&subquery.subquery),
            alias,
        )?),
        None => Arc::unwrap_or_clone(Arc::clone(&subquery.subquery)),
    };
    if !is_correlated(&subquery)? {
        return Ok(Transformed::yes(LogicalPlan::Join(Join {
            right: Arc::new(right),
            ..join
        })));
    }
    let Join {
        left,
        on,
        filter,
        null_equality,
        ..
    } = join;
    let operator = match null_equality {
        NullEquality::NullEqualsNothing => Operator::Eq,
        NullEquality::NullEqualsNull => Operator::IsNotDistinctFrom,
    };
    let right = Arc::new(right);
    let right_alias = names.next("right");
    let aliased_right = DependentJoin::aliased_right_columns(&right, &right_alias)?;
    let condition = conjunction(
        on.into_iter()
            .map(|(left_key, right_key)| binary_expr(left_key, operator, right_key))
            .chain(filter),
    )
    .map(|condition| {
        condition
            .transform_up(|expr| match expr {
                Expr::Column(column) => {
                    match right.schema().maybe_index_of_column(&column) {
                        Some(index) => Ok(Transformed::yes(Expr::Column(
                            aliased_right[index].clone(),
                        ))),
                        None => Ok(Transformed::no(Expr::Column(column))),
                    }
                }
                other => Ok(Transformed::no(other)),
            })
            .data()
    })
    .transpose()?;
    let bindings = bindings_of(&subquery, left.schema())?;
    let join = DependentJoin::try_new(
        left,
        right,
        right_alias,
        kind,
        bindings,
        condition,
        None,
    )?;
    Ok(Transformed::yes(join.into_plan()))
}

/// Returns true if `expr` contains a subquery that the rule tries to replace:
/// an `EXISTS` or `IN` subquery, or a scalar subquery that `scalar` selects.
/// The rule still leaves an `IN` in place if [`in_condition`] can't build its
/// comparison.
pub(super) fn has_supported_subquery(expr: &Expr, scalar: ScalarSubqueries) -> bool {
    expr.exists(|expr| {
        Ok(match expr {
            Expr::Exists(_) | Expr::InSubquery(_) => true,
            Expr::ScalarSubquery(subquery) => scalar.replaces(subquery)?,
            _ => false,
        })
    })
    .unwrap_or(false)
}

/// Which scalar subqueries the rule replaces with dependent joins.
///
/// An uncorrelated scalar subquery needs no decorrelation: by default, the
/// physical planner evaluates it once, with `ScalarSubqueryExec`. Only when
/// `enable_physical_uncorrelated_scalar_subquery` is off does the rule
/// replace it, as `ScalarSubqueryToJoin` does, because then nothing else
/// evaluates it.
#[derive(Debug, Clone, Copy)]
pub(super) enum ScalarSubqueries {
    /// The scalar subqueries that the physical planner treats as correlated.
    Correlated,
    /// All scalar subqueries.
    All,
}

impl ScalarSubqueries {
    pub(super) fn from_options(options: &ConfigOptions) -> Self {
        if options
            .optimizer
            .enable_physical_uncorrelated_scalar_subquery
        {
            Self::Correlated
        } else {
            Self::All
        }
    }

    fn replaces(self, subquery: &Subquery) -> Result<bool> {
        match self {
            Self::Correlated => is_planned_as_correlated(subquery),
            Self::All => Ok(true),
        }
    }
}

/// A subquery that [`extract_subqueries`] replaced with a column.
struct Extracted {
    subquery: Subquery,
    /// The [`DependentJoin::right_alias`] of its dependent join.
    right_alias: String,
    replacement: Replacement,
    /// The condition under which the expression evaluates the subquery, or
    /// `None` if it always does.
    guard: Option<Expr>,
}

/// The column that replaces an extracted subquery.
enum Replacement {
    /// The value of a scalar subquery, in a column with this name.
    Scalar(String),
    /// The column of a mark join for an `EXISTS` or `IN` subquery, with the
    /// `IN` comparison as the join's condition. See
    /// [`DependentJoinKind::Mark`] for `three_valued`.
    Mark {
        condition: Option<Expr>,
        column: String,
        three_valued: bool,
    },
}

/// How the operator around an expression reads its value.
#[derive(Clone, Copy)]
enum ReadAs {
    /// As the condition of a filter, which keeps a row only if it is TRUE.
    FilterCondition,
    /// As a value, which can tell NULL from FALSE.
    Value,
}

/// Replaces each `EXISTS` and `IN` subquery and each scalar subquery that
/// `scalar` selects in `expr`, an expression over `input_schema`, with a
/// column with a fresh name.
///
/// An `IN` subquery stays if [`in_condition`] can't build its comparison.
///
/// The mark column of an `IN` is three-valued unless `expr` is a filter's
/// condition and reaches the `IN` through nothing but `AND` and `OR`, as in
/// `DecorrelatePredicateSubquery`: `AND` and `OR` give TRUE only from TRUE,
/// so the filter keeps the same rows whether the column is NULL or FALSE. A
/// `NOT IN` is always three-valued, since NOT turns FALSE into TRUE but keeps
/// NULL.
fn extract_subqueries(
    expr: Expr,
    input_schema: &DFSchema,
    read_as: ReadAs,
    names: &Names,
    scalar: ScalarSubqueries,
) -> Result<(Expr, Vec<Extracted>)> {
    let mut extractor = Extractor {
        input_schema,
        names,
        scalar,
        found: vec![],
    };
    let expr = extractor.extract(expr, None, read_as)?;
    Ok((expr, extractor.found))
}

/// Walks an expression for [`extract_subqueries`], keeping track of the
/// condition under which each part of it is evaluated.
struct Extractor<'a> {
    input_schema: &'a DFSchema,
    names: &'a Names,
    scalar: ScalarSubqueries,
    found: Vec<Extracted>,
}

impl Extractor<'_> {
    /// Extracts the subqueries of `expr`, which is evaluated only for the rows
    /// for which `guard` is true, and whose value is read as `read_as` says.
    ///
    /// The subqueries are extracted in the order in which they are evaluated,
    /// so that a guard reads only the columns of subqueries found before it.
    fn extract(
        &mut self,
        expr: Expr,
        guard: Option<&Expr>,
        read_as: ReadAs,
    ) -> Result<Expr> {
        if let Expr::Case(case) = expr {
            return self.extract_case(case, guard);
        }
        let children_read_as = match (&expr, read_as) {
            (
                Expr::BinaryExpr(BinaryExpr {
                    op: Operator::And | Operator::Or,
                    ..
                }),
                ReadAs::FilterCondition,
            ) => ReadAs::FilterCondition,
            _ => ReadAs::Value,
        };
        let expr = expr
            .map_children(|child| {
                self.extract(child, guard, children_read_as)
                    .map(Transformed::yes)
            })?
            .data;
        let (subquery, right_alias, replacement, negated) = match expr {
            Expr::ScalarSubquery(subquery) if self.scalar.replaces(&subquery)? => {
                let right_alias = self.names.next("right");
                let name = self.names.next("scalar");
                (subquery, right_alias, Replacement::Scalar(name), false)
            }
            Expr::Exists(Exists { subquery, negated }) => {
                let right_alias = self.names.next("right");
                let column = self.names.next("mark");
                let replacement = Replacement::Mark {
                    condition: None,
                    column,
                    three_valued: false,
                };
                (subquery, right_alias, replacement, negated)
            }
            Expr::InSubquery(InSubquery {
                expr,
                subquery,
                negated,
            }) => {
                let right_alias = self.names.next("right");
                let extracted_columns = self
                    .found
                    .iter()
                    .map(|extracted| extracted.replacement.column_name())
                    .collect::<Vec<_>>();
                let condition = in_condition(
                    &expr,
                    &subquery,
                    self.input_schema,
                    &extracted_columns,
                    self.scalar,
                    &right_alias,
                );
                let Some(condition) = condition else {
                    return Ok(Expr::InSubquery(InSubquery {
                        expr,
                        subquery,
                        negated,
                    }));
                };
                let column = self.names.next("mark");
                let three_valued = negated || matches!(read_as, ReadAs::Value);
                let replacement = Replacement::Mark {
                    condition: Some(condition),
                    column,
                    three_valued,
                };
                (subquery, right_alias, replacement, negated)
            }
            other => return Ok(other),
        };
        let column = Expr::Column(Column::new_unqualified(replacement.column_name()));
        self.found.push(Extracted {
            subquery,
            right_alias,
            replacement,
            guard: guard.cloned(),
        });
        Ok(if negated { not(column) } else { column })
    }

    /// Extracts the subqueries of a `CASE`, with the condition under which
    /// `CASE` evaluates each of its parts.
    ///
    /// `CASE` evaluates its operand and its first condition always, each
    /// further condition when no earlier one is true, a result when its own
    /// condition is the first that is true, and `ELSE` when no condition is
    /// true. A condition that is NULL isn't true.
    fn extract_case(&mut self, case: Case, guard: Option<&Expr>) -> Result<Expr> {
        let Case {
            expr: operand,
            when_then_expr,
            else_expr,
        } = case;
        let operand = operand
            .map(|operand| self.extract(*operand, guard, ReadAs::Value).map(Box::new))
            .transpose()?;

        let mut conditions = vec![];
        let mut extracted_when_then = Vec::with_capacity(when_then_expr.len());
        for (when, then) in when_then_expr {
            let when_guard = branch_guard(guard, &conditions, None);
            let when = self.extract(*when, when_guard.as_ref(), ReadAs::Value)?;
            let condition = match &operand {
                Some(operand) => operand.as_ref().clone().eq(when.clone()),
                None => when.clone(),
            };
            let then_guard = branch_guard(guard, &conditions, Some(&condition));
            let then = self.extract(*then, then_guard.as_ref(), ReadAs::Value)?;
            conditions.push(condition);
            extracted_when_then.push((Box::new(when), Box::new(then)));
        }
        let else_guard = branch_guard(guard, &conditions, None);
        let else_expr = else_expr
            .map(|else_expr| {
                self.extract(*else_expr, else_guard.as_ref(), ReadAs::Value)
                    .map(Box::new)
            })
            .transpose()?;
        Ok(Expr::Case(Case {
            expr: operand,
            when_then_expr: extracted_when_then,
            else_expr,
        }))
    }
}

/// Returns the condition under which a `CASE` evaluates a part of itself: the
/// `CASE` itself is evaluated, as `outer` says, none of the `earlier`
/// conditions is true, and `taken`, if given, is true. Returns `None` if the
/// part is always evaluated.
///
/// The condition is a `CASE` itself, which evaluates each condition only where
/// the original `CASE` does. As a conjunction, it would evaluate a condition
/// that can fail on rows for which an earlier condition is true, wherever a
/// rule moves its conjuncts apart.
fn branch_guard(
    outer: Option<&Expr>,
    earlier: &[Expr],
    taken: Option<&Expr>,
) -> Option<Expr> {
    match (outer, earlier, taken) {
        (_, [], None) => return outer.cloned(),
        (None, [], Some(taken)) => return Some(taken.clone().is_true()),
        _ => {}
    }
    let when_then = outer
        .map(|outer| (outer.clone().is_not_true(), lit(false)))
        .into_iter()
        .chain(
            earlier
                .iter()
                .map(|condition| (condition.clone(), lit(false))),
        )
        .chain(taken.map(|condition| (condition.clone(), lit(true))))
        .map(|(when, then)| (Box::new(when), Box::new(then)))
        .collect();
    Some(Expr::Case(Case::new(
        None,
        when_then,
        Some(Box::new(lit(taken.is_none()))),
    )))
}

impl Replacement {
    fn column_name(&self) -> &str {
        match self {
            Replacement::Scalar(name) => name,
            Replacement::Mark { column, .. } => column,
        }
    }
}

/// Returns the condition of the dependent join that replaces `probe IN
/// (subquery)`: `probe = value`, where `value` is the subquery's column. For a
/// multi-column `(a, b) IN (SELECT x, y ...)`, it is the conjunction of one
/// such equality per tuple element, in order, which is NULL when no element
/// is a definite mismatch and some element involves a NULL, as the tuple
/// comparison is. The condition reads the subquery's columns under
/// `right_alias`, see [`DependentJoin::condition`].
///
/// Returns `None` if the subquery returns more than one column and `probe` is
/// no tuple of as many elements, or if `probe` reads a column that is neither
/// in `input_schema`, the left input's schema, nor in `extracted_columns`, the
/// columns of the subqueries that the expression replaced already. Their
/// dependent joins go below this one.
fn in_condition(
    probe: &Expr,
    subquery: &Subquery,
    input_schema: &DFSchema,
    extracted_columns: &[&str],
    scalar: ScalarSubqueries,
    right_alias: &str,
) -> Option<Expr> {
    let values =
        DependentJoin::aliased_right_columns(&subquery.subquery, right_alias).ok()?;
    let probes = match in_subquery_tuple_values(probe, &subquery.subquery).ok()? {
        Some(values) => values.into_owned(),
        None if subquery.subquery.schema().fields().len() == 1 => vec![probe.clone()],
        None => return None,
    };
    let equalities = probes
        .into_iter()
        .enumerate()
        .map(|(i, probe)| {
            if has_supported_subquery(&probe, scalar)
                || probe.column_refs().iter().any(|column| {
                    let extracted = column.relation.is_none()
                        && extracted_columns.contains(&column.name.as_str());
                    !input_schema.has_column(column) && !extracted
                })
            {
                return None;
            }
            Some(probe.eq(Expr::Column(values.get(i)?.clone())))
        })
        .collect::<Option<Vec<_>>>()?;
    conjunction(equalities)
}

/// Adds a dependent join above `input` for each extracted subquery: of kind
/// single, whose right input returns the subquery's value in a column with
/// the given name, or of kind mark, with a mark column with the given name.
fn add_dependent_joins(
    mut input: LogicalPlan,
    extracted: Vec<Extracted>,
) -> Result<LogicalPlan> {
    for Extracted {
        subquery,
        right_alias,
        replacement,
        guard,
    } in extracted
    {
        let (right, kind, condition) = match replacement {
            Replacement::Scalar(name) => {
                let value = Expr::Column(Column::from(
                    subquery.subquery.schema().qualified_field(0),
                ));
                let right = LogicalPlanBuilder::from(Arc::unwrap_or_clone(Arc::clone(
                    &subquery.subquery,
                )))
                .project([value.alias(name)])?
                .build()?;
                (Arc::new(right), DependentJoinKind::Single, None)
            }
            Replacement::Mark {
                condition,
                column,
                three_valued,
            } => (
                Arc::clone(&subquery.subquery),
                DependentJoinKind::Mark {
                    column,
                    three_valued,
                },
                condition,
            ),
        };
        let bindings = bindings_of(&subquery, input.schema())?;
        input = DependentJoin::try_new(
            Arc::new(input),
            right,
            right_alias,
            kind,
            bindings,
            condition,
            guard,
        )?
        .into_plan();
    }
    Ok(input)
}

/// Returns the bindings of the dependent join that replaces `subquery`: the
/// outer references in `subquery` that resolve to a column of `left_schema`,
/// the schema of the query that encloses it.
///
/// An outer reference doesn't record which enclosing query it belongs to. As
/// in SQL, it resolves to the nearest enclosing query whose input has the
/// column, so references that a dependent join nested in `subquery` binds
/// don't count, and references to a query further out are bindings of the
/// dependent join for that query.
fn bindings_of(subquery: &Subquery, left_schema: &DFSchema) -> Result<Vec<Column>> {
    Ok(free_outer_references(&subquery.subquery)?
        .into_iter()
        .filter(|column| left_schema.has_column(column))
        .collect())
}

/// Returns true if `subquery` reads a column of an enclosing query, at any
/// depth.
fn is_correlated(subquery: &Subquery) -> Result<bool> {
    Ok(!free_outer_references(&subquery.subquery)?.is_empty())
}

/// Returns true if `subquery` reads a column of an enclosing query, or if the
/// physical planner treats it as correlated and refuses to plan it.
///
/// The physical planner and `ScalarSubqueryToJoin` go by `outer_ref_columns`,
/// not by what the subquery reads: a rule that removes the part of a subquery
/// that reads an outer column leaves the column in `outer_ref_columns`.
/// `outer_ref_columns` holds only the columns the subquery reads itself, not
/// those its nested subqueries read.
fn is_planned_as_correlated(subquery: &Subquery) -> Result<bool> {
    Ok(!subquery.outer_ref_columns.is_empty() || is_correlated(subquery)?)
}
