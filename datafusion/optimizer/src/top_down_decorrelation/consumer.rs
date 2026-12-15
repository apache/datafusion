// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use datafusion_common::tree_node::{Transformed, TransformedResult};
use datafusion_common::{JoinType, ScalarValue};
use datafusion_expr::expr::{
    SetQuantifier, SqlExpressionClause, in_subquery_tuple_values,
};
use datafusion_expr::expr_rewriter::NamePreserver;
use datafusion_expr::{Distinct, FetchType, Operator, Projection, lit};

use crate::simplify_expressions::{
    ExprSimplifier, SimplifyContext, prune_constant_case_branches,
};

use super::*;

#[derive(Debug)]
pub(super) enum Consumer {
    Exists { negated: bool },
    Single { at_most_one: bool },
    Mark(Mark),
    Apply(JoinType),
    AsOf,
}

#[derive(Debug)]
pub(super) struct Mark {
    pub(super) left: Vec<Expr>,
    pub(super) comparison: Operator,
    pub(super) quantifier: SetQuantifier,
    pub(super) negated: bool,
}

impl Mark {
    // UNKNOWN alone doesn't decide the result until input ends.
    pub(super) fn decisive(&self, comparison: Expr) -> (Expr, bool) {
        match self.quantifier {
            SetQuantifier::Any => (Expr::IsTrue(Box::new(comparison)), !self.negated),
            SetQuantifier::All => (Expr::IsFalse(Box::new(comparison)), self.negated),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct RightDemand {
    // A zero-width RHS still contributes rows. SINGLE checks rows, including rows
    // whose sole value is NULL. Relational APPLY keeps every such occurrence.
    pub(super) payload: std::ops::Range<usize>,
    pub(super) rows: RightRows,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum RightRows {
    FirstWitness,
    SecondRow,
    DecisiveComparison,
    All,
}

impl Consumer {
    pub(super) fn from_expr(expr: &Expr) -> Result<Option<(&Subquery, Self)>> {
        Ok(match expr {
            Expr::Exists(exists) => Some((
                &exists.subquery,
                Self::Exists {
                    negated: exists.negated,
                },
            )),
            Expr::ScalarSubquery(subquery) => Some((
                subquery,
                Self::Single {
                    at_most_one: at_most_one(&subquery.subquery),
                },
            )),
            Expr::InSubquery(in_subquery) => Some((
                &in_subquery.subquery,
                Self::Mark(Mark {
                    left: in_subquery_tuple_values(
                        &in_subquery.expr,
                        &in_subquery.subquery.subquery,
                    )?
                    .map_or_else(
                        || vec![in_subquery.expr.as_ref().clone()],
                        |values| values.into_owned(),
                    ),
                    comparison: Operator::Eq,
                    quantifier: SetQuantifier::Any,
                    negated: in_subquery.negated,
                }),
            )),
            Expr::SetComparison(comparison) => Some((
                &comparison.subquery,
                Self::Mark(Mark {
                    left: vec![comparison.expr.as_ref().clone()],
                    comparison: comparison.op,
                    quantifier: comparison.quantifier,
                    negated: false,
                }),
            )),
            _ => None,
        })
    }

    pub(super) fn right_demand(&self, width: usize) -> RightDemand {
        let (width, rows) = match self {
            Self::Exists { .. } => (0, RightRows::FirstWitness),
            Self::Single { .. } => (1, RightRows::SecondRow),
            Self::Mark(mark) => (mark.left.len(), RightRows::DecisiveComparison),
            Self::Apply(_) | Self::AsOf => (width, RightRows::All),
        };
        RightDemand {
            payload: 0..width,
            rows,
        }
    }
}

#[cfg_attr(feature = "recursive_protection", recursive::recursive)]
fn at_most_one(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Values(values) => values.values.len() <= 1,
        LogicalPlan::EmptyRelation(_) => true,
        LogicalPlan::Projection(projection) => at_most_one(&projection.input),
        LogicalPlan::Filter(filter) => at_most_one(&filter.input),
        LogicalPlan::SubqueryAlias(alias) => at_most_one(&alias.input),
        LogicalPlan::Aggregate(aggregate) => aggregate.group_expr.is_empty(),
        LogicalPlan::Window(window) => at_most_one(&window.input),
        LogicalPlan::Sort(sort) => {
            sort.fetch.is_some_and(|fetch| fetch <= 1) || at_most_one(&sort.input)
        }
        LogicalPlan::Limit(limit) => {
            matches!(limit.get_fetch_type(), Ok(FetchType::Literal(Some(0 | 1))))
                || at_most_one(&limit.input)
        }
        _ => false,
    }
}

#[derive(Debug, Default, Clone)]
pub(super) struct ExpressionUse {
    pub(super) root: usize,
    pub(super) path: Vec<usize>,
    pub(super) guards: Vec<(usize, Guard)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Guard {
    // WHEN predicates are reached after all previous comparisons were not TRUE.
    // A simple CASE also skips comparisons when its single evaluated base is NULL.
    CaseWhen(usize),
    CaseThen(usize),
    CaseElse,
    NullPrefix,
    FilterTrue,
    NotTrue,
    NotFalse,
    Opaque,
}

impl ExpressionUse {
    pub(super) fn guarded_by_case(&self) -> bool {
        self.guards.iter().any(|(_, guard)| {
            matches!(
                guard,
                Guard::CaseWhen(_) | Guard::CaseThen(_) | Guard::CaseElse
            )
        })
    }

    pub(super) fn child(&mut self, ordinal: usize, guard: Option<Guard>) {
        if let Some(guard) = guard {
            self.guards.push((self.path.len(), guard));
        }
        self.path.push(ordinal);
    }

    pub(super) fn leave_child(&mut self, guarded: bool) {
        self.path.pop();
        if guarded {
            self.guards.pop();
        }
    }
}

pub(super) fn prune_unreachable_case_branches(
    plan: LogicalPlan,
    config: &ConfigOptions,
) -> Result<LogicalPlan> {
    let config = Arc::new(config.clone());
    plan.transform_down_with_subqueries(|plan| {
        let names = NamePreserver::new(&plan);
        let LogicalPlan::Projection(mut projection) = plan else {
            return Ok(Transformed::no(plan));
        };
        let schema = projection.input.schema();
        let simplifier = ExprSimplifier::new(
            SimplifyContext::builder()
                .with_schema(Arc::clone(schema))
                .with_config_options(Arc::clone(&config))
                .build(),
        );
        let mut changed = false;
        for expr in &mut projection.expr {
            if !expr.exists(|child| Ok(matches!(child, Expr::Exists(_))))? {
                continue;
            }
            let name = names.save(expr);
            let rewritten = expr.clone().transform_down(|expr| {
                let Expr::Case(case) = &expr else {
                    return Ok(Transformed::no(expr));
                };
                if case.expr.is_some() {
                    return Ok(Transformed::no(expr));
                }
                let mut case = case.clone();
                for (when, _) in &mut case.when_then_expr {
                    // The constant simplifier may call functions. Only give it
                    // closed guards with a built-in totality proof.
                    if !when.exists(|child| Ok(matches!(child, Expr::Column(_))))?
                        && frontier::total(when, schema, false)?
                        && let Expr::Literal(value, _) =
                            simplifier.simplify((**when).clone())?
                    {
                        match value {
                            ScalarValue::Boolean(Some(true)) => {
                                **when = lit(true);
                                break;
                            }
                            ScalarValue::Boolean(_) | ScalarValue::Null => {
                                **when = lit(false)
                            }
                            _ => {}
                        }
                    }
                }
                let rewritten = prune_constant_case_branches(case, schema)?;
                if rewritten.transformed {
                    changed = true;
                    Ok(rewritten)
                } else {
                    Ok(Transformed::no(expr))
                }
            })?;
            *expr = name.restore(rewritten.data);
        }
        Ok(Transformed::new(
            LogicalPlan::Projection(projection),
            changed,
            TreeNodeRecursion::Continue,
        ))
    })
    .data()
}

// Without OFFSET, removing duplicates keeps emptiness. A join, filter or
// ordered/limited input may consume the values feeding it.
pub(super) fn prune_unused_exists_payloads(plan: LogicalPlan) -> Result<LogicalPlan> {
    plan.transform_up_with_subqueries(|plan| {
        let mut has_exists = false;
        plan.apply_expressions(|expr| {
            has_exists = expr.exists(|expr| Ok(matches!(expr, Expr::Exists(_))))?;
            Ok(if has_exists {
                TreeNodeRecursion::Stop
            } else {
                TreeNodeRecursion::Continue
            })
        })?;
        if !has_exists {
            return Ok(Transformed::no(plan));
        }
        plan.map_expressions(|expr| {
            expr.transform_up(|expr| {
                let Expr::Exists(mut exists) = expr else {
                    return Ok(Transformed::no(expr));
                };
                let mut input = &exists.subquery.subquery;
                let mut annotations = Vec::new();
                let mut has_unused_scalar = false;
                loop {
                    match input.as_ref() {
                        LogicalPlan::Projection(projection) => {
                            has_unused_scalar |= projection
                                .expr
                                .iter()
                                .any(Expr::contains_scalar_subquery);
                            if let Some(bindings) = projection.sql_bindings() {
                                annotations.push(bindings);
                            }
                            input = &projection.input;
                        }
                        LogicalPlan::SubqueryAlias(alias) => input = &alias.input,
                        LogicalPlan::Distinct(Distinct::All(source)) => input = source,
                        _ => break,
                    }
                }
                if !has_unused_scalar {
                    return Ok(Transformed::no(Expr::Exists(exists)));
                }
                exists.subquery.outer_ref_columns = input.all_out_ref_exprs();
                let mut input = Arc::clone(input);
                // Native mark joins require a qualified column on the RHS.
                if annotations.is_empty() {
                    input = Arc::new(LogicalPlan::Projection(Projection::try_new(
                        vec![lit(true)],
                        input,
                    )?));
                }
                for bindings in annotations.into_iter().rev() {
                    let mut projection = Projection::try_new(vec![lit(true)], input)?;
                    projection.set_sql_bindings(bindings.as_ref().clone());
                    input = Arc::new(LogicalPlan::Projection(projection));
                }
                exists.subquery.subquery = input;
                Ok(Transformed::yes(Expr::Exists(exists)))
            })
        })
    })
    .data()
}

pub(super) fn visit_children(
    expression: &Expr,
    mut visit: impl FnMut(&Expr, usize, Option<Guard>) -> Result<()>,
) -> Result<()> {
    match expression {
        Expr::Case(case) => {
            if let Some(base) = &case.expr {
                visit(base, 0, None)?;
            }
            let start = usize::from(case.expr.is_some());
            for (i, (when, then)) in case.when_then_expr.iter().enumerate() {
                visit(
                    when,
                    start + 2 * i,
                    (i > 0 || case.expr.is_some()).then_some(Guard::CaseWhen(i)),
                )?;
                visit(then, start + 2 * i + 1, Some(Guard::CaseThen(i)))?;
            }
            if let Some(otherwise) = &case.else_expr {
                visit(
                    otherwise,
                    start + 2 * case.when_then_expr.len(),
                    Some(Guard::CaseElse),
                )?;
            }
        }
        Expr::ScalarFunction(function) if function.func.evaluates_until_non_null() => {
            for (i, arg) in function.args.iter().enumerate() {
                visit(arg, i, (i > 0).then_some(Guard::NullPrefix))?;
            }
        }
        Expr::ScalarFunction(function) if function.func.short_circuits() => {
            let partition = function.func.conditional_arguments(&function.args);
            for (i, arg) in function.args.iter().enumerate() {
                let eager = partition.as_ref().is_some_and(|(eager, _)| {
                    eager.iter().any(|&a| std::ptr::eq(a, arg))
                });
                visit(arg, i, (!eager).then_some(Guard::Opaque))?;
            }
        }
        Expr::AggregateFunction(function)
            if let Some(filter) = &function.params.filter =>
        {
            let count = function.params.args.len();
            visit(filter, count, None)?;
            for (i, arg) in function.params.args.iter().enumerate() {
                visit(arg, i, Some(Guard::FilterTrue))?;
            }
            for (i, sort) in function.params.order_by.iter().enumerate() {
                visit(&sort.expr, count + 1 + i, Some(Guard::FilterTrue))?;
            }
        }
        Expr::BinaryExpr(binary)
            if binary.op == Operator::And || binary.op == Operator::Or =>
        {
            visit(&binary.left, 0, None)?;
            let guard = if binary.op == Operator::Or {
                Guard::NotTrue
            } else {
                Guard::NotFalse
            };
            visit(&binary.right, 1, Some(guard))?;
        }
        _ => {
            let guard =
                matches!(expression, Expr::Lambda(_) | Expr::HigherOrderFunction(_))
                    .then_some(Guard::Opaque);
            let mut ordinal = 0;
            expression.apply_children(|child| {
                visit(child, ordinal, guard)?;
                ordinal += 1;
                Ok(TreeNodeRecursion::Continue)
            })?;
        }
    }
    Ok(())
}

pub(super) struct SqlUseDemand {
    clause: SqlExpressionClause,
    position: usize,
    slot: usize,
    occurrences: Arc<[ExpressionUse]>,
}

impl std::fmt::Debug for SqlUseDemand {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqlUseDemand")
            .field("clause", &self.clause)
            .field("position", &self.position)
            .field("slot", &self.slot)
            .field("occurrences", &self.occurrences)
            .finish()
    }
}

pub(super) fn bind_sql_uses(
    annotations: &SqlBindingAnnotations,
) -> Result<Vec<SqlUseDemand>> {
    let slots = annotations
        .slots
        .iter()
        .enumerate()
        .map(|(root, slot)| {
            let mut usage = ExpressionUse {
                root,
                ..Default::default()
            };
            let mut occurrences = Vec::new();
            scalar_uses(&slot.expression, &mut usage, &mut occurrences)?;
            Ok(Arc::from(occurrences))
        })
        .collect::<Result<Vec<_>>>()?;
    annotations
        .uses
        .iter()
        .flat_map(|usage| usage.slots.iter().map(move |slot| (usage, *slot)))
        .map(|(usage, slot)| {
            let occurrences = slots.get(slot).ok_or_else(|| {
                datafusion_common::internal_datafusion_err!(
                    "missing SQL consumer slot {slot}"
                )
            })?;
            Ok(SqlUseDemand {
                clause: usage.clause,
                position: usage.position,
                slot,
                occurrences: Arc::clone(occurrences),
            })
        })
        .collect()
}

#[cfg_attr(feature = "recursive_protection", recursive::recursive)]
fn scalar_uses(
    expr: &Expr,
    usage: &mut ExpressionUse,
    occurrences: &mut Vec<ExpressionUse>,
) -> Result<()> {
    if matches!(expr, Expr::ScalarSubquery(_)) {
        occurrences.push(usage.clone());
    }
    visit_children(expr, |child, i, guard| {
        usage.child(i, guard);
        let result = scalar_uses(child, usage, occurrences);
        usage.leave_child(guard.is_some());
        result
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion_common::arrow::datatypes::DataType;
    use datafusion_expr::expr::{
        AggregateFunction, Case, SqlExpressionSlot, SqlExpressionUse,
    };
    use datafusion_expr::{
        ColumnarValue, EmptyRelation, LogicalPlanBuilder, ScalarFunctionArgs, ScalarUDF,
        ScalarUDFImpl, Signature, Volatility,
    };
    use datafusion_functions_aggregate::sum::sum_udaf;

    fn scalar() -> Result<Expr> {
        let empty = LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: true,
            schema: Arc::new(DFSchema::empty()),
        });
        let plan = LogicalPlan::Projection(Projection::try_new(
            vec![lit(7_i64)],
            Arc::new(empty),
        )?);
        Ok(Expr::ScalarSubquery(Subquery {
            subquery: Arc::new(plan),
            outer_ref_columns: Vec::new(),
            spans: Default::default(),
        }))
    }

    fn uses(expr: &Expr) -> Result<Vec<ExpressionUse>> {
        let mut occurrences = Vec::new();
        scalar_uses(expr, &mut ExpressionUse::default(), &mut occurrences)?;
        Ok(occurrences)
    }

    #[test]
    fn simple_case_reuses_base_and_nests_selections() -> Result<()> {
        let comparison = scalar()?;
        let expression = Expr::Case(Case::new(
            Some(Box::new(scalar()?)),
            vec![(
                Box::new(comparison.clone()),
                Box::new(Expr::Case(Case::new(
                    None,
                    vec![(Box::new(lit(false)), Box::new(comparison.clone()))],
                    Some(Box::new(comparison.clone())),
                ))),
            )],
            Some(Box::new(comparison)),
        ));
        let slots = uses(&expression)?;
        assert_eq!(
            slots
                .iter()
                .map(|slot| slot.guards.as_slice())
                .collect::<Vec<_>>(),
            [
                &[][..],
                &[(0, Guard::CaseWhen(0))],
                &[(0, Guard::CaseThen(0)), (1, Guard::CaseThen(0))],
                &[(0, Guard::CaseThen(0)), (1, Guard::CaseElse)],
                &[(0, Guard::CaseElse)],
            ],
        );
        assert_eq!(slots[0].path, vec![0]);
        Ok(())
    }

    #[test]
    fn aggregate_filter_demand_follows_each_original_sql_slot() -> Result<()> {
        let many = || {
            let plan =
                LogicalPlanBuilder::values(vec![vec![lit(7_i64)], vec![lit(8_i64)]])?
                    .build()?;
            Ok::<_, DataFusionError>(Expr::ScalarSubquery(Subquery {
                subquery: Arc::new(plan),
                outer_ref_columns: Vec::new(),
                spans: Default::default(),
            }))
        };
        let first = many()?;
        let second = many()?;
        let first = Expr::AggregateFunction(AggregateFunction::new_udf(
            sum_udaf(),
            vec![first],
            false,
            Some(Box::new(lit(false))),
            vec![],
            None,
        ));
        let second = Expr::AggregateFunction(AggregateFunction::new_udf(
            sum_udaf(),
            vec![second],
            false,
            Some(Box::new(lit(false))),
            vec![],
            None,
        ));
        assert_eq!(first, second);
        let annotations = SqlBindingAnnotations {
            slots: vec![
                SqlExpressionSlot {
                    expression: first.clone(),
                    scalars: vec![],
                },
                SqlExpressionSlot {
                    expression: second.clone(),
                    scalars: vec![],
                },
            ],
            uses: vec![
                SqlExpressionUse {
                    clause: SqlExpressionClause::Select,
                    position: 0,
                    expression: first.clone(),
                    slots: vec![0],
                },
                SqlExpressionUse {
                    clause: SqlExpressionClause::Select,
                    position: 1,
                    expression: second,
                    slots: vec![1],
                },
                SqlExpressionUse {
                    clause: SqlExpressionClause::OrderBy,
                    position: 0,
                    expression: first,
                    slots: vec![0],
                },
            ],
            ..Default::default()
        };
        let bound = bind_sql_uses(&annotations)?;
        assert_eq!(bound[0].occurrences[0].guards, vec![(0, Guard::FilterTrue)]);
        assert!(!Arc::ptr_eq(&bound[0].occurrences, &bound[1].occurrences));
        assert!(Arc::ptr_eq(&bound[0].occurrences, &bound[2].occurrences));
        Ok(())
    }

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct Conditional {
        signature: Signature,
        null_prefix: bool,
    }

    impl ScalarUDFImpl for Conditional {
        fn name(&self) -> &str {
            "coalesce"
        }

        fn signature(&self) -> &Signature {
            &self.signature
        }

        fn return_type(&self, _: &[DataType]) -> Result<DataType> {
            Ok(DataType::Int64)
        }

        fn invoke_with_args(&self, _: ScalarFunctionArgs) -> Result<ColumnarValue> {
            unreachable!("binding must not invoke the UDF")
        }

        fn short_circuits(&self) -> bool {
            true
        }

        fn conditional_arguments<'a>(
            &self,
            args: &'a [Expr],
        ) -> Option<(Vec<&'a Expr>, Vec<&'a Expr>)> {
            Some((vec![&args[0]], args[1..].iter().collect()))
        }

        fn evaluates_until_non_null(&self) -> bool {
            self.null_prefix
        }
    }

    #[test]
    fn function_selection_uses_the_contract_not_the_name() -> Result<()> {
        for (null_prefix, expected) in [(true, Guard::NullPrefix), (false, Guard::Opaque)]
        {
            let udf = ScalarUDF::new_from_impl(Conditional {
                signature: Signature::any(2, Volatility::Volatile),
                null_prefix,
            });
            let expr = udf.call(vec![scalar()?, scalar()?]);
            let slots = uses(&expr)?;
            assert_eq!(slots[0].path, vec![0]);
            assert!(slots[0].guards.is_empty());
            assert_eq!(slots[1].guards, vec![(0, expected)]);
        }
        Ok(())
    }
}
