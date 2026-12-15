// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use datafusion_common::tree_node::{Transformed, TransformedResult};
use datafusion_common::{JoinType, ScalarValue};
use datafusion_expr::expr::{SetQuantifier, in_subquery_tuple_values};
use datafusion_expr::expr_rewriter::NamePreserver;
use datafusion_expr::utils::at_most_one;
use datafusion_expr::{Distinct, Operator, Projection, lit};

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
}

#[derive(Debug, Default, Clone)]
pub(super) struct ExpressionUse {
    pub(super) root: usize,
    pub(super) path: Vec<usize>,
    pub(super) guard: Option<Guard>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Guard {
    Case,
    Other,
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
            // A NULL base skips even the first comparison in a simple CASE.
            let start = usize::from(case.expr.is_some());
            for (i, (when, then)) in case.when_then_expr.iter().enumerate() {
                visit(
                    when,
                    start + 2 * i,
                    (i > 0 || case.expr.is_some()).then_some(Guard::Case),
                )?;
                visit(then, start + 2 * i + 1, Some(Guard::Case))?;
            }
            if let Some(otherwise) = &case.else_expr {
                visit(
                    otherwise,
                    start + 2 * case.when_then_expr.len(),
                    Some(Guard::Case),
                )?;
            }
        }
        Expr::ScalarFunction(function) if function.func.evaluates_until_non_null() => {
            for (i, arg) in function.args.iter().enumerate() {
                visit(arg, i, (i > 0).then_some(Guard::Other))?;
            }
        }
        Expr::ScalarFunction(function) if function.func.short_circuits() => {
            let partition = function.func.conditional_arguments(&function.args);
            for (i, arg) in function.args.iter().enumerate() {
                let eager = partition.as_ref().is_some_and(|(eager, _)| {
                    eager.iter().any(|&a| std::ptr::eq(a, arg))
                });
                visit(arg, i, (!eager).then_some(Guard::Other))?;
            }
        }
        Expr::AggregateFunction(function)
            if let Some(filter) = &function.params.filter =>
        {
            let count = function.params.args.len();
            visit(filter, count, None)?;
            for (i, arg) in function.params.args.iter().enumerate() {
                visit(arg, i, Some(Guard::Other))?;
            }
            for (i, sort) in function.params.order_by.iter().enumerate() {
                visit(&sort.expr, count + 1 + i, Some(Guard::Other))?;
            }
        }
        Expr::BinaryExpr(binary)
            if binary.op == Operator::And || binary.op == Operator::Or =>
        {
            visit(&binary.left, 0, None)?;
            visit(&binary.right, 1, Some(Guard::Other))?;
        }
        _ => {
            let guard =
                matches!(expression, Expr::Lambda(_) | Expr::HigherOrderFunction(_))
                    .then_some(Guard::Other);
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

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion_common::arrow::datatypes::DataType;
    use datafusion_expr::expr::Case;
    use datafusion_expr::{
        ColumnarValue, LogicalPlanBuilder, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl,
        Signature, Volatility,
    };

    fn scalar() -> Result<Expr> {
        let plan = LogicalPlanBuilder::empty(true)
            .project(vec![lit(7_i64)])?
            .build()?;
        Ok(Expr::ScalarSubquery(Subquery {
            subquery: Arc::new(plan),
            outer_ref_columns: Vec::new(),
            spans: Default::default(),
        }))
    }

    fn uses(expr: Expr) -> Result<Vec<ExpressionUse>> {
        let plan = LogicalPlanBuilder::empty(true)
            .project(vec![expr])?
            .build()?;
        Ok(BindingIndex::build(&plan)?
            .dependencies
            .into_iter()
            .map(|dependency| dependency.usage)
            .collect())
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
            Some(Box::new(
                ScalarUDF::new_from_impl(Conditional {
                    signature: Signature::any(2, Volatility::Volatile),
                    null_prefix: true,
                })
                .call(vec![lit(1_i64), comparison]),
            )),
        ));
        let slots = uses(expression + scalar()?)?;
        assert_eq!(
            slots
                .iter()
                .map(|slot| (slot.path.as_slice(), slot.guard))
                .collect::<Vec<_>>(),
            [
                (&[0, 0][..], None),
                (&[0, 1], Some(Guard::Case)),
                (&[0, 2, 1], Some(Guard::Case)),
                (&[0, 2, 2], Some(Guard::Case)),
                (&[0, 3, 1], Some(Guard::Case)),
                (&[1], None),
            ],
        );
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
            (!self.null_prefix).then(|| (vec![&args[1]], vec![&args[0]]))
        }

        fn evaluates_until_non_null(&self) -> bool {
            self.null_prefix
        }
    }

    #[test]
    fn function_selection_uses_the_contract_not_the_name() -> Result<()> {
        for (null_prefix, expected) in [
            (true, [None, Some(Guard::Other)]),
            (false, [Some(Guard::Other), None]),
        ] {
            let udf = ScalarUDF::new_from_impl(Conditional {
                signature: Signature::any(2, Volatility::Volatile),
                null_prefix,
            });
            let expr = udf.call(vec![scalar()?, scalar()?]);
            let slots = uses(expr)?;
            assert_eq!([slots[0].guard, slots[1].guard], expected);
        }
        Ok(())
    }
}
