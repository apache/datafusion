// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use datafusion_common::tree_node::{Transformed, TransformedResult};
use datafusion_common::{JoinType, ScalarValue};
use datafusion_expr::dependent_scalar::ScalarCapture;
use datafusion_expr::expr::{SetQuantifier, in_subquery_tuple_values};
use datafusion_expr::expr_rewriter::NamePreserver;
use datafusion_expr::utils::at_most_one;
use datafusion_expr::{Distinct, ExprSchemable, Operator, Projection, lit};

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
    // A TRUE witness decides ANY. A FALSE comparison decides ALL. Preserve
    // UNKNOWN until the caller knows whether the result is used as a filter.
    pub(super) fn decisive(&self, comparison: Expr) -> (Expr, bool) {
        match self.quantifier {
            SetQuantifier::Any => (comparison, !self.negated),
            SetQuantifier::All => (Expr::Not(Box::new(comparison)), self.negated),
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

// The join's marker is nullable even for a two-valued predicate. Use the
// original probe and subquery fields before replacing either operand.
pub(super) fn two_valued_mark(expr: &Expr, input: &DFSchema) -> Result<bool> {
    Ok(matches!(expr, Expr::Exists(_) | Expr::InSubquery(_)) && !expr.nullable(input)?)
}

#[derive(Debug, Default, Clone)]
pub(super) struct ExpressionUse {
    pub(super) root: usize,
    pub(super) path: Vec<usize>,
    pub(super) context: ExprContext,
    pub(super) outer_projection: Option<ProjectionUse>,
}

#[derive(Debug, Clone)]
pub(super) struct ProjectionUse {
    pub(super) input_schema: DFSchemaRef,
    pub(super) whole_item: bool,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) enum ExprContext {
    #[default]
    Direct,
    FilterConjunct,
    FilterDisjunct,
    EagerArgument,
    Guarded,
}

fn constant_guard(
    predicate: &Expr,
    schema: &DFSchemaRef,
    config: &Arc<ConfigOptions>,
) -> Result<Option<bool>> {
    // The constant simplifier may call functions. Only give it closed
    // guards with a built-in totality proof.
    if predicate.any_column_refs() || !frontier::total(predicate, schema, false)? {
        return Ok(None);
    }
    let simplifier = ExprSimplifier::new(
        SimplifyContext::builder()
            .with_schema(Arc::clone(schema))
            .with_config_options(Arc::clone(config))
            .build(),
    );
    Ok(match simplifier.simplify(predicate.clone())? {
        Expr::Literal(ScalarValue::Boolean(value), _) => Some(value.unwrap_or(false)),
        Expr::Literal(ScalarValue::Null, _) => Some(false),
        _ => None,
    })
}

fn prune_empty_mark(
    expr: Expr,
    config: &Arc<ConfigOptions>,
) -> Result<Transformed<Expr>> {
    let Some((query, on_empty)) = ScalarCapture::comparison_on_empty(&expr) else {
        return Ok(Transformed::no(expr));
    };
    if query.outer_ref_columns.is_empty() {
        return Ok(Transformed::no(expr));
    }
    // With no rows to compare, neither the probe nor a projected scalar is needed.
    let mut input = query.subquery.as_ref();
    loop {
        input = match input {
            LogicalPlan::Projection(p) => &p.input,
            LogicalPlan::SubqueryAlias(alias) => &alias.input,
            LogicalPlan::EmptyRelation(empty) if !empty.produce_one_row => break,
            LogicalPlan::Filter(filter) => {
                if constant_guard(&filter.predicate, filter.input.schema(), config)?
                    == Some(false)
                {
                    break;
                }
                &filter.input
            }
            _ => return Ok(Transformed::no(expr)),
        };
    }
    Ok(Transformed::yes(lit(on_empty)))
}

pub(super) fn prune_unreachable_expressions(
    plan: LogicalPlan,
    config: &ConfigOptions,
) -> Result<LogicalPlan> {
    prune_subtree(plan, &Arc::new(config.clone())).data()
}

#[cfg_attr(feature = "recursive_protection", recursive::recursive)]
fn prune_subtree(
    plan: LogicalPlan,
    config: &Arc<ConfigOptions>,
) -> Result<Transformed<LogicalPlan>> {
    let names = NamePreserver::new(&plan);
    let projection_input = match &plan {
        LogicalPlan::Projection(p) => Some(Arc::clone(p.input.schema())),
        _ => None,
    };
    let pruned = plan.map_expressions(|expr| {
        let name = names.save(&expr);
        let case_input = match &projection_input {
            Some(schema)
                if expr.exists(|child| Ok(matches!(child, Expr::Exists(_))))? =>
            {
                Some(schema)
            }
            _ => None,
        };
        let rewritten = expr.transform_down(|expr| {
            let (Expr::Case(case), Some(schema)) = (&expr, case_input) else {
                return prune_empty_mark(expr, config);
            };
            if case.expr.is_some() {
                return Ok(Transformed::no(expr));
            }
            let mut case = case.clone();
            for (when, _) in &mut case.when_then_expr {
                if let Some(truth) = constant_guard(when, schema, config)? {
                    **when = lit(truth);
                    if truth {
                        break;
                    }
                }
            }
            let rewritten = prune_constant_case_branches(case, schema)?;
            if rewritten.transformed {
                Ok(rewritten)
            } else {
                Ok(Transformed::no(expr))
            }
        })?;
        Ok(rewritten.update_data(|expr| name.restore(expr)))
    })?;
    // Drop unused expressions before entering their subqueries. A parent
    // projection can still carry the old nullability through a sort or alias.
    let mut input_schema_changed = false;
    let pruned = pruned
        .transform_data(|plan| plan.map_subqueries(|child| prune_subtree(child, config)))?
        .transform_data(|plan| {
            plan.map_children(|child| {
                let before = Arc::clone(child.schema());
                let child = prune_subtree(child, config)?;
                input_schema_changed |=
                    child.transformed && &before != child.data.schema();
                Ok(child)
            })
        })?;
    if input_schema_changed {
        pruned.map_data(LogicalPlan::recompute_schema)
    } else {
        Ok(pruned)
    }
}

pub(super) fn prepare_subquery_inputs(plan: LogicalPlan) -> Result<LogicalPlan> {
    plan.transform_up_with_subqueries(|mut plan| {
        let changed = if let LogicalPlan::Aggregate(aggregate) = &mut plan {
            frontier::aggregate::prepare_group_input(aggregate)?
        } else {
            false
        };
        // Without OFFSET, removing duplicates keeps emptiness. A join, filter or
        // ordered/limited input may consume the values feeding it.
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
            return Ok(Transformed::new_transformed(plan, changed));
        }
        let mut transformed = plan.map_expressions(|expr| {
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
        })?;
        transformed.transformed |= changed;
        Ok(transformed)
    })
    .data()
}

impl ExprContext {
    pub(super) fn root(plan: &LogicalPlan) -> Self {
        if let LogicalPlan::Filter(filter) = plan
            && let Expr::BinaryExpr(binary) = &filter.predicate
        {
            match binary.op {
                Operator::And => return Self::FilterConjunct,
                Operator::Or => return Self::FilterDisjunct,
                _ => {}
            }
        }
        Self::Direct
    }

    pub(super) fn guarded(self) -> bool {
        matches!(self, Self::Guarded | Self::FilterDisjunct)
    }

    // The predicate rule follows AND and OR from the filter root. A comparison
    // or a conditional operator starts a value expression instead.
    pub(super) fn child_contexts(
        self,
        expression: &Expr,
    ) -> impl Fn(usize) -> Self + use<> {
        enum Children {
            Uniform(ExprContext),
            OnlyEager(usize),
            ByArgument(Vec<ExprContext>),
        }
        let children = match expression {
            Expr::BinaryExpr(binary)
                if matches!(self, Self::FilterConjunct | Self::FilterDisjunct)
                    && matches!(binary.op, Operator::And | Operator::Or) =>
            {
                Children::Uniform(if binary.op == Operator::Or {
                    Self::FilterDisjunct
                } else {
                    self
                })
            }
            _ if self.guarded() => Children::Uniform(Self::Guarded),
            // In a simple CASE a NULL base skips even the first comparison.
            Expr::Case(_) => Children::OnlyEager(0),
            Expr::BinaryExpr(binary)
                if matches!(binary.op, Operator::And | Operator::Or) =>
            {
                Children::OnlyEager(0)
            }
            Expr::ScalarFunction(function)
                if function.func.evaluates_until_non_null() =>
            {
                Children::OnlyEager(0)
            }
            Expr::ScalarFunction(function) if function.func.short_circuits() => {
                let partition = function.func.conditional_arguments(&function.args);
                let contexts = function
                    .args
                    .iter()
                    .map(|arg| {
                        if partition.as_ref().is_some_and(|(eager, _)| {
                            eager.iter().any(|&a| std::ptr::eq(a, arg))
                        }) {
                            Self::EagerArgument
                        } else {
                            Self::Guarded
                        }
                    })
                    .collect();
                Children::ByArgument(contexts)
            }
            Expr::AggregateFunction(function) if function.params.filter.is_some() => {
                Children::OnlyEager(function.params.args.len())
            }
            Expr::Lambda(_) | Expr::HigherOrderFunction(_) => {
                Children::Uniform(Self::Guarded)
            }
            _ if self == Self::FilterConjunct => Children::Uniform(Self::EagerArgument),
            _ => Children::Uniform(self),
        };
        move |ordinal| match &children {
            Children::Uniform(context) => *context,
            Children::OnlyEager(i) if ordinal == *i => Self::EagerArgument,
            Children::ByArgument(contexts) => contexts[ordinal],
            _ => Self::Guarded,
        }
    }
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
                .map(|slot| (slot.path.as_slice(), slot.context))
                .collect::<Vec<_>>(),
            [
                (&[0, 0][..], ExprContext::EagerArgument),
                (&[0, 1], ExprContext::Guarded),
                (&[0, 2, 1], ExprContext::Guarded),
                (&[0, 2, 2], ExprContext::Guarded),
                (&[0, 3, 1], ExprContext::Guarded),
                (&[1], ExprContext::Direct),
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
            (true, [ExprContext::EagerArgument, ExprContext::Guarded]),
            (false, [ExprContext::Guarded, ExprContext::EagerArgument]),
        ] {
            let udf = ScalarUDF::new_from_impl(Conditional {
                signature: Signature::any(2, Volatility::Volatile),
                null_prefix,
            });
            let expr = udf.call(vec![scalar()?, scalar()?]);
            let slots = uses(expr)?;
            assert_eq!([slots[0].context, slots[1].context], expected);
        }
        Ok(())
    }
}
