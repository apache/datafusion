// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! [`Analyzer`] and [`AnalyzerRule`]

use std::fmt::Debug;
use std::sync::Arc;

use log::debug;

use datafusion_common::Result;
use datafusion_common::config::ConfigOptions;
use datafusion_common::float_semantics::has_float_leaf;
use datafusion_common::instant::Instant;
use datafusion_common::tree_node::{
    Transformed, TransformedResult, TreeNode, TreeNodeRecursion,
};
use datafusion_expr::expr_rewriter::FunctionRewrite;
use datafusion_expr::set_operation::SetOperation;
use datafusion_expr::{Distinct, Expr, FetchType, InvariantLevel, LogicalPlan, SkipType};

use crate::analyzer::resolve_grouping_function::ResolveGroupingFunction;
use crate::analyzer::type_coercion::TypeCoercion;
use crate::top_down_decorrelation::{TopDownDecorrelation, inline_correlated_ctes};
use crate::utils::log_plan;

use self::function_rewrite::ApplyFunctionRewrites;

pub mod function_rewrite;
pub mod resolve_grouping_function;
pub mod type_coercion;

/// [`AnalyzerRule`]s transform [`LogicalPlan`]s in some way to make
/// the plan valid prior to the rest of the DataFusion optimization process.
///
/// `AnalyzerRule`s are different than an [`OptimizerRule`](crate::OptimizerRule)s
/// which must preserve the semantics of the `LogicalPlan`, while computing
/// results in a more optimal way.
///
/// For example, an `AnalyzerRule` may resolve [`Expr`]s into more specific
/// forms such as a subquery reference, or do type coercion to ensure the types
/// of operands are correct.
///
/// Use [`SessionState::add_analyzer_rule`] to register additional
/// `AnalyzerRule`s.
///
/// [`SessionState::add_analyzer_rule`]: https://docs.rs/datafusion/latest/datafusion/execution/session_state/struct.SessionState.html#method.add_analyzer_rule
pub trait AnalyzerRule: Debug {
    /// Rewrite `plan`
    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan>;

    /// A human readable name for this analyzer rule
    fn name(&self) -> &str;
}

/// Rule-based Analyzer for [`LogicalPlan`]s.
///
/// Applies [`FunctionRewrite`]s and [`AnalyzerRule`]s to transform a
/// [`LogicalPlan`] in preparation for execution.
///
/// For example, the `Analyzer` applies type coercion to ensure the types of
/// operands match the types required by functions.
///
/// # Built-in Analyzer Rules
///
/// The Analyzer first applies any [`FunctionRewrite`]s added with
/// [`Self::add_function_rewrite`].
///
/// The rules are applied in the following order. Note: the list may change
/// between releases.
///
/// | rule (name in EXPLAIN plan) | struct name                 | summary                                                                   |
/// | --------------------------- | --------------------------- | ------------------------------------------------------------------------- |
/// | `resolve_grouping_function` | [`ResolveGroupingFunction`] | Rewrites `GROUPING(...)` into expressions over the internal grouping id.  |
/// | `type_coercion`             | [`TypeCoercion`]            | Adds implicit casts so operators and functions receive valid input types. |
#[derive(Clone, Debug)]
pub struct Analyzer {
    /// Expr --> Function writes to apply prior to analysis passes
    pub function_rewrites: Vec<Arc<dyn FunctionRewrite + Send + Sync>>,
    /// All rules to apply
    pub rules: Vec<Arc<dyn AnalyzerRule + Send + Sync>>,
}

impl Default for Analyzer {
    fn default() -> Self {
        Self::new()
    }
}

impl Analyzer {
    /// Create a new analyzer using the [built-in rules](Self#built-in-analyzer-rules)
    pub fn new() -> Self {
        let rules: Vec<Arc<dyn AnalyzerRule + Send + Sync>> = vec![
            Arc::new(ResolveGroupingFunction::new()),
            Arc::new(TypeCoercion::new()),
        ];
        Self::with_rules(rules)
    }

    /// Create a new analyzer with the given rules
    pub fn with_rules(rules: Vec<Arc<dyn AnalyzerRule + Send + Sync>>) -> Self {
        Self {
            function_rewrites: vec![],
            rules,
        }
    }

    /// Add a function rewrite rule
    pub fn add_function_rewrite(
        &mut self,
        rewrite: Arc<dyn FunctionRewrite + Send + Sync>,
    ) {
        self.function_rewrites.push(rewrite);
    }

    /// return the list of function rewrites in this analyzer
    pub fn function_rewrites(&self) -> &[Arc<dyn FunctionRewrite + Send + Sync>] {
        &self.function_rewrites
    }

    /// Analyze the logical plan by applying analyzer rules, and
    /// do necessary check and fail the invalid plans
    pub fn execute_and_check<F>(
        &self,
        plan: LogicalPlan,
        config: &ConfigOptions,
        mut observer: F,
    ) -> Result<LogicalPlan>
    where
        F: FnMut(&LogicalPlan, &dyn AnalyzerRule),
    {
        // verify the logical plan required invariants at the start, before analyzer
        plan.check_invariants(InvariantLevel::Always)
            .map_err(|e| e.context("Invalid input plan passed to Analyzer"))?;

        let start_time = Instant::now();
        let mut new_plan = plan;

        // Create an analyzer pass that rewrites `Expr`s to function_calls, as
        // appropriate.
        //
        // Note this is run before all other rules since it rewrites based on
        // the argument types (List or Scalar), and TypeCoercion may cast the
        // argument types from Scalar to List.
        let expr_to_function: Option<Arc<dyn AnalyzerRule + Send + Sync>> =
            if self.function_rewrites.is_empty() {
                None
            } else {
                Some(Arc::new(ApplyFunctionRewrites::new(
                    self.function_rewrites.clone(),
                )))
            };
        let rules = expr_to_function.iter().chain(self.rules.iter());

        // TODO add common rule executor for Analyzer and Optimizer
        for rule in rules {
            new_plan = rule
                .analyze(new_plan, config)
                .map_err(|e| e.context(rule.name()))?;
            log_plan(rule.name(), &new_plan);
            observer(&new_plan, rule.as_ref());
        }

        if config.optimizer.enable_top_down_decorrelation
            && TopDownDecorrelation::applies(&new_plan)?
        {
            new_plan = TopDownDecorrelation.analyze(new_plan, config)?;
            observer(&new_plan, &TopDownDecorrelation);
        } else if !config.optimizer.enable_top_down_decorrelation {
            TopDownDecorrelation::check_legacy_bindings(&new_plan)?;
            new_plan = inline_correlated_ctes(new_plan)?;
        }

        let time_zone = config.execution.time_zone.as_ref().map(|tz| tz.as_str());
        new_plan = lower_set_operations(
            new_plan,
            time_zone,
            config.optimizer.enable_top_down_decorrelation,
        )?;

        // verify at the end, after the last LP analyzer pass, that the plan is executable.
        new_plan
            .check_invariants(InvariantLevel::Executable)
            .map_err(|e| e.context("Invalid (non-executable) plan after Analyzer"))?;

        log_plan("Final analyzed plan", &new_plan);
        debug!("Analyzer took {} ms", start_time.elapsed().as_millis());
        Ok(new_plan)
    }
}

fn lower_set_operations(
    plan: LogicalPlan,
    time_zone: Option<&str>,
    use_unique_left: bool,
) -> Result<LogicalPlan> {
    let mut has_sets = false;
    plan.apply_with_subqueries(|plan| {
        has_sets = set_operation(plan).is_some();
        Ok(if has_sets {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    })?;
    if !has_sets {
        return Ok(plan);
    }
    plan.transform_down_with_subqueries(|plan| {
        plan.map_expressions(|expr| {
            expr.transform_up(|mut expr| {
                let (subquery, existence_only) = match &mut expr {
                    Expr::Exists(exists) => (&mut exists.subquery, true),
                    Expr::InSubquery(in_subquery) => (&mut in_subquery.subquery, false),
                    _ => return Ok(Transformed::no(expr)),
                };
                let mut input = subquery.subquery.as_ref();
                if existence_only {
                    // Only EXISTS can discard these wrappers. A membership
                    // value can still need their output expressions and names.
                    while let Some(inner) = membership_input(input, true) {
                        input = inner;
                    }
                }
                let membership = input.clone().transform_down(|plan| {
                    if let Some(set) = set_operation(&plan)
                        && plan.exists(|node| Ok(node.contains_outer_reference()))?
                        && let Some(membership) = set.lower_for_membership(time_zone)?
                    {
                        return Ok(Transformed::complete(membership));
                    }
                    let descend =
                        !existence_only && membership_input(&plan, false).is_some();
                    Ok(Transformed::new(
                        plan,
                        false,
                        if descend {
                            TreeNodeRecursion::Continue
                        } else {
                            TreeNodeRecursion::Stop
                        },
                    ))
                })?;
                if membership.transformed {
                    subquery.subquery = Arc::new(membership.data);
                    return Ok(Transformed::yes(expr));
                }
                Ok(Transformed::no(expr))
            })
        })
    })?
    .data
    .transform_up_with_subqueries(|plan| {
        let Some(set) = set_operation(&plan) else {
            return Ok(Transformed::no(plan));
        };
        let correlated = plan.exists(|node| Ok(node.contains_outer_reference()))?;
        if (correlated
            || use_unique_left
                && plan
                    .schema()
                    .fields()
                    .iter()
                    .all(|f| !has_float_leaf(f.data_type())))
            && let Some(membership) = set.lower_unique_left(time_zone)?
        {
            return Ok(Transformed::yes(membership));
        }
        if correlated {
            return datafusion_common::not_impl_err!(
                "correlated INTERSECT ALL / EXCEPT ALL requires per-binding set planning"
            );
        }
        Ok(Transformed::yes(set.lower(time_zone)?))
    })
    .data()
}

// Membership lowering preserves the set of values and can change their
// multiplicities. Only descend through operators that cannot observe that
// difference for this consumer or evaluate new fallible expressions on it.
fn membership_input(plan: &LogicalPlan, existence_only: bool) -> Option<&LogicalPlan> {
    match plan {
        LogicalPlan::Limit(limit)
            if matches!(limit.get_skip_type(), Ok(SkipType::Literal(0)))
                && match limit.get_fetch_type() {
                    Ok(FetchType::Literal(None)) => true,
                    Ok(FetchType::Literal(Some(fetch))) => existence_only && fetch != 0,
                    _ => false,
                } =>
        {
            Some(&limit.input)
        }
        LogicalPlan::Sort(sort)
            if sort.fetch.is_none_or(|fetch| existence_only && fetch != 0)
                && sort
                    .expr
                    .iter()
                    .all(|sort| is_column_or_literal(&sort.expr)) =>
        {
            Some(&sort.input)
        }
        LogicalPlan::Projection(projection)
            if projection.expr.iter().all(is_column_or_literal) =>
        {
            Some(&projection.input)
        }
        LogicalPlan::SubqueryAlias(alias) => Some(&alias.input),
        LogicalPlan::Distinct(Distinct::All(input)) => Some(input),
        _ => None,
    }
}

fn is_column_or_literal(mut expr: &Expr) -> bool {
    while let Expr::Alias(alias) = expr {
        expr = &alias.expr;
    }
    matches!(expr, Expr::Column(_) | Expr::Literal(..))
}

fn set_operation(plan: &LogicalPlan) -> Option<&SetOperation> {
    if let LogicalPlan::Extension(extension) = plan {
        extension.node.as_any().downcast_ref()
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::Analyzer;
    use datafusion_common::test_util::documented_rule_names;

    /// Verifies the rule table in the [`Analyzer`] docs matches the rules
    /// (and their order) returned by [`Analyzer::new`]
    #[test]
    fn analyzer_rules_match_documented_order() {
        let rules: Vec<_> = Analyzer::new()
            .rules
            .iter()
            .map(|rule| rule.name().to_string())
            .collect();

        let documented = documented_rule_names(
            include_str!("mod.rs"),
            "/// # Built-in Analyzer Rules",
        );

        assert_eq!(documented, rules);
    }
}
