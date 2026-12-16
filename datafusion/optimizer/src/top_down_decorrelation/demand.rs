// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use datafusion_common::tree_node::{Transformed, TransformedResult, TreeNodeRewriter};
use datafusion_common::{DFSchema, NullEquality, Spans, internal_datafusion_err};
use datafusion_expr::dependent_scalar::{DependentScalar, ScalarCapture};
use datafusion_expr::expr::{Exists, InSubquery, SetComparison};
use datafusion_expr::expr_rewriter::NamePreserver;
use datafusion_expr::table_function_expansion::TableFunctionExpansion;
use datafusion_expr::utils::{at_most_one, split_conjunction};
use datafusion_expr::{LogicalPlanBuilder, MaterializedCteBuilder, lit, scalar_subquery};

use super::*;
use crate::decorrelate::partitionable_equality;
use crate::utils::is_repeatable;

pub(super) fn lower_dependents(plan: LogicalPlan) -> Result<LogicalPlan> {
    plan.rewrite_with_subqueries(&mut LowerDependents::default())
        .data()
}

#[derive(Default)]
struct LowerDependents {
    captures: Vec<Vec<Expr>>,
    outputs: Vec<frontier::ForwardedColumns>,
}

#[derive(Clone, Copy, Default)]
struct ExpressionPlacement {
    in_filter: bool,
    whole_item: bool,
    may_be_skipped: bool,
}

impl TreeNodeRewriter for LowerDependents {
    type Node = LogicalPlan;

    fn f_down(&mut self, node: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
        let columns = self
            .outputs
            .last()
            .unwrap_or(&frontier::ForwardedColumns::All);
        self.outputs.push(columns.for_input(&node));
        if let LogicalPlan::Subquery(query) = &node {
            self.captures.push(query.outer_ref_columns.clone());
        }
        Ok(Transformed::no(node))
    }

    fn f_up(&mut self, node: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
        self.outputs.pop();
        if matches!(node, LogicalPlan::Subquery(_)) {
            self.captures.pop();
            return Ok(Transformed::no(node));
        }
        let enclosing = self.captures.last().map_or(&[][..], Vec::as_slice);
        let input = match &node {
            LogicalPlan::Projection(projection) => &projection.input,
            LogicalPlan::Filter(filter) => &filter.input,
            _ => {
                return match node {
                    LogicalPlan::Aggregate(aggregate) => {
                        localize_aggregate_demands(aggregate, enclosing)
                    }
                    LogicalPlan::Sort(sort) => localize_sort_demands(sort, enclosing),
                    LogicalPlan::Window(window) => {
                        localize_window_demands(window, enclosing)
                    }
                    LogicalPlan::Join(ref join) => lateral_values_demands(join),
                    _ => Ok(Transformed::no(node)),
                };
            }
        };
        let input = Arc::clone(input);
        let projection_item = matches!(node, LogicalPlan::Projection(_));
        let columns = self
            .outputs
            .last()
            .unwrap_or(&frontier::ForwardedColumns::All);
        let mut slot = 0;
        let context = ExprContext::root(&node);
        let names = NamePreserver::new(&node);
        node.map_expressions(|expr| {
            let placement = ExpressionPlacement {
                in_filter: !projection_item,
                whole_item: projection_item,
                may_be_skipped: projection_item && !columns.contains(slot),
            };
            slot += 1;
            let name = names.save(&expr);
            Ok(lower(expr, &input, context, placement, enclosing)?
                .update_data(|expr| name.restore(expr)))
        })
    }
}

fn is_dependent_call(expr: &Expr) -> bool {
    matches!(expr, Expr::ScalarFunction(call) if call.func.inner().is::<DependentScalar>())
}

fn has_declared_unbounded_stream(plan: &LogicalPlan) -> Result<bool> {
    plan.exists(|node| {
        Ok(matches!(node, LogicalPlan::TableScan(scan)
            if scan.source.declares_unbounded_stream()))
    })
}

fn requires_bound_predicate(
    plan: &LogicalPlan,
    placement: ExpressionPlacement,
) -> Result<bool> {
    if frontier::ordered::has_ordered(plan)?
        || placement.may_be_skipped && frontier::reads_provider(plan)?
    {
        return Ok(true);
    }
    plan.exists(|node| {
        // A volatile calculation below the correlation belongs to the
        // independent input. Above it, each request can see a different value.
        if node.expressions().iter().any(Expr::is_volatile)
            && node.exists(|input| Ok(input.contains_outer_reference()))?
        {
            return Ok(true);
        }
        let LogicalPlan::Aggregate(aggregate) = node else {
            return Ok(false);
        };
        // An ungrouped aggregate returns a row even for a missing binding.
        // The ordinary pull-up through GROUP BY needs a partitioning equality.
        if aggregate.group_expr.is_empty()
            || aggregate
                .group_expr
                .iter()
                .any(|expr| matches!(expr, Expr::GroupingSet(_)))
        {
            return Ok(true);
        }
        aggregate.input.exists(|input| {
            let LogicalPlan::Filter(filter) = input else {
                return Ok(false);
            };
            Ok(split_conjunction(&filter.predicate)
                .into_iter()
                .any(|expr| {
                    expr.contains_outer()
                        && partitionable_equality(expr, filter.input.schema())
                            != Some(NullEquality::NullEqualsNothing)
                }))
        })
    })
}

#[cfg_attr(feature = "recursive_protection", recursive::recursive)]
fn lower(
    expr: Expr,
    input: &LogicalPlan,
    context: ExprContext,
    placement: ExpressionPlacement,
    enclosing: &[Expr],
) -> Result<Transformed<Expr>> {
    // A mark can take a scalar probe. Bind it where its input and guard
    // are still available, before the mark becomes a join condition.
    let two_valued =
        !placement.in_filter && consumer::two_valued_mark(&expr, input.schema())?;
    let child_contexts = context.child_contexts(&expr);
    let child_placement = ExpressionPlacement {
        whole_item: placement.whole_item && matches!(expr, Expr::Alias(_)),
        ..placement
    };
    let mut ordinal = 0;
    let mut lowered = expr.map_children(|child| {
        let child_context = child_contexts(ordinal);
        ordinal += 1;
        lower(child, input, child_context, child_placement, enclosing)
    })?;
    let expr = &lowered.data;
    if let Expr::Exists(exists) = expr
        && let Some(result) =
            lower_exists(expr, exists, input, context, placement, enclosing)?
    {
        return Ok(Transformed::yes(result));
    }
    if let Expr::InSubquery(InSubquery {
        subquery,
        expr: probe,
        ..
    })
    | Expr::SetComparison(SetComparison {
        subquery,
        expr: probe,
        ..
    }) = expr
        && subquery.subquery.schema().fields().len() == 1
        && !probe.contains_outer()
    {
        let needs_binding = probe.exists(|e| Ok(is_dependent_call(e)))?
            || !subquery.outer_ref_columns.is_empty()
                && (forwards_capture(subquery, input, enclosing)
                    || !frontier::total_for_reuse(probe, input.schema())?
                    || requires_bound_predicate(&subquery.subquery, placement)?
                    || has_declared_unbounded_stream(&subquery.subquery)?
                    || frontier::needs_shared_mark_input(expr, input.schema())?
                    || context == ExprContext::Guarded
                        && !frontier::can_join_local_predicate(expr, input.schema())?);
        if needs_binding {
            let Some(result) = dependent(expr, subquery, input, enclosing)? else {
                return datafusion_common::not_impl_err!(
                    "No demand-preserving plan for this subquery comparison"
                );
            };
            lowered = Transformed::yes(result);
        }
    } else if let Expr::ScalarSubquery(subquery) = expr
        && !subquery.outer_ref_columns.is_empty()
    {
        if !context.guarded()
            && !matches!(input, LogicalPlan::Aggregate(_))
            && !forwards_capture(subquery, input, enclosing)
            && (!placement.may_be_skipped
                || !frontier::reads_provider(&subquery.subquery)?)
            && let Some(scalar) =
                frontier::equality::scalar_for_join(subquery, placement.whole_item)?
        {
            return Ok(scalar);
        }
        if let Some(result) = dependent(expr, subquery, input, enclosing)? {
            return Ok(Transformed::yes(result));
        }
    }
    if two_valued {
        Ok(Transformed::yes(lowered.data.is_true()))
    } else {
        Ok(lowered)
    }
}

fn forwards_capture(query: &Subquery, input: &LogicalPlan, enclosing: &[Expr]) -> bool {
    query.outer_ref_columns.iter().any(|capture| {
        matches!(capture, Expr::OuterReferenceColumn(field, column)
            if enclosing.contains(capture) && unique_capture(input.schema(), field, column).is_none())
    })
}

fn presence_input(input: LogicalPlan) -> Result<LogicalPlan> {
    LogicalPlanBuilder::from(input)
        .project(vec![lit(true)])?
        .limit(0, Some(1))?
        .build()
}

fn lower_exists(
    expr: &Expr,
    exists: &Exists,
    input: &LogicalPlan,
    context: ExprContext,
    placement: ExpressionPlacement,
    enclosing: &[Expr],
) -> Result<Option<Expr>> {
    let query = &exists.subquery;
    // An eager selector still needs an outer row. A mark join could open an
    // unused input or wait for EOF after the first match on a live stream.
    let conditional =
        matches!(context, ExprContext::Guarded | ExprContext::EagerArgument)
            || context == ExprContext::FilterDisjunct
                && frontier::ordered::has_ordered(&query.subquery)?;
    let needs_binding = !query.outer_ref_columns.is_empty()
        && (forwards_capture(query, input, enclosing)
            || requires_bound_predicate(&query.subquery, placement)?
            || at_most_one(input) && has_declared_unbounded_stream(&query.subquery)?);
    if !conditional && !needs_binding {
        return Ok(None);
    }
    let scalar = if query.outer_ref_columns.is_empty()
        && query.subquery.all_out_ref_exprs().is_empty()
    {
        let input = presence_input(query.subquery.as_ref().clone())?;
        Expr::ScalarSubquery(
            Subquery {
                subquery: Arc::new(input),
                ..query.clone()
            }
            .with_scalar_occurrence()?,
        )
    } else if let Some(scalar) = dependent(expr, query, input, enclosing)? {
        scalar
    } else if !conditional
        && !placement.may_be_skipped
        && let LogicalPlan::Limit(limit) = query.subquery.as_ref()
        && frontier::ordered::slice_bounds(limit)?.is_none()
    {
        // The legacy rule keeps the correlated filter below a dynamic
        // slice, so EXPLAIN can still show the original plan.
        return Ok(None);
    } else {
        return datafusion_common::not_impl_err!(
            "No demand-preserving plan for this EXISTS subquery"
        );
    };
    // The scalar yields one non-null row on the first match, or a typed NULL
    // on an empty input. Test presence at the original point of use.
    Ok(Some(if exists.negated {
        Expr::IsNull(Box::new(scalar))
    } else {
        Expr::IsNotNull(Box::new(scalar))
    }))
}

fn bound_mark(
    mut expr: Expr,
    body: LogicalPlan,
    input: &LogicalPlan,
    args: &mut Vec<Expr>,
    defer_probe: bool,
) -> Result<LogicalPlan> {
    let (right, rows, has_candidate) =
        if at_most_one(input) && has_declared_unbounded_stream(&body)? {
            // The prefix projection runs on candidate rows. It can request
            // the scalar on its first row without waiting for EOF.
            (None, body, defer_probe.then(|| lit(true)))
        } else {
            // The mark and the probe's presence check must read the same candidates.
            let right = MaterializedCteBuilder::new("__datafusion_mark_input", body);
            let has_candidate = if defer_probe {
                Some(scalar_subquery(Arc::new(presence_input(
                    right.scan().with_projection(&[])?.into(),
                )?)))
            } else {
                None
            };
            let scan = LogicalPlan::from(right.scan());
            let value =
                frontier::column_at(scan.schema(), 0).alias("__datafusion_mark_value");
            let rows = LogicalPlanBuilder::from(scan)
                .project(vec![value])?
                .build()?;
            (Some(right), rows, has_candidate)
        };
    let left =
        ScalarCapture::comparison_probe(&expr, input.schema(), args, has_candidate)?;
    let (Expr::InSubquery(InSubquery {
        expr: probe,
        subquery,
        ..
    })
    | Expr::SetComparison(SetComparison {
        expr: probe,
        subquery,
        ..
    })) = &mut expr
    else {
        return internal_err!("expected a membership or quantified comparison");
    };
    subquery.outer_ref_columns.clear();
    subquery.subquery = Arc::new(rows);
    let Some(right) = right else {
        *probe.as_mut() = scalar_subquery(Arc::new(left));
        return LogicalPlanBuilder::empty(true).project(vec![expr])?.build();
    };
    *probe.as_mut() = frontier::column_at(left.schema(), 0);
    let result = LogicalPlanBuilder::from(left)
        .project(vec![expr])?
        .build()?;
    Ok(right.build(result)?.into())
}

fn dependent(
    expr: &Expr,
    query: &Subquery,
    input: &LogicalPlan,
    enclosing: &[Expr],
) -> Result<Option<Expr>> {
    let predicate = !matches!(expr, Expr::ScalarSubquery(_));
    let mut slots = Vec::with_capacity(query.outer_ref_columns.len());
    for capture in &query.outer_ref_columns {
        let Expr::OuterReferenceColumn(field, column) = capture else {
            return Ok(None);
        };
        let argument = if let Some(slot) = unique_capture(input.schema(), field, column) {
            frontier::column_at(input.schema(), slot)
        } else if enclosing.contains(capture) {
            // The parent substitutes its own slot when it binds this call.
            capture.clone()
        } else {
            return Ok(None);
        };
        slots.push((capture, argument));
    }

    const MAX_CACHED_BINDINGS: usize = 4096;
    let mut repeatable = true;
    let mut snapshot_scan = false;
    let has_aggregate = has_aggregate(&query.subquery)?;
    let mut has_scalar_limit = false;
    let admissible = !query.subquery.exists(|node| {
        match node {
            LogicalPlan::Projection(_)
            | LogicalPlan::Filter(_)
            | LogicalPlan::SubqueryAlias(_)
            | LogicalPlan::EmptyRelation(_)
            | LogicalPlan::Values(_) => {}
            LogicalPlan::Extension(extension) => {
                if extension.node.as_any().is::<TableFunctionExpansion>() {
                    repeatable = false;
                } else if let Some(set) = set_operation(node) {
                    // Both arms run with the same captured values in the dependent body.
                    repeatable &= frontier::sets::total_set_comparisons(set);
                } else {
                    return Ok(true);
                }
            }
            LogicalPlan::Aggregate(aggregate) => {
                repeatable &=
                    frontier::aggregate::supports_aggregate(aggregate, true, false)?;
            }
            LogicalPlan::Sort(sort) => {
                has_scalar_limit |= !predicate && sort.fetch.is_some();
                repeatable = false;
            }
            LogicalPlan::Distinct(_) | LogicalPlan::Window(_) => {
                repeatable = false;
            }
            LogicalPlan::Limit(limit)
                if frontier::ordered::slice_bounds(limit)?.is_some() =>
            {
                has_scalar_limit |= !predicate && limit.fetch.is_some();
                repeatable = false;
            }
            LogicalPlan::TableScan(scan) => {
                let snapshot = scan.source.is_bounded_memory_scan();
                if has_aggregate
                    && !snapshot
                    && (!scan.filters.is_empty()
                        || scan.source.cte_work_table_name().is_some())
                {
                    return Ok(true);
                }
                snapshot_scan |= snapshot;
                repeatable &= snapshot && scan.filters.is_empty();
            }
            LogicalPlan::Unnest(_) if predicate => repeatable = false,
            LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(cte))
                if (predicate || !cte.body().all_out_ref_exprs().is_empty())
                    && !frontier::sharing::observable_cte(cte)? =>
            {
                repeatable = false
            }
            LogicalPlan::Join(_)
            | LogicalPlan::Union(_)
            | LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(_)) => {
                repeatable = false
            }
            _ => return Ok(true),
        }
        let input = node
            .inputs()
            .first()
            .map_or_else(|| node.schema(), |input| input.schema());
        for expr in node.expressions() {
            if expr.apply(|child| {
                if matches!(node, LogicalPlan::Projection(_) | LogicalPlan::Filter(_))
                    && (is_dependent_call(child)
                        || frontier::can_join_local_predicate(child, input)?
                        || predicate
                            && matches!(child, Expr::ScalarSubquery(scalar)
                            if frontier::can_repeat_scalar(scalar)?))
                {
                    repeatable = false;
                    return Ok(TreeNodeRecursion::Jump);
                }
                if subquery(child).is_some()
                    || matches!(child, Expr::OuterReferenceColumn(..))
                        && (matches!(
                            node,
                            LogicalPlan::Values(_) | LogicalPlan::TableScan(_)
                        ) || slots.iter().all(|(capture, _)| **capture != *child))
                {
                    return Ok(TreeNodeRecursion::Stop);
                }
                Ok(TreeNodeRecursion::Continue)
            })? == TreeNodeRecursion::Stop
            {
                return Ok(true);
            }
            if repeatable && !matches!(node, LogicalPlan::Aggregate(_)) {
                repeatable = frontier::total_for_reuse(&expr, input)?;
            }
        }
        Ok(false)
    })?;
    if !admissible {
        return Ok(None);
    }
    if has_scalar_limit
        && !supports_limited_inputs(&query.subquery, ReadRequirement::Scalar)?
    {
        return Ok(None);
    }
    let body = bind_body(query.subquery.as_ref().clone(), &slots)?;
    let mut args: Vec<_> = slots.into_iter().map(|(_, argument)| argument).collect();
    let body = match expr {
        Expr::ScalarSubquery(_) => body,
        Expr::Exists(_) => presence_input(body)?,
        Expr::InSubquery(InSubquery { expr: probe, .. })
        | Expr::SetComparison(SetComparison { expr: probe, .. }) => {
            repeatable &= is_repeatable(probe);
            let defer_probe = !frontier::total_for_reuse(probe, input.schema())?;
            bound_mark(expr.clone(), body, input, &mut args, defer_probe)?
        }
        _ => return internal_err!("expected a dependent subquery"),
    };
    let scalar = Subquery {
        subquery: Arc::new(body),
        outer_ref_columns: vec![],
        spans: query.spans.clone(),
    }
    .with_scalar_occurrence()?;
    let allow_memoization = repeatable
        && (snapshot_scan
            || input
                .max_rows()
                .is_some_and(|rows| rows <= MAX_CACHED_BINDINGS));
    let allow_lookup = matches!(expr, Expr::ScalarSubquery(_) | Expr::Exists(_))
        && repeatable
        && !has_aggregate
        && args.len() == 1;
    args.insert(0, Expr::ScalarSubquery(scalar));
    Ok(Some(DependentScalar::expression(
        expr.schema_name().to_string(),
        allow_memoization,
        allow_lookup,
        args,
    )))
}

#[derive(Clone, Copy)]
enum ReadRequirement {
    Scalar,
    ToEnd,
    MayStop,
}

#[cfg_attr(feature = "recursive_protection", recursive::recursive)]
fn supports_limited_inputs(plan: &LogicalPlan, read: ReadRequirement) -> Result<bool> {
    let input_read = match plan {
        LogicalPlan::Aggregate(aggregate) if aggregate.group_expr.is_empty() => {
            ReadRequirement::ToEnd
        }
        LogicalPlan::Projection(_)
        | LogicalPlan::SubqueryAlias(_)
        | LogicalPlan::Filter(_) => read,
        LogicalPlan::Limit(limit) if limit.fetch.is_none() => read,
        // A sort can disappear when its input already has the requested order.
        LogicalPlan::Sort(sort) if sort.fetch.is_none() => read,
        LogicalPlan::Limit(_) | LogicalPlan::Sort(_) => {
            // Only an independent provider slice can become a shared input.
            // A slice above a captured predicate stays inside each call.
            let mut reads_provider = false;
            let per_call = plan.exists(|node| {
                reads_provider |= matches!(node, LogicalPlan::TableScan(scan)
                    if !scan.source.is_bounded_memory_scan());
                Ok(node.contains_outer_reference())
            })?;
            if per_call || !reads_provider {
                return Ok(true);
            }
            // A scalar reads through the second row to check cardinality.
            // An aggregate needs the whole slice, even when it is larger.
            let complete = match read {
                ReadRequirement::ToEnd => true,
                ReadRequirement::Scalar => plan.max_rows().is_some_and(|rows| rows <= 2),
                ReadRequirement::MayStop => false,
            };
            return Ok(complete
                && !plan.exists(|node| {
                    Ok(node.expressions().iter().any(|expr| !is_repeatable(expr)))
                })?);
        }
        _ => ReadRequirement::MayStop,
    };
    for input in plan.inputs() {
        if !supports_limited_inputs(input, input_read)? {
            return Ok(false);
        }
    }
    Ok(true)
}

fn bind_body(plan: LogicalPlan, slots: &[(&Expr, Expr)]) -> Result<LogicalPlan> {
    let protect_group_input = |mut node| {
        if let LogicalPlan::Aggregate(aggregate) = &mut node
            && frontier::aggregate::matched_group_source(aggregate)?.is_some()
        {
            let shared = MaterializedCteBuilder::new(
                "__datafusion_group_input",
                aggregate.input.as_ref().clone(),
            );
            let scan = shared.scan();
            aggregate.input = Arc::new(shared.build(scan.into())?.into());
            return Ok(Transformed::yes(node));
        }
        Ok(Transformed::no(node))
    };
    plan.transform_down_up(protect_group_input, |node| {
        let names = NamePreserver::new(&node);
        let mut substitute = |expr: Expr| {
            let name = names.save(&expr);
            Ok(expr
                .transform_up(|expr| {
                    let Expr::OuterReferenceColumn(field, _) = &expr else {
                        return Ok(Transformed::no(expr));
                    };
                    let slot = slots
                        .iter()
                        .position(|(capture, _)| **capture == expr)
                        .ok_or_else(|| {
                            internal_datafusion_err!("no bound slot for {expr}")
                        })?;
                    let body = ScalarCapture::plan(slot, Arc::clone(field))?;
                    Ok(Transformed::yes(Expr::ScalarSubquery(Subquery {
                        subquery: Arc::new(body),
                        outer_ref_columns: vec![],
                        spans: Spans::new(),
                    })))
                })?
                .update_data(|expr| name.restore(expr)))
        };
        node.map_expressions(|expr| {
            if matches!(expr, Expr::GroupingSet(_)) {
                expr.map_children(&mut substitute)
            } else {
                substitute(expr)
            }
        })
    })
    .data()
}

fn contains_subquery(expr: &Expr) -> bool {
    expr.exists(|node| Ok(subquery(node).is_some()))
        .expect("infallible")
}

pub(super) struct InputDemands<'a> {
    pub(super) input: Arc<LogicalPlan>,
    enclosing: &'a [Expr],
    original_width: usize,
    next: usize,
}

impl<'a> InputDemands<'a> {
    pub(super) fn new(input: Arc<LogicalPlan>, enclosing: &'a [Expr]) -> Self {
        let original_width = input.schema().fields().len();
        Self {
            input,
            enclosing,
            original_width,
            next: 0,
        }
    }

    pub(super) fn add(&mut self, expression: Expr) -> Result<Expr> {
        let expression = lower(
            expression,
            &self.input,
            ExprContext::Direct,
            ExpressionPlacement::default(),
            self.enclosing,
        )?
        .data;
        let mut columns: Vec<_> = self
            .input
            .schema()
            .columns()
            .into_iter()
            .map(Expr::Column)
            .collect();
        let name = loop {
            let candidate = format!("__datafusion_scalar_input_{}", self.next);
            self.next += 1;
            if !self
                .input
                .schema()
                .fields()
                .iter()
                .any(|field| field.name() == &candidate)
            {
                break candidate;
            }
        };
        let slot = columns.len();
        columns.push(expression.alias(name));
        self.input = Arc::new(LogicalPlan::Projection(
            datafusion_expr::Projection::try_new(columns, Arc::clone(&self.input))?,
        ));
        Ok(frontier::column_at(self.input.schema(), slot))
    }

    fn width(&self) -> usize {
        self.input.schema().fields().len()
    }

    fn localize(&mut self, expr: Expr, guard: Option<&Expr>) -> Result<Expr> {
        let expr = if let Some(guard) = guard {
            if !contains_subquery(&expr) {
                return Ok(expr);
            }
            Expr::Case(datafusion_expr::expr::Case::new(
                None,
                vec![(Box::new(guard.clone()), Box::new(expr))],
                None,
            ))
        } else if expr.exists(|node| {
            Ok(node.short_circuits() && contains_subquery(node)
                || subquery(node)
                    .is_some_and(|query| !query.outer_ref_columns.is_empty()))
        })? {
            expr
        } else {
            return Ok(expr);
        };
        self.add(expr)
    }
}

fn localize_aggregate_demands(
    mut aggregate: datafusion_expr::Aggregate,
    enclosing: &[Expr],
) -> Result<Transformed<LogicalPlan>> {
    let mut demands = InputDemands::new(Arc::clone(&aggregate.input), enclosing);
    for expr in &mut aggregate.aggr_expr {
        let name = expr.schema_name().to_string();
        let function = if let Expr::Alias(alias) = expr {
            alias.expr.as_mut()
        } else {
            &mut *expr
        };
        let Expr::AggregateFunction(function) = function else {
            continue;
        };
        let params = &mut function.params;
        let guarded = params.filter.is_some()
            && (params.args.iter().any(contains_subquery)
                || params
                    .order_by
                    .iter()
                    .any(|sort| contains_subquery(&sort.expr)));
        if let Some(filter) = params.filter.take() {
            // FILTER selects the input before any guarded argument or sort key.
            params.filter = Some(Box::new(if guarded {
                demands.add(*filter)?
            } else {
                demands.localize(*filter, None)?
            }));
        }
        let guard = guarded.then_some(params.filter.as_deref()).flatten();
        for arg in &mut params.args {
            *arg = demands.localize(arg.clone(), guard)?;
        }
        for sort in &mut params.order_by {
            sort.expr = demands.localize(sort.expr.clone(), guard)?;
        }
        *expr = expr.clone().alias_if_changed(name)?;
    }
    let changed = demands.width() != demands.original_width;
    aggregate.input = demands.input;
    Ok(Transformed::new(
        LogicalPlan::Aggregate(aggregate),
        changed,
        TreeNodeRecursion::Continue,
    ))
}

fn localize_window_demands(
    window: datafusion_expr::Window,
    enclosing: &[Expr],
) -> Result<Transformed<LogicalPlan>> {
    let mut demands = InputDemands::new(Arc::clone(&window.input), enclosing);
    let mut exprs = window.window_expr.clone();
    for expr in &mut exprs {
        let name = expr.schema_name().to_string();
        let function = if let Expr::Alias(alias) = expr {
            alias.expr.as_mut()
        } else {
            &mut *expr
        };
        let Expr::WindowFunction(function) = function else {
            continue;
        };
        let params = &mut function.params;
        for arg in params.args.iter_mut().chain(&mut params.partition_by) {
            *arg = demands.localize(arg.clone(), None)?;
        }
        for sort in &mut params.order_by {
            sort.expr = demands.localize(sort.expr.clone(), None)?;
        }
        *expr = expr.clone().alias_if_changed(name)?;
    }
    let original_width = demands.original_width;
    let width = demands.width();
    if width == original_width {
        return Ok(Transformed::no(LogicalPlan::Window(window)));
    }
    let rebuilt =
        LogicalPlan::Window(datafusion_expr::Window::try_new(exprs, demands.input)?);
    let original_slots =
        (0..original_width).chain(width..rebuilt.schema().fields().len());
    hide_demand_columns(rebuilt, original_slots, window.schema)
}

fn localize_sort_demands(
    mut sort: datafusion_expr::Sort,
    enclosing: &[Expr],
) -> Result<Transformed<LogicalPlan>> {
    let mut demands = InputDemands::new(Arc::clone(&sort.input), enclosing);
    for sort in &mut sort.expr {
        sort.expr = demands.localize(sort.expr.clone(), None)?;
    }
    if demands.width() == demands.original_width {
        return Ok(Transformed::no(LogicalPlan::Sort(sort)));
    }
    let schema = Arc::clone(sort.input.schema());
    sort.input = demands.input;
    hide_demand_columns(LogicalPlan::Sort(sort), 0..demands.original_width, schema)
}

fn hide_demand_columns(
    plan: LogicalPlan,
    slots: impl IntoIterator<Item = usize>,
    schema: DFSchemaRef,
) -> Result<Transformed<LogicalPlan>> {
    let columns = slots
        .into_iter()
        .map(|slot| frontier::column_at(plan.schema(), slot))
        .collect();
    Ok(Transformed::yes(LogicalPlan::Projection(
        datafusion_expr::Projection::try_new_with_schema(
            columns,
            Arc::new(plan),
            schema,
        )?,
    )))
}

pub(super) fn unique_capture(
    schema: &DFSchema,
    field: &FieldRef,
    column: &Column,
) -> Option<usize> {
    let mut matches = schema
        .iter()
        .enumerate()
        .filter(|(_, (qualifier, candidate))| {
            candidate.name() == &column.name
                && column
                    .relation
                    .as_ref()
                    .is_none_or(|relation| *qualifier == Some(relation))
        });
    let (slot, (_, candidate)) = matches.next()?;
    (matches.next().is_none() && candidate.data_type() == field.data_type())
        .then_some(slot)
}

fn lateral_values_demands(
    join: &datafusion_expr::Join,
) -> Result<Transformed<LogicalPlan>> {
    use datafusion_common::{JoinType, ScalarValue};
    use datafusion_expr::{EmptyRelation, Projection, Union};

    let original = || Transformed::no(LogicalPlan::Join(join.clone()));
    if !matches!(join.join_type, JoinType::Inner | JoinType::Left)
        || !join.on.is_empty()
        || join.filter.as_ref().is_some_and(|filter| {
            !matches!(filter, Expr::Literal(ScalarValue::Boolean(Some(true)), _))
        })
        || join.left.max_rows().is_none()
    {
        return Ok(original());
    }
    let Some(lateral) = lateral_subquery(&join.right) else {
        return Ok(original());
    };
    let mut constructors = lateral.subquery.as_ref();
    while let LogicalPlan::Projection(projection) = constructors {
        let schema = projection.input.schema();
        if projection.expr.len() != schema.fields().len()
            || !projection
                .expr
                .iter()
                .enumerate()
                .all(|(slot, expression)| {
                    expression.clone().unalias() == frontier::column_at(schema, slot)
                })
        {
            return Ok(original());
        }
        constructors = &projection.input;
    }
    let LogicalPlan::Values(values) = constructors else {
        return Ok(original());
    };
    if values.values.is_empty() || !values.values.iter().flatten().any(Expr::is_volatile)
    {
        return Ok(original());
    }

    // Each VALUES row constructs one output row per active left occurrence.
    // Share the left bag, which may itself have observable input work.
    let input = Arc::clone(&join.left);
    let cte = (values.values.len() > 1).then(|| {
        MaterializedCteBuilder::new("__datafusion_lateral_values", input.as_ref().clone())
    });
    let left = cte
        .as_ref()
        .map_or(input, |cte| Arc::new(LogicalPlan::from(cte.scan())));
    let left_width = left.schema().fields().len();
    let mut branches = Vec::with_capacity(values.values.len());
    for row in &values.values {
        let mut output = left
            .schema()
            .columns()
            .into_iter()
            .map(Expr::Column)
            .collect::<Vec<_>>();
        for (index, expression) in row.iter().enumerate() {
            let expression = if expression.is_volatile() {
                let source = Arc::new(LogicalPlan::EmptyRelation(EmptyRelation {
                    produce_one_row: true,
                    schema: Arc::new(DFSchema::empty()),
                }));
                let source = Arc::new(LogicalPlan::Projection(Projection::try_new(
                    vec![expression.clone()],
                    source,
                )?));
                let scalar = Subquery {
                    outer_ref_columns: source.all_out_ref_exprs(),
                    subquery: source,
                    spans: Spans::new(),
                };
                let Some(expression) = dependent(
                    &Expr::ScalarSubquery(scalar.clone()),
                    &scalar,
                    &left,
                    &[],
                )?
                else {
                    return Ok(original());
                };
                expression
            } else {
                let mut resolved = true;
                let expression = expression
                    .clone()
                    .transform_up(|expression| {
                        let Expr::OuterReferenceColumn(field, column) = &expression
                        else {
                            return Ok(Transformed::no(expression));
                        };
                        let Some(slot) = unique_capture(left.schema(), field, column)
                        else {
                            resolved = false;
                            return Ok(Transformed::no(expression));
                        };
                        Ok(Transformed::yes(frontier::column_at(left.schema(), slot)))
                    })
                    .data()?;
                if !resolved {
                    return Ok(original());
                }
                expression
            };
            let (qualifier, field) = join.schema.qualified_field(left_width + index);
            output.push(expression.alias_qualified(qualifier.cloned(), field.name()));
        }
        branches.push(Arc::new(LogicalPlan::Projection(
            Projection::try_new_with_schema(
                output,
                Arc::clone(&left),
                Arc::clone(&join.schema),
            )?,
        )));
    }
    let plan = if let Some(cte) = cte {
        LogicalPlan::from(cte.build(LogicalPlan::Union(Union {
            inputs: branches,
            schema: Arc::clone(&join.schema),
        }))?)
    } else {
        Arc::unwrap_or_clone(branches.remove(0))
    };
    Ok(Transformed::yes(plan))
}
