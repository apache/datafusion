// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use datafusion_common::tree_node::{Transformed, TransformedResult};
use datafusion_common::{DFSchema, Spans, internal_datafusion_err};
use datafusion_expr::dependent_scalar::{DependentScalar, ScalarCapture};
use datafusion_expr::expr::Exists;
use datafusion_expr::expr_rewriter::NamePreserver;
use datafusion_expr::table_function_expansion::TableFunctionExpansion;
use datafusion_expr::{LogicalPlanBuilder, MaterializedCteBuilder, Operator, lit};

use super::*;

pub(super) fn lower_guarded_dependents(plan: LogicalPlan) -> Result<LogicalPlan> {
    plan.transform_up_with_subqueries(|node| {
        let input = match &node {
            LogicalPlan::Projection(projection) => &projection.input,
            LogicalPlan::Filter(filter) => &filter.input,
            _ => {
                return match node {
                    LogicalPlan::Aggregate(aggregate) => {
                        localize_aggregate_demands(aggregate)
                    }
                    LogicalPlan::Sort(sort) => localize_sort_demands(sort),
                    LogicalPlan::Window(window) => localize_window_demands(window),
                    LogicalPlan::Join(ref join) => lateral_values_demands(join),
                    _ => Ok(Transformed::no(node)),
                };
            }
        };
        let mut scope = DemandScope::new(input);
        let selection = if matches!(input.as_ref(), LogicalPlan::Aggregate(_)) {
            Selection::Guarded
        } else if let LogicalPlan::Filter(filter) = &node
            && let Expr::BinaryExpr(binary) = &filter.predicate
            && binary.op == Operator::And
        {
            Selection::Conjunction
        } else {
            Selection::Direct
        };
        let names = NamePreserver::new(&node);
        node.map_expressions(|expr| {
            let name = names.save(&expr);
            Ok(
                lower(expr, &mut scope, selection)?
                    .update_data(|expr| name.restore(expr)),
            )
        })?
        .map_data(|plan| scope.attach_producers(plan))
    })
    .data()
}

struct DemandScope {
    schema: DFSchemaRef,
    max_rows: Option<usize>,
    producers: Vec<MaterializedCteBuilder>,
}

impl DemandScope {
    fn new(input: &LogicalPlan) -> Self {
        Self {
            schema: Arc::clone(input.schema()),
            max_rows: input.max_rows(),
            producers: vec![],
        }
    }

    fn attach_producers(self, owner: LogicalPlan) -> Result<LogicalPlan> {
        // Each binding resets the scalar body. Its lazy producers must live
        // outside that reset, alongside the operator requesting the scalar.
        self.producers.into_iter().try_fold(owner, |plan, source| {
            Ok(LogicalPlan::from(source.build(plan)?))
        })
    }
}

#[derive(Clone, Copy)]
enum Selection {
    Direct,
    Conjunction,
    Conjunct,
    Guarded,
    Case,
}

#[cfg_attr(feature = "recursive_protection", recursive::recursive)]
fn lower(
    expr: Expr,
    scope: &mut DemandScope,
    selection: Selection,
) -> Result<Transformed<Expr>> {
    if let Expr::Exists(exists) = &expr
        && matches!(selection, Selection::Case)
    {
        return lower_guarded_exists(&expr, exists, scope).map(Transformed::yes);
    }
    if let Expr::ScalarSubquery(subquery) = &expr
        && !subquery.outer_ref_columns.is_empty()
        && (!matches!(selection, Selection::Direct)
            || has_aggregate(&subquery.subquery)?
            || subquery.subquery.exists(|plan| {
                Ok(matches!(plan, LogicalPlan::Extension(extension)
                    if extension.node.as_any().is::<TableFunctionExpansion>()))
            })?)
    {
        if !matches!(selection, Selection::Guarded | Selection::Case)
            && let Some(grouped) = frontier::equality::grouped_scalar(subquery)?
        {
            return Ok(grouped);
        }
        if let Some(result) = dependent(&expr, subquery, scope, ScalarOutput::Value)? {
            return Ok(Transformed::yes(result));
        }
    }
    let child_selection = match (selection, &expr) {
        (Selection::Case, _) | (_, Expr::Case(_)) => Selection::Case,
        // The optimizer can split top-level filter conjuncts into separate
        // filters. A short-circuiting value expression still selects its inputs.
        (Selection::Conjunction, Expr::BinaryExpr(binary))
            if binary.op == Operator::And =>
        {
            Selection::Conjunction
        }
        _ if expr.short_circuits() => Selection::Guarded,
        (Selection::Conjunction, _) => Selection::Conjunct,
        _ => selection,
    };
    expr.map_children(|child| lower(child, scope, child_selection))
}

#[derive(Clone, Copy)]
enum ScalarOutput {
    Value,
    Presence,
}

fn presence_input(input: LogicalPlan) -> Result<LogicalPlan> {
    LogicalPlanBuilder::from(input)
        .project(vec![lit(true)])?
        .limit(0, Some(1))?
        .build()
}

fn lower_guarded_exists(
    expr: &Expr,
    exists: &Exists,
    scope: &mut DemandScope,
) -> Result<Expr> {
    let query = &exists.subquery;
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
    } else {
        dependent(expr, query, scope, ScalarOutput::Presence)?.ok_or_else(|| {
            datafusion_common::not_impl_datafusion_err!(
                "No demand-preserving plan for EXISTS in a conditional CASE branch"
            )
        })?
    };
    // The scalar yields one non-null row on the first match, or a typed NULL
    // on an empty input. Test presence at the original point of use.
    Ok(if exists.negated {
        Expr::IsNull(Box::new(scalar))
    } else {
        Expr::IsNotNull(Box::new(scalar))
    })
}

fn dependent(
    expr: &Expr,
    query: &Subquery,
    scope: &mut DemandScope,
    output: ScalarOutput,
) -> Result<Option<Expr>> {
    if matches!(output, ScalarOutput::Presence)
        && query.subquery.exists(|plan| {
            Ok(matches!(plan, LogicalPlan::Projection(projection)
                if projection.sql_bindings().is_some_and(|bindings|
                    bindings.references.iter().any(|reference| reference.levels_out > 1))))
        })?
    {
        return Ok(None);
    }
    let mut slots = Vec::with_capacity(query.outer_ref_columns.len());
    for capture in &query.outer_ref_columns {
        let Expr::OuterReferenceColumn(field, column) = capture else {
            return Ok(None);
        };
        let Some(slot) = unique_capture(&scope.schema, field, column) else {
            return Ok(None);
        };
        slots.push((capture, frontier::column_at(&scope.schema, slot)));
    }

    const MAX_CACHED_BINDINGS: usize = 4096;
    let mut repeatable = true;
    let mut snapshot_scan = false;
    let has_aggregate = has_aggregate(&query.subquery)?;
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
            LogicalPlan::Join(_) if !node.contains_outer_reference() => {
                repeatable = false
            }
            LogicalPlan::Union(_)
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
            if expr.exists(|child| {
                Ok(subquery(child).is_some()
                    || matches!(child, Expr::OuterReferenceColumn(..))
                        && (matches!(
                            node,
                            LogicalPlan::Values(_) | LogicalPlan::TableScan(_)
                        ) || slots.iter().all(|(capture, _)| **capture != *child)))
            })? {
                return Ok(true);
            }
            if repeatable && !matches!(node, LogicalPlan::Aggregate(_)) {
                repeatable = frontier::total(&expr, input, true)?;
            }
        }
        Ok(false)
    })?;
    if !admissible {
        return Ok(None);
    }
    let body = bind_body(
        query.subquery.as_ref().clone(),
        &slots,
        false,
        &mut scope.producers,
    )?
    .data;
    let body = match output {
        ScalarOutput::Value => body,
        ScalarOutput::Presence => presence_input(body)?,
    };
    let scalar = Subquery {
        subquery: Arc::new(body),
        outer_ref_columns: vec![],
        spans: query.spans.clone(),
    }
    .with_scalar_occurrence()?;
    let allow_memoization = repeatable
        && (snapshot_scan
            || scope
                .max_rows
                .is_some_and(|rows| rows <= MAX_CACHED_BINDINGS));
    let allow_lookup = matches!(output, ScalarOutput::Value)
        && repeatable
        && !has_aggregate
        && slots.len() == 1;
    let args = std::iter::once(Expr::ScalarSubquery(scalar))
        .chain(slots.into_iter().map(|(_, argument)| argument))
        .collect();
    Ok(Some(DependentScalar::expression(
        expr.schema_name().to_string(),
        allow_memoization,
        allow_lookup,
        args,
    )))
}

#[cfg_attr(feature = "recursive_protection", recursive::recursive)]
fn bind_body(
    plan: LogicalPlan,
    slots: &[(&Expr, Expr)],
    under_aggregate: bool,
    producers: &mut Vec<MaterializedCteBuilder>,
) -> Result<Transformed<LogicalPlan>> {
    // A sibling aggregate says nothing about how far EXISTS reads this branch.
    let under_aggregate = under_aggregate || matches!(plan, LogicalPlan::Aggregate(_));
    if under_aggregate
        && let LogicalPlan::TableScan(scan) = &plan
        && !scan.source.is_bounded_memory_scan()
    {
        let source = MaterializedCteBuilder::new("__datafusion_scalar_source", plan);
        let read = LogicalPlan::from(source.scan());
        producers.push(source);
        return Ok(Transformed::yes(read));
    }
    plan.map_children(|child| bind_body(child, slots, under_aggregate, producers))?
        .transform_data(|node| {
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
}

fn expression_guard(expr: &Expr) -> bool {
    expr.exists(|node| Ok(node.short_circuits() && node.contains_scalar_subquery()))
        .expect("infallible")
}

struct InputDemands {
    input: Arc<LogicalPlan>,
    original_width: usize,
    next: usize,
}

impl InputDemands {
    fn new(input: Arc<LogicalPlan>) -> Self {
        let original_width = input.schema().fields().len();
        Self {
            input,
            original_width,
            next: 0,
        }
    }

    fn add(&mut self, expression: Expr) -> Result<Expr> {
        let mut scope = DemandScope::new(&self.input);
        let expression = lower(expression, &mut scope, Selection::Direct)?.data;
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
        self.input = Arc::new(scope.attach_producers(LogicalPlan::Projection(
            datafusion_expr::Projection::try_new(columns, Arc::clone(&self.input))?,
        ))?);
        Ok(frontier::column_at(self.input.schema(), slot))
    }

    fn width(&self) -> usize {
        self.input.schema().fields().len()
    }

    fn guarded(&mut self, expr: Expr, guard: Option<&Expr>) -> Result<Expr> {
        if !expr.contains_scalar_subquery() || !expression_guard(&expr) && guard.is_none()
        {
            return Ok(expr);
        }
        let expr = if let Some(guard) = guard {
            Expr::Case(datafusion_expr::expr::Case::new(
                None,
                vec![(Box::new(guard.clone()), Box::new(expr))],
                None,
            ))
        } else {
            expr
        };
        self.add(expr)
    }
}

fn localize_aggregate_demands(
    mut aggregate: datafusion_expr::Aggregate,
) -> Result<Transformed<LogicalPlan>> {
    let mut demands = InputDemands::new(Arc::clone(&aggregate.input));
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
            && (params.args.iter().any(Expr::contains_scalar_subquery)
                || params
                    .order_by
                    .iter()
                    .any(|sort| sort.expr.contains_scalar_subquery()));
        if guarded {
            // FILTER selects the input before any guarded argument or sort key.
            let filter = params.filter.take().expect("matched aggregate filter");
            params.filter = Some(Box::new(demands.add(*filter)?));
        }
        let guard = guarded.then_some(params.filter.as_deref()).flatten();
        for arg in &mut params.args {
            *arg = demands.guarded(arg.clone(), guard)?;
        }
        for sort in &mut params.order_by {
            sort.expr = demands.guarded(sort.expr.clone(), guard)?;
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
) -> Result<Transformed<LogicalPlan>> {
    let mut demands = InputDemands::new(Arc::clone(&window.input));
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
            *arg = demands.guarded(arg.clone(), None)?;
        }
        for sort in &mut params.order_by {
            sort.expr = demands.guarded(sort.expr.clone(), None)?;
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
) -> Result<Transformed<LogicalPlan>> {
    let mut demands = InputDemands::new(Arc::clone(&sort.input));
    for sort in &mut sort.expr {
        sort.expr = demands.guarded(sort.expr.clone(), None)?;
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
    let mut scope = DemandScope::new(&left);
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
                    &mut scope,
                    ScalarOutput::Value,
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
    Ok(Transformed::yes(scope.attach_producers(plan)?))
}
