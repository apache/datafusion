// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::collections::{BTreeMap, BTreeSet};

use datafusion_common::arrow::datatypes::{DataType, TimeUnit};
use datafusion_common::metadata::FieldMetadata;
use datafusion_common::nested_struct::is_injective_cast;
use datafusion_common::tree_node::{Transformed, TransformedResult};
use datafusion_common::{
    ExprSchema, JoinSide, JoinType, NullEquality, ScalarValue, internal_datafusion_err,
};
use datafusion_expr::expr::BinaryExpr;
use datafusion_expr::utils::{
    can_hash, conjunction, passthrough_field_index, split_conjunction,
};
use datafusion_expr::{
    AsOfJoin, Distinct, ExprSchemable, Filter, Join, JoinConstraint,
    MaterializedCteBuilder, Operator, Projection, SubqueryAlias, Union, lit,
};
use datafusion_expr_common::casts::try_cast_literal_to_type;

use super::*;
use crate::simplify_expressions::{ExprSimplifier, SimplifyContext};

pub(super) mod aggregate;
mod consumers;
pub(super) mod equality;
mod join_input;
mod joins;
pub(super) mod ordered;
pub(super) mod sets;
pub(super) mod sharing;

pub(super) fn rewrite(
    plan: LogicalPlan,
    index: &BindingIndex,
    config: &ConfigOptions,
) -> Result<LogicalPlan> {
    let lateral_asof = index
        .dependencies
        .iter()
        .any(|dep| matches!(dep.consumer, Consumer::AsOf));
    if index.dependencies.is_empty() || !index.unresolved.is_empty() {
        if lateral_asof {
            return unsupported_lateral_asof();
        }
        if !index.volatile_ctes.is_empty() {
            return sharing::unsupported_cte();
        }
        if index.shadowed_capture {
            return unsupported_shadowed_capture();
        }
        return demand::lower_dependents(sharing::inline_correlated_ctes(plan)?);
    }
    let plan = Arc::new(plan);
    let mut allow_scans = false;
    let mut admissible = Vec::with_capacity(index.dependencies.len());
    // Every sibling must be total, which rules out a second scalar.
    let mut grouped_operand = None;
    let mut ordered_dependency = false;
    let mut shared_dependency = false;
    let mut join_applies = BTreeSet::new();
    let mut cte_applies = BTreeSet::new();
    for &owner in index.volatile_ctes.values() {
        let mut scope = Some(owner);
        while let Some(id) = scope {
            let dependency = &index.dependencies[id];
            if !dependency.is_correlated() || !cte_applies.insert(id) {
                break;
            }
            // A value domain in an enclosing dependent scope could collapse
            // two invocations of the producer into one.
            scope = dependency.parent;
        }
    }
    let occurrence_bindings = cte_applies
        .iter()
        .map(|&id| index.dependencies[id].owner)
        .collect::<BTreeSet<_>>();
    // Dependencies are indexed parent first. Each nested consumer sees
    // the parent's binding slots, even when only a sibling reads them.
    let mut binding_domains = Vec::with_capacity(index.dependencies.len());
    for (id, dep) in index.dependencies.iter().enumerate() {
        let has_domain =
            dep.is_correlated() || dep.parent.is_some_and(|p| binding_domains[p]);
        binding_domains.push(has_domain);
        let aggregate = has_domain && has_aggregate(&dep.right)?;
        // A final DISTINCT cannot change whether a row exists. A set
        // operation below it may still need a separate input per binding.
        let set_input = match (&dep.consumer, dep.right.as_ref()) {
            (Consumer::Exists { .. }, LogicalPlan::Distinct(Distinct::All(input))) => {
                input.as_ref()
            }
            (_, plan) => plan,
        };
        let set = has_domain && sets::has_set(set_input)?;
        let join = matches!(dep.consumer, Consumer::AsOf)
            || dep.owner.edge == EvaluationEdge::Pair
            || has_domain && joins::has_join(&dep.right)?;
        let ordered = has_domain && ordered::has_ordered(&dep.right)?;
        let shared = sharing::has_shared_input(&dep.right)?;
        if aggregate
            && !ordered
            && !shared
            && matches!(dep.consumer, Consumer::Single { at_most_one: true })
            && let Some(item) = &dep.usage.outer_projection
            && !item.whole_item
            && let Some(output) = output_projection(&plan, index, dep)
            && equality::estimated_input_rows(&output.input).is_some_and(|rows| rows > 1)
            && required_output_operand(output, &dep.usage, config)?
        {
            grouped_operand = Some(id);
        }
        let guarded_exists = matches!(dep.consumer, Consumer::Exists { .. })
            && dep.usage.context == ExprContext::Guarded;
        let mapping = if has_domain
            && matches!(dep.consumer, Consumer::Exists { .. } | Consumer::Mark(_))
        {
            filter_mapping(&dep.right)
        } else {
            FilterMapping::Unchanged
        };
        let projected_filter =
            mapping == FilterMapping::Rebound && !dep.usage.context.guarded();
        allow_scans |= dep.nested_capture
            || aggregate
            || set
            || join
            || ordered
            || shared
            || guarded_exists
            || projected_filter
            || mapping == FilterMapping::Computed
                && matches!(dep.consumer, Consumer::Mark(_))
            || matches!(dep.consumer, Consumer::Apply(_)) && has_domain;
        shared_dependency |= shared;
        ordered_dependency |= ordered;
        if join
            && matches!(dep.consumer, Consumer::Apply(_))
            && sharing::volatile_join_operand(&dep.right)?
        {
            join_applies.insert(id);
        }
        if let Some(item) = &dep.usage.outer_projection
            && item.whole_item
        {
            if let Some(output) = output_projection(&plan, index, dep) {
                let expr = unalias(&output.expr[dep.usage.root]);
                allow_scans |=
                    has_domain && needs_shared_mark_input(expr, &item.input_schema)?;
            } else if reads_provider(&dep.right)? {
                admissible.push(false);
                continue;
            }
        }
        admissible.push(match &dep.consumer {
            Consumer::Exists { negated } => {
                !negated
                    || projected_filter
                    || dep.nested_capture
                    || aggregate
                    || set
                    || join
                    || ordered
                    || shared
            }
            Consumer::Single { at_most_one } => {
                let projection = dep.usage.outer_projection.as_ref();
                // Ordered scalars can require per-binding slices. A guarded
                // slice still needs the speculative evaluation proof below.
                *at_most_one
                    && (dep.owner.edge == EvaluationEdge::Pair
                        || has_domain
                            && (!dep.usage.context.guarded()
                                || ordered && projection.is_some()))
            }
            Consumer::Mark(_) => {
                dep.owner.edge == EvaluationEdge::Pair
                    || has_domain && !dep.usage.context.guarded()
            }
            Consumer::Apply(kind) => {
                matches!(kind, JoinType::Inner | JoinType::Left)
                    && (has_domain || shared || cte_applies.contains(&id))
            }
            Consumer::AsOf => true,
        });
    }
    let context = RewriteContext {
        scans: if allow_scans {
            ScanMode::Single
        } else {
            ScanMode::None
        },
        defer_asof_inputs: lateral_asof,
        retained_output: true,
        fallible_operands: fully_demanded_lateral(&plan),
        join_operand: false,
        ordered_dependency,
        shared_dependency,
        recursive_step: false,
        cte_demand: fully_demanded_lateral(&plan)
            && cte_applies
                .iter()
                .all(|&id| matches!(index.dependencies[id].consumer, Consumer::Apply(_))),
        volatile_cte_body: false,
        speculative: false,
        occurrence_payloads: index.float_captures.iter().all(
            |(binding, lexical_owner)| {
                binding.owner == *lexical_owner
                    && occurrence_bindings.contains(lexical_owner)
            },
        ),
    };
    join_applies.extend(&cte_applies);
    let mode = if lateral_asof
        || index.shadowed_capture
        || !join_applies.is_empty()
        || index.operators.iter().any(|op| op.work_table_read)
    {
        DependencyMode::Joint
    } else {
        DependencyMode::IndependentProjections
    };
    let admission = if let Some(retained) =
        retained_consumers(index, admissible, mode, context, grouped_operand)?
        && can_use_frontier(&plan, mode, true, context)?
    {
        Admission::Frontier(retained)
    } else if let Some(join) = streaming_equality(&plan, index)? {
        Admission::StreamingEquality(join)
    } else {
        Admission::Original
    };

    let result = match admission {
        Admission::Frontier(retained) => {
            let time_zone = config.execution.time_zone.as_ref().map(|tz| tz.as_str());
            let mut frontier =
                Frontier::new(index, &plan, time_zone, join_applies, &retained)?;
            let result = frontier.rewrite(&plan, InputEdge::Root, None)?;
            if frontier.processed.len() + retained.len() != index.dependencies.len() {
                return internal_err!(
                    "top-down decorrelation left an unprocessed dependency"
                );
            }
            frontier.prune_inferred_groups(result.plan, config)?
        }
        Admission::StreamingEquality(join) => Arc::new(
            plan.as_ref()
                .clone()
                .transform_down(|node| match node {
                    LogicalPlan::Filter(filter)
                        if matches!(filter.predicate, Expr::Exists(_)) =>
                    {
                        Ok(Transformed::yes(LogicalPlan::Join(join.clone())))
                    }
                    _ => Ok(Transformed::no(node)),
                })
                .data()?,
        ),
        Admission::Original if lateral_asof => return unsupported_lateral_asof(),
        Admission::Original if index.shadowed_capture => {
            return unsupported_shadowed_capture();
        }
        Admission::Original if !cte_applies.is_empty() => {
            return sharing::unsupported_cte();
        }
        Admission::Original if !join_applies.is_empty() => {
            return datafusion_common::not_impl_err!(
                "No occurrence-preserving plan for this observable join evaluation"
            );
        }
        Admission::Original => {
            // A guarded consumer can bind the producer inside its call. Inlining
            // it earlier lets reader predicates run before the binding filter.
            let bound = demand::lower_dependents(Arc::unwrap_or_clone(plan))?;
            return sharing::inline_correlated_ctes(bound);
        }
    };
    if plan.schema().fields().len() != result.schema().fields().len() {
        return internal_err!("top-down decorrelation changed the public schema width");
    }
    OutputMap::checked(
        plan.schema(),
        result.schema(),
        (0..plan.schema().fields().len()).collect(),
        BTreeMap::new(),
    )?;
    demand::lower_dependents(Arc::unwrap_or_clone(result))
}

fn unsupported_lateral_asof<T>() -> Result<T> {
    datafusion_common::not_impl_err!(
        "ASOF JOIN with a correlated LATERAL right operand requires a bounded, decorrelatable plan"
    )
}

pub(super) fn unsupported_shadowed_capture<T>() -> Result<T> {
    datafusion_common::not_impl_err!(
        "No scope-preserving plan for a shadowed outer reference"
    )
}

enum Admission {
    Frontier(BTreeSet<usize>),
    StreamingEquality(Join),
    Original,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum DependencyMode {
    None,
    Joint,
    IndependentProjections,
    AsOfOperand,
}

fn retained_consumers(
    index: &BindingIndex,
    mut admissible: Vec<bool>,
    mode: DependencyMode,
    context: RewriteContext,
    grouped_operand: Option<usize>,
) -> Result<Option<BTreeSet<usize>>> {
    // Moving a nested consumer can change which binding its parent supplies.
    // Decide each subtree as a unit, then propagate the choice to its children.
    for (id, dep) in index.dependencies.iter().enumerate().rev() {
        if let Some(parent) = dep.parent {
            admissible[parent] &= admissible[id];
        }
    }
    let mut retained = BTreeSet::new();
    for (id, dep) in index.dependencies.iter().enumerate() {
        if let Some(parent) = dep.parent {
            if retained.contains(&parent) {
                retained.insert(id);
            }
        } else if mode == DependencyMode::IndependentProjections
            && let Some(usage) = &dep.usage.outer_projection
        {
            let context = if usage.whole_item {
                context.total()
            } else if grouped_operand == Some(id) {
                RewriteContext {
                    scans: context.scans.snapshot_only(),
                    ..context.total()
                }
            } else {
                context.speculative()
            };
            if !admissible[id]
                || !(supports_projected_consumer(
                    &dep.consumer,
                    &dep.right,
                    &usage.input_schema,
                    context,
                )? || equality::grouped_scan(dep)?.is_some())
            {
                retained.insert(id);
            }
        } else if !admissible[id] {
            return Ok(None);
        }
    }
    Ok((retained.len() < index.dependencies.len()).then_some(retained))
}

// A caller can discard an entire SELECT item. Only fields passed through to
// the result justify opening a provider before evaluating the expression.
#[derive(Clone)]
pub(super) enum ForwardedColumns {
    All,
    Slots(BTreeSet<usize>),
}

impl ForwardedColumns {
    pub(super) fn contains(&self, slot: usize) -> bool {
        match self {
            Self::All => true,
            Self::Slots(slots) => slots.contains(&slot),
        }
    }

    pub(super) fn for_input(&self, plan: &LogicalPlan) -> Self {
        match plan {
            LogicalPlan::Sort(sort) if sort.fetch.is_none() => self.clone(),
            LogicalPlan::SubqueryAlias(_) => self.clone(),
            LogicalPlan::Projection(projection) => Self::Slots(
                projection
                    .expr
                    .iter()
                    .enumerate()
                    .filter(|(slot, _)| self.contains(*slot))
                    .filter_map(|(_, expr)| {
                        passthrough_field_index(expr, projection.input.schema())
                    })
                    .collect(),
            ),
            _ => Self::Slots(BTreeSet::new()),
        }
    }
}

fn output_projection<'a>(
    mut plan: &'a LogicalPlan,
    index: &BindingIndex,
    dep: &Dependency,
) -> Option<&'a Projection> {
    let mut edge = index.operators[dep.owner.operator.0].input;
    let mut columns = ForwardedColumns::All;
    while let InputEdge::Child(parent, 0) = edge {
        // The operand proof also needs to see every sibling in the result projection.
        if matches!(plan, LogicalPlan::Projection(_))
            && !dep.usage.outer_projection.as_ref()?.whole_item
        {
            return None;
        }
        columns = columns.for_input(plan);
        plan = plan.inputs().into_iter().next()?;
        edge = index.operators[parent.0].input;
    }
    match (edge, plan) {
        (InputEdge::Root, LogicalPlan::Projection(output))
            if columns.contains(dep.usage.root) =>
        {
            Some(output)
        }
        _ => None,
    }
}

fn required_output_operand(
    projection: &Projection,
    usage: &ExpressionUse,
    config: &ConfigOptions,
) -> Result<bool> {
    if usage.context.guarded() {
        return Ok(false);
    }
    let schema = projection.input.schema();
    for (slot, expr) in projection.expr.iter().enumerate() {
        if slot != usage.root && !total(expr, schema, false)? {
            return Ok(false);
        }
    }
    let Some(item) = projection.expr.get(usage.root) else {
        return Ok(false);
    };
    let mut operand = item;
    for &ordinal in &usage.path {
        // A mark can evaluate its probe separately. A sibling can fail or
        // have effects before evaluation reaches this operand.
        if subquery(operand).is_some() || operand.is_volatile_node() {
            return Ok(false);
        }
        let mut next = None;
        let mut index = 0;
        let siblings = operand.apply_children(|child| {
            if index == ordinal {
                next = Some(child);
            } else if !total(child, schema, false)? {
                return Ok(TreeNodeRecursion::Stop);
            }
            index += 1;
            Ok(TreeNodeRecursion::Continue)
        })?;
        let (TreeNodeRecursion::Continue, Some(child)) = (siblings, next) else {
            return Ok(false);
        };
        operand = child;
    }
    // Simplification can discard an eager operand, as in COUNT(*) * 0. Stop
    // after one cycle because a second fold could invoke a parent UDF.
    let simplifier = ExprSimplifier::new(
        SimplifyContext::builder()
            .with_schema(Arc::clone(schema))
            .with_config_options(Arc::new(config.clone()))
            .build(),
    );
    Ok(simplifier
        .with_max_cycles(1)
        .simplify_with_cycle_count_transformed(item.clone())
        .is_ok_and(|(simplified, _)| !simplified.transformed && &simplified.data == item))
}

fn exact_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Date32
            | DataType::Date64
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
    )
}

// The rewrite can evaluate an expression on extra rows. It must be
// repeatable and cannot fail on those rows.
pub(super) fn total(expr: &Expr, schema: &DFSchema, outer: bool) -> Result<bool> {
    Totality::Domain { outer }.check(expr, schema)
}

pub(super) fn total_for_reuse(expr: &Expr, schema: &DFSchema) -> Result<bool> {
    Totality::BoundScalar.check(expr, schema)
}

#[derive(Clone, Copy)]
enum Totality {
    Domain { outer: bool },
    // A lookup can fall back to the bound call under memory pressure.
    // A domain join would still have to materialize its bindings.
    BoundScalar,
    AsOfDomain,
    DirectAsOf,
}

impl Totality {
    fn check(self, expr: &Expr, schema: &DFSchema) -> Result<bool> {
        total_with_consumers(expr, schema, self, &|_| Ok(false))
    }
}

fn total_with_consumers(
    expr: &Expr,
    schema: &DFSchema,
    scope: Totality,
    admit_consumer: &impl Fn(&Expr) -> Result<bool>,
) -> Result<bool> {
    let total = |expr: &Expr| total_with_consumers(expr, schema, scope, admit_consumer);
    Ok(match expr {
        Expr::Column(_) | Expr::Literal(_, _) => true,
        Expr::OuterReferenceColumn(field, _) => match scope {
            Totality::Domain { outer } => outer && exact_type(field.data_type()),
            Totality::BoundScalar | Totality::AsOfDomain => exact_type(field.data_type()),
            Totality::DirectAsOf => {
                AsOfJoin::supports_bound(field.data_type(), field.data_type())
            }
        },
        Expr::Alias(alias) => total(&alias.expr)?,
        Expr::BinaryExpr(BinaryExpr { left, op, right })
            if *op == Operator::Plus
                || !matches!(scope, Totality::AsOfDomain)
                    && matches!(op, Operator::Minus | Operator::Multiply) =>
        {
            // Ordinary SQL uses the wrapping Int64 kernels for these operators.
            left.get_type(schema)? == DataType::Int64
                && right.get_type(schema)? == DataType::Int64
                && total(left)?
                && total(right)?
        }
        Expr::BinaryExpr(BinaryExpr { left, op, right })
            if matches!(scope, Totality::BoundScalar)
                && matches!(op, Operator::Divide | Operator::Modulo) =>
        {
            let data_type = left.get_type(schema)?;
            if !data_type.is_integer() || right.get_type(schema)? != data_type {
                return Ok(false);
            }
            let literal = match unalias(right) {
                Expr::Cast(cast) => cast.expr.as_literal(),
                expr => expr.as_literal(),
            };
            let Some(divisor) = literal
                .filter(|value| value.data_type().is_integer())
                .and_then(|value| try_cast_literal_to_type(value, &data_type))
            else {
                return Ok(false);
            };
            // Arrow checks MIN / -1 for overflow and wraps MIN % -1.
            !divisor.is_null()
                && divisor != ScalarValue::new_zero(&data_type)?
                && (*op == Operator::Modulo
                    || data_type.is_unsigned_integer()
                    || divisor != ScalarValue::new_negative_one(&data_type)?)
                && total(left)?
        }
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
            matches!(
                op,
                Operator::Eq
                    | Operator::NotEq
                    | Operator::Lt
                    | Operator::LtEq
                    | Operator::Gt
                    | Operator::GtEq
                    | Operator::And
                    | Operator::Or
                    | Operator::IsDistinctFrom
                    | Operator::IsNotDistinctFrom
            ) && total_comparison(left, [right.as_ref()], schema, total)?
        }
        Expr::InList(list)
            if matches!(scope, Totality::Domain { .. } | Totality::BoundScalar) =>
        {
            total_comparison(&list.expr, &list.list, schema, total)?
        }
        Expr::Between(range)
            if matches!(scope, Totality::Domain { .. } | Totality::BoundScalar) =>
        {
            total_comparison(
                &range.expr,
                [range.low.as_ref(), range.high.as_ref()],
                schema,
                total,
            )?
        }
        Expr::IsNull(expr) | Expr::IsNotNull(expr) | Expr::Not(expr) => total(expr)?,
        Expr::ScalarFunction(call)
            if matches!(scope, Totality::BoundScalar)
                && call.func.signature().volatility
                    == datafusion_expr::Volatility::Immutable =>
        {
            let mut types = Vec::with_capacity(call.args.len());
            for arg in &call.args {
                if !total(arg)? {
                    return Ok(false);
                }
                types.push(arg.get_type(schema)?);
            }
            call.func.inner().is_infallible(&types)
        }
        Expr::Case(case) => {
            let comparison_type = if let Some(base) = &case.expr {
                let data_type = base.get_type(schema)?;
                if !exact_type(&data_type) || !total(base)? {
                    return Ok(false);
                }
                data_type
            } else {
                DataType::Boolean
            };
            for (when, then) in &case.when_then_expr {
                if when.get_type(schema)? != comparison_type
                    || !total(when)?
                    || !total(then)?
                {
                    return Ok(false);
                }
            }
            match &case.else_expr {
                Some(otherwise) => total(otherwise)?,
                None => true,
            }
        }
        Expr::Cast(cast) => {
            let source = cast.expr.get_type(schema)?;
            let target = cast.field.data_type();
            (total(&cast.expr)?
                && (&source == target
                    || matches!(cast.expr.as_ref(), Expr::Literal(value, _) if value.cast_to(target).is_ok())
                    || source == DataType::Null
                    || (matches!(scope, Totality::DirectAsOf | Totality::BoundScalar)
                        && source.is_integer() && target.is_integer()
                        && is_injective_cast(&source, target))
                    // Arrow's integer formatter can represent every signed or
                    // unsigned integer as UTF-8, and propagates NULL unchanged.
                    || (source.is_integer() && target.is_string())
                    || matches!((&source, target), (DataType::Utf8, DataType::Utf8View)
                        | (DataType::Int32, DataType::Int64)
                        | (DataType::UInt64 | DataType::Int64, DataType::Decimal128(20, 0)))
                    // Every timezone-free i64 microsecond or nanosecond timestamp
                    // fits in an i32 count of days.
                    || matches!((&source, target), (
                        DataType::Timestamp(TimeUnit::Microsecond | TimeUnit::Nanosecond, None),
                        DataType::Date32,
                    ))))
                || (target == &DataType::Int32
                    && aggregate::safe_grouping_mask(&cast.expr))
        }
        Expr::Exists(_)
        | Expr::ScalarSubquery(_)
        | Expr::InSubquery(_)
        | Expr::SetComparison(_) => admit_consumer(expr)?,
        _ => false,
    })
}

fn total_comparison<'a>(
    left: &Expr,
    right: impl IntoIterator<Item = &'a Expr>,
    schema: &DFSchema,
    total: impl Fn(&Expr) -> Result<bool>,
) -> Result<bool> {
    let data_type = left.get_type(schema)?;
    if !(exact_type(&data_type) || data_type == DataType::Decimal128(20, 0))
        || !total(left)?
    {
        return Ok(false);
    }
    for value in right {
        if value.get_type(schema)? != data_type || !total(value)? {
            return Ok(false);
        }
    }
    Ok(true)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FilterMapping {
    Unchanged,
    // A comparison and a correlated filter need different values of one
    // input. Keep both values available to the membership comparison.
    Computed,
    // A new scope or a shadowing output makes the old column name unsafe.
    Rebound,
}

// A projection checks expression names before a table alias drops qualifiers.
// Either "i.k" or "k" can therefore hide the column i.k. Neither name proves
// that the projected field still carries its value.
fn needs_column_alias(column: &Column, occupied: impl Fn(&str) -> bool) -> bool {
    occupied(&column.name) || column.relation.is_some() && occupied(&column.flat_name())
}

fn filter_mapping(mut plan: &LogicalPlan) -> FilterMapping {
    let mut mapping = FilterMapping::Unchanged;
    let mut computed = BTreeSet::new();
    let mut aliases = HashSet::new();
    let mut requalified = false;
    loop {
        match plan {
            LogicalPlan::Projection(projection) => {
                let schema = projection.input.schema();
                let mut inputs = BTreeSet::new();
                for (slot, expr) in projection.expr.iter().enumerate() {
                    if let Expr::Alias(alias) = expr {
                        aliases.insert(alias.name.as_str());
                    }
                    if computed.contains(&slot)
                        || !matches!(unalias(expr), Expr::Column(_))
                    {
                        inputs.extend(
                            expr.column_refs().into_iter().filter_map(|column| {
                                schema.maybe_index_of_column(column)
                            }),
                        );
                    }
                }
                computed = inputs;
                plan = &projection.input;
            }
            LogicalPlan::SubqueryAlias(alias) => {
                requalified = true;
                plan = &alias.input;
            }
            LogicalPlan::Filter(filter) => {
                let schema = filter.input.schema();
                for column in split_conjunction(&filter.predicate)
                    .into_iter()
                    .filter(|expr| expr.contains_outer())
                    .flat_map(Expr::column_refs)
                {
                    if requalified
                        || !aliases.is_empty()
                            && needs_column_alias(column, |name| aliases.contains(name))
                    {
                        return FilterMapping::Rebound;
                    }
                    if schema
                        .maybe_index_of_column(column)
                        .is_some_and(|slot| computed.contains(&slot))
                    {
                        mapping = FilterMapping::Computed;
                    }
                }
                plan = &filter.input;
            }
            _ => return mapping,
        }
    }
}

/// A single scan can fail on its first read. Only an in-memory snapshot
/// can also be read speculatively or again on each recursive iteration.
#[derive(Clone, Copy, Default)]
enum ScanMode {
    #[default]
    None,
    Snapshot,
    Single,
}

impl ScanMode {
    fn snapshot_only(self) -> Self {
        match self {
            Self::None => Self::None,
            Self::Snapshot | Self::Single => Self::Snapshot,
        }
    }

    fn admits(self, scan: &datafusion_expr::TableScan) -> bool {
        scan.filters.is_empty()
            && match self {
                Self::None => false,
                Self::Snapshot => scan.source.is_bounded_memory_scan(),
                // Keep the streaming route for known live inputs. Providers
                // report the actual boundedness when they plan the scan.
                Self::Single => {
                    !scan.source.declares_unbounded_stream()
                        && scan.source.cte_work_table_name().is_none()
                }
            }
    }
}

#[derive(Clone, Copy, Default)]
struct RewriteContext {
    scans: ScanMode,
    defer_asof_inputs: bool,
    retained_output: bool,
    fallible_operands: bool,
    join_operand: bool,
    ordered_dependency: bool,
    shared_dependency: bool,
    recursive_step: bool,
    cte_demand: bool,
    volatile_cte_body: bool,
    occurrence_payloads: bool,
    speculative: bool,
}

impl RewriteContext {
    fn total(self) -> Self {
        Self {
            retained_output: false,
            fallible_operands: false,
            join_operand: false,
            recursive_step: false,
            cte_demand: false,
            volatile_cte_body: false,
            ..self
        }
    }

    fn speculative(self) -> Self {
        Self {
            speculative: true,
            scans: self.scans.snapshot_only(),
            defer_asof_inputs: false,
            ..self.total()
        }
    }
}

#[cfg_attr(feature = "recursive_protection", recursive::recursive)]
fn can_use_frontier(
    plan: &LogicalPlan,
    mode: DependencyMode,
    outside: bool,
    context: RewriteContext,
) -> Result<bool> {
    let dependencies = mode != DependencyMode::None;
    let scope = if mode == DependencyMode::AsOfOperand {
        Totality::AsOfDomain
    } else {
        Totality::Domain {
            outer: dependencies,
        }
    };
    match plan {
        LogicalPlan::Values(values) => {
            for expr in values.values.iter().flatten() {
                if !scope.check(expr, &values.schema)? {
                    return Ok(false);
                }
            }
        }
        LogicalPlan::EmptyRelation(_)
        | LogicalPlan::SubqueryAlias(_)
        | LogicalPlan::Distinct(Distinct::All(_))
        | LogicalPlan::Union(_) => {}
        LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(_))
            if !context.speculative => {}
        LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(cte))
            if !context.speculative =>
        {
            let volatile = sharing::observable_cte(cte)?;
            if volatile
                && !(context.cte_demand
                    && sharing::supports_volatile_cte_body(cte.body())
                    && sharing::demands_cte(cte.continuation(), cte.id()))
            {
                return Ok(false);
            }
            return Ok(can_use_frontier(
                cte.body(),
                mode,
                false,
                RewriteContext {
                    volatile_cte_body: volatile,
                    ..context.total()
                },
            )? && can_use_frontier(cte.continuation(), mode, false, context)?);
        }
        LogicalPlan::RecursiveQuery(query)
            if !context.speculative && sharing::working_table(query)?.is_some() =>
        {
            return Ok(can_use_frontier(
                &query.static_term,
                mode,
                false,
                context.total(),
            )? && can_use_frontier(
                &query.recursive_term,
                mode,
                false,
                RewriteContext {
                    defer_asof_inputs: false,
                    scans: context.scans.snapshot_only(),
                    recursive_step: context.fallible_operands,
                    ..context.total()
                },
            )?);
        }
        LogicalPlan::TableScan(scan)
            if !context.speculative && scan.source.cte_work_table_name().is_some() => {}
        plan if set_operation(plan).is_some_and(sets::total_set_comparisons) => {}
        LogicalPlan::Join(join) if sets::distinct_set_keys(join)? => {}
        LogicalPlan::TableScan(scan) if context.scans.admits(scan) => {}
        LogicalPlan::Projection(projection) => {
            let schema = projection.input.schema();
            let retained_output = outside && context.retained_output;
            let mut input_retained_output = retained_output;
            for expr in &projection.expr {
                let independent = outside
                    && (retained_output
                        || context.ordered_dependency
                        || context.shared_dependency)
                    && independent_expression(expr)?;
                input_retained_output &= independent;
                let admit_consumer = |child: &Expr| {
                    if mode == DependencyMode::IndependentProjections {
                        return Ok(true);
                    }
                    let Some((subquery, consumer)) = Consumer::from_expr(child)? else {
                        return Ok(false);
                    };
                    let context = if std::ptr::eq(unalias(expr), child) {
                        context.total()
                    } else {
                        context.speculative()
                    };
                    Ok(dependencies
                        && supports_projected_consumer(
                            &consumer,
                            &subquery.subquery,
                            schema,
                            context,
                        )?)
                };
                if !(independent
                    || outside && retained_projection(expr, &admit_consumer)?
                    || total_with_consumers(expr, schema, scope, &admit_consumer)?
                    || context.recursive_step
                        && sharing::iteration_projection(
                            expr,
                            &projection.input,
                            dependencies,
                        )?
                    || context.volatile_cte_body
                        && (context.occurrence_payloads
                            && matches!(unalias(expr), Expr::OuterReferenceColumn(field, _)
                                if dependencies && field.data_type() == &DataType::Float64)
                            || joins::volatile_scalar(
                                unalias(expr),
                                projection.input.schema(),
                                dependencies,
                            )?)
                    || context.fallible_operands
                        && context.join_operand
                        && joins::volatile_scalar(
                            unalias(expr),
                            projection.input.schema(),
                            dependencies,
                        )?)
                {
                    return Ok(false);
                }
            }
            // An output expression stays above its rewritten input. A projection
            // that owns a subquery can materialize that input to build bindings,
            // so expressions below it still need the ordinary admission proof.
            return can_use_frontier(
                &projection.input,
                mode,
                outside,
                RewriteContext {
                    retained_output: input_retained_output,
                    ..context
                },
            );
        }
        // An immutable custom accumulator can still fail, even on total inputs.
        LogicalPlan::Aggregate(aggregate)
            if !context.speculative
                && aggregate::supports_aggregate(
                    aggregate,
                    dependencies,
                    context.fallible_operands,
                )? =>
        {
            if dependencies
                && let Some(source) = aggregate::matched_group_source(aggregate)?
            {
                return can_use_frontier(source, mode, false, context);
            }
        }
        LogicalPlan::Filter(filter) => {
            for expr in split_conjunction(&filter.predicate) {
                if let Some((subquery, consumer)) = Consumer::from_expr(expr)? {
                    if !dependencies
                        || !match consumer {
                            Consumer::Exists { .. } => true,
                            Consumer::Mark(mark) => {
                                (filter_mapping(&subquery.subquery)
                                    != FilterMapping::Unchanged
                                    || has_aggregate(&subquery.subquery)?
                                    || joins::has_join(&subquery.subquery)?
                                    || ordered::has_ordered(&subquery.subquery)?)
                                    && supports_mark(
                                        &mark,
                                        &subquery.subquery,
                                        filter.input.schema(),
                                    )?
                            }
                            _ => false,
                        }
                        || !can_use_frontier(
                            &subquery.subquery,
                            DependencyMode::Joint,
                            false,
                            context.total(),
                        )?
                    {
                        return Ok(false);
                    }
                } else if !scope.check(expr, filter.input.schema())? {
                    return Ok(false);
                }
            }
            // A shared left bag has no order guarantee. An explicit sort can
            // surround this rewrite but cannot be absorbed into that bag.
            return can_use_frontier(
                &filter.input,
                mode,
                false,
                RewriteContext {
                    cte_demand: false,
                    ..context
                },
            );
        }
        LogicalPlan::Join(join)
            if dependencies && lateral_subquery(&join.right).is_some() =>
        {
            let subquery = lateral_subquery(&join.right).expect("matched lateral join");
            return Ok(matches!(join.join_type, JoinType::Inner | JoinType::Left)
                && join.join_constraint == JoinConstraint::On
                && joins::supports_join(join, false, context.total())?
                && can_use_frontier(&join.left, mode, false, context.total())?
                && can_use_frontier(
                    &subquery.subquery,
                    DependencyMode::Joint,
                    false,
                    context,
                )?);
        }
        LogicalPlan::Join(join) if joins::supports_join(join, dependencies, context)? => {
            return joins::supports_operands(
                &join.left,
                &join.right,
                matches!(
                    join.join_type,
                    JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full
                ),
                mode,
                context,
            );
        }
        LogicalPlan::AsOfJoin(join) if joins::supports_asof(join, dependencies)? => {
            if let Some(subquery) = lateral_subquery(&join.right) {
                // Only the actual lowering sees inherited bindings and the final
                // USING keys. It must approve each deferred input at that occurrence.
                let operand = |plan: &Arc<LogicalPlan>, side| -> Result<bool> {
                    Ok(can_use_frontier(
                        plan,
                        DependencyMode::AsOfOperand,
                        false,
                        RewriteContext {
                            defer_asof_inputs: false,
                            ..context.total()
                        },
                    )? || context.defer_asof_inputs
                        && join_input::can_defer_asof_input(plan, side)?)
                };
                return Ok(dependencies
                    && operand(&join.left, JoinSide::Left)?
                    && operand(&subquery.subquery, JoinSide::Right)?);
            }
            return joins::supports_operands(
                &join.left,
                &join.right,
                true,
                mode,
                context,
            );
        }
        LogicalPlan::Window(window)
            if !context.speculative
                && ordered::supports_window(
                    window,
                    dependencies,
                    context.fallible_operands,
                )? => {}
        LogicalPlan::Distinct(Distinct::On(distinct))
            if ordered::supports_distinct_on(distinct, dependencies)? => {}
        LogicalPlan::Limit(limit)
            if outside || ordered::slice_bounds(limit)?.is_some() =>
        {
            return can_use_frontier(&limit.input, mode, outside, context.total());
        }
        LogicalPlan::Sort(sort)
            if (outside
                && (context.ordered_dependency || context.shared_dependency)
                && ordered::independent_sort(&sort.expr)?)
                || ordered::supports_sort(
                    &sort.expr,
                    sort.input.schema(),
                    dependencies,
                )? =>
        {
            let context = if sort.fetch.is_some() {
                context.total()
            } else {
                context
            };
            return can_use_frontier(&sort.input, mode, outside, context);
        }
        _ => return Ok(false),
    }
    let outside = outside && matches!(plan, LogicalPlan::SubqueryAlias(_));
    for input in plan.inputs() {
        if !can_use_frontier(input, mode, outside, context)? {
            return Ok(false);
        }
    }
    Ok(true)
}

// These expressions remain above the rewritten input and are not evaluated
// while building a binding domain.
pub(super) fn independent_expression(expr: &Expr) -> Result<bool> {
    Ok(!expr.exists(|expr| {
        Ok(subquery(expr).is_some() || matches!(expr, Expr::OuterReferenceColumn(..)))
    })?)
}

// The projection above the dependent operators keeps evaluating its expression
// using the native CASE mask. Only the extracted consumers need an eager proof.
fn retained_projection(
    expr: &Expr,
    admit_consumer: &impl Fn(&Expr) -> Result<bool>,
) -> Result<bool> {
    let mut has_consumer = false;
    let unsupported = expr.exists(|child| {
        if subquery(child).is_some() {
            has_consumer = true;
            return Ok(!admit_consumer(child)?);
        }
        Ok(matches!(
            child,
            Expr::OuterReferenceColumn(..)
                | Expr::Lambda(_)
                | Expr::HigherOrderFunction(_)
                | Expr::AggregateFunction(_)
                | Expr::WindowFunction(_)
        ))
    })?;
    Ok(has_consumer && !unsupported)
}

// A hashable IN can use one null-aware join. An ordinary quantified
// comparison needs a second search when the result can be UNKNOWN.
pub(super) fn needs_shared_mark_input(expr: &Expr, schema: &DFSchema) -> Result<bool> {
    let (probe, right) = match expr {
        Expr::SetComparison(c) => (&c.expr, &c.subquery.subquery),
        Expr::InSubquery(i) => (&i.expr, &i.subquery.subquery),
        _ => return Ok(false),
    };
    let [field] = right.schema().fields().as_ref() else {
        return Ok(false);
    };
    Ok((field.is_nullable() || probe.nullable(schema)?)
        && (matches!(expr, Expr::SetComparison(_))
            || !can_hash(field.data_type())
            || !can_hash(&probe.get_type(schema)?))
        && reads_provider(right)?)
}

pub(super) fn can_repeat_scalar(query: &Subquery) -> Result<bool> {
    let context = RewriteContext {
        scans: ScanMode::Snapshot,
        ..Default::default()
    };
    Ok(query.outer_ref_columns.is_empty()
        && can_use_frontier(
            &query.subquery,
            DependencyMode::None,
            false,
            context.speculative(),
        )?)
}

pub(super) fn can_join_local_predicate(expr: &Expr, schema: &DFSchema) -> Result<bool> {
    if !matches!(
        expr,
        Expr::Exists(_) | Expr::InSubquery(_) | Expr::SetComparison(_)
    ) {
        return Ok(false);
    }
    let Some((query, consumer)) = Consumer::from_expr(expr)? else {
        return Ok(false);
    };
    if !query.outer_ref_columns.iter().all(|capture| {
        matches!(capture, Expr::OuterReferenceColumn(field, column)
            if demand::unique_capture(schema, field, column).is_some())
    }) {
        return Ok(false);
    }
    // A conditional EXISTS already runs on demand. A mark join may evaluate
    // both the probe and the input before the enclosing expression needs them.
    if let Consumer::Mark(mark) = consumer {
        let context = RewriteContext {
            scans: ScanMode::Snapshot,
            ..Default::default()
        };
        return Ok(!mark.left.iter().any(Expr::contains_outer)
            && supports_mark(&mark, &query.subquery, schema)?
            && can_use_frontier(
                &query.subquery,
                DependencyMode::Joint,
                false,
                context.speculative(),
            )?);
    }
    Ok(true)
}

fn supports_projected_consumer(
    consumer: &Consumer,
    right: &LogicalPlan,
    schema: &DFSchema,
    context: RewriteContext,
) -> Result<bool> {
    let admitted = match consumer {
        Consumer::Exists { .. } => true,
        Consumer::Single { at_most_one } => {
            *at_most_one && right.schema().fields().len() == 1
        }
        Consumer::Mark(mark) => supports_mark(mark, right, schema)?,
        Consumer::Apply(_) | Consumer::AsOf => false,
    };
    Ok(admitted && can_use_frontier(right, DependencyMode::Joint, false, context)?)
}

fn supports_mark(
    mark: &consumer::Mark,
    subquery: &LogicalPlan,
    schema: &DFSchema,
) -> Result<bool> {
    let fields = subquery.schema().fields();
    if !matches!(
        mark.comparison,
        Operator::Eq
            | Operator::NotEq
            | Operator::Lt
            | Operator::LtEq
            | Operator::Gt
            | Operator::GtEq
    ) || mark.left.len() != fields.len()
    {
        return Ok(false);
    }
    for (expr, field) in mark.left.iter().zip(fields) {
        if !total(expr, schema, true)?
            || !exact_type(field.data_type())
            || &expr.get_type(schema)? != field.data_type()
        {
            return Ok(false);
        }
    }
    Ok(true)
}

fn fully_demanded_lateral(mut plan: &LogicalPlan) -> bool {
    loop {
        match plan {
            LogicalPlan::Projection(_) | LogicalPlan::SubqueryAlias(_) => {
                plan = plan.inputs()[0];
            }
            LogicalPlan::Sort(sort) if sort.fetch.is_none() => plan = &sort.input,
            LogicalPlan::Join(join) => return lateral_subquery(&join.right).is_some(),
            _ => return false,
        }
    }
}

fn streaming_equality(plan: &LogicalPlan, index: &BindingIndex) -> Result<Option<Join>> {
    let [dependency] = index.dependencies.as_slice() else {
        return Ok(None);
    };
    if !matches!(dependency.consumer, Consumer::Exists { negated: false }) {
        return Ok(None);
    }
    let mut outer = plan;
    let filter = loop {
        match outer {
            LogicalPlan::Filter(filter)
                if matches!(filter.predicate, Expr::Exists(_)) =>
            {
                break filter;
            }
            LogicalPlan::Projection(_)
            | LogicalPlan::SubqueryAlias(_)
            | LogicalPlan::Sort(_)
            | LogicalPlan::Limit(_) => outer = outer.inputs()[0],
            _ => return Ok(None),
        }
    };
    let mut source = filter.input.as_ref();
    while matches!(
        source,
        LogicalPlan::Projection(_) | LogicalPlan::SubqueryAlias(_)
    ) {
        source = source.inputs()[0];
    }
    if !matches!(source, LogicalPlan::TableScan(_)) {
        return Ok(None);
    }

    let mut inner = dependency.right.as_ref();
    while let LogicalPlan::Projection(projection) = inner {
        for expr in &projection.expr {
            if !total(expr, projection.input.schema(), false)? {
                return Ok(None);
            }
        }
        inner = &projection.input;
    }
    let LogicalPlan::Filter(inner) = inner else {
        return Ok(None);
    };
    let Expr::BinaryExpr(BinaryExpr {
        left,
        op: Operator::Eq,
        right,
    }) = &inner.predicate
    else {
        return Ok(None);
    };
    let ((Expr::Column(local), Expr::OuterReferenceColumn(field, capture))
    | (Expr::OuterReferenceColumn(field, capture), Expr::Column(local))) =
        (left.as_ref(), right.as_ref())
    else {
        return Ok(None);
    };
    if !exact_type(field.data_type())
        || field.data_type() != inner.input.schema().field_from_column(local)?.data_type()
        || !can_use_frontier(
            &inner.input,
            DependencyMode::None,
            false,
            RewriteContext::default(),
        )?
    {
        return Ok(None);
    }
    let capture = filter.input.schema().index_of_column(capture)?;
    if filter.input.schema().field(capture).data_type() != field.data_type() {
        return Ok(None);
    }
    // RightSemi probes the outer while the finite inner is the build side.
    Join::try_new(
        Arc::clone(&inner.input),
        Arc::clone(&filter.input),
        vec![(
            Expr::Column(local.clone()),
            column_at(filter.input.schema(), capture),
        )],
        None,
        JoinType::RightSemi,
        JoinConstraint::On,
        NullEquality::NullEqualsNothing,
        false,
    )
    .map(Some)
}

struct Domain {
    scan: RewrittenSubtree,
}

pub(super) fn reads_provider(plan: &LogicalPlan) -> Result<bool> {
    plan.exists(|node| {
        Ok(matches!(node, LogicalPlan::TableScan(scan)
            if !scan.source.is_bounded_memory_scan()
                && scan.source.cte_work_table_name().is_none()))
    })
}

impl Domain {
    fn join_input(&self, input: Arc<LogicalPlan>) -> Result<LogicalPlan> {
        let input = if reads_provider(&input)? {
            require_request(&self.scan.plan, input)?
        } else {
            input
        };
        cross_join(input, Arc::clone(&self.scan.plan))
    }
}

// An empty outer input must leave a fallible scan unopened. Both the semi
// join and the result read the same materialized requests.
fn require_request(
    requests: &Arc<LogicalPlan>,
    input: Arc<LogicalPlan>,
) -> Result<Arc<LogicalPlan>> {
    let request = LogicalPlan::Limit(datafusion_expr::Limit {
        skip: None,
        fetch: Some(Box::new(lit(1i64))),
        input: Arc::clone(requests),
    });
    Ok(Arc::new(LogicalPlan::Join(Join::try_new(
        Arc::new(request),
        input,
        vec![],
        None,
        JoinType::RightSemi,
        JoinConstraint::On,
        NullEquality::NullEqualsNothing,
        false,
    )?)))
}

struct Frontier<'a> {
    index: &'a BindingIndex,
    time_zone: Option<&'a str>,
    operators: BTreeMap<InputEdge, OperatorId>,
    owners: BTreeMap<OperatorId, Vec<usize>>,
    retained_projections: BTreeSet<OperatorId>,
    accesses: BTreeMap<Binding, Vec<OperatorId>>,
    cte_reads: BTreeMap<OperatorId, MaterializedCteId>,
    ctes: BTreeMap<MaterializedCteId, sharing::SharedInput>,
    inferred_groups: BTreeSet<MaterializedCteId>,
    work_tables: BTreeMap<OperatorId, sharing::SharedInput>,
    volatile_join_evaluations: BTreeSet<OperatorId>,
    join_applies: BTreeSet<usize>,
    names: HashSet<String>,
    next_name: usize,
    processed: BTreeSet<usize>,
}

impl<'a> Frontier<'a> {
    fn new(
        index: &'a BindingIndex,
        plan: &LogicalPlan,
        time_zone: Option<&'a str>,
        join_applies: BTreeSet<usize>,
        retained: &BTreeSet<usize>,
    ) -> Result<Self> {
        let operators = index
            .operators
            .iter()
            .enumerate()
            .map(|(id, occurrence)| (occurrence.input, OperatorId(id)))
            .collect();
        let mut owners = BTreeMap::<_, Vec<_>>::new();
        let mut retained_projections = BTreeSet::new();
        let mut accesses = BTreeMap::<_, Vec<_>>::new();
        for (id, dependency) in index.dependencies.iter().enumerate() {
            if retained.contains(&id) {
                if dependency.usage.outer_projection.is_some() {
                    retained_projections.insert(dependency.owner.operator);
                }
                continue;
            }
            owners
                .entry(dependency.owner.operator)
                .or_default()
                .push(id);
            for access in &dependency.accesses {
                accesses
                    .entry(access.binding)
                    .or_default()
                    .push(access.at.operator);
            }
        }
        for operators in accesses.values_mut() {
            operators.sort_unstable();
        }
        let volatile_join_evaluations = index
            .operators
            .iter()
            .enumerate()
            .filter_map(|(i, node)| {
                node.volatile_join_evaluation.then_some(OperatorId(i))
            })
            .collect();
        let cte_reads = index
            .operators
            .iter()
            .enumerate()
            .filter_map(|(position, occurrence)| {
                occurrence.cte_read.map(|id| (OperatorId(position), id))
            })
            .collect();
        let mut names = HashSet::new();
        plan.apply_with_subqueries(|node| {
            // Generated names serve as both field names and relation aliases.
            // Reusing a qualifier can turn a comparison into a self-comparison.
            for (qualifier, field) in node.schema().iter() {
                names.insert(field.name().clone());
                if let Some(relation) = qualifier {
                    names.insert(relation.table().to_owned());
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(Self {
            index,
            time_zone,
            operators,
            owners,
            retained_projections,
            accesses,
            cte_reads,
            ctes: BTreeMap::new(),
            inferred_groups: BTreeSet::new(),
            work_tables: BTreeMap::new(),
            volatile_join_evaluations,
            join_applies,
            names,
            next_name: 0,
            processed: BTreeSet::new(),
        })
    }

    fn name(&mut self) -> String {
        loop {
            self.next_name += 1;
            let candidate = format!("__datafusion_binding_{}", self.next_name);
            if self.names.insert(candidate.clone()) {
                return candidate;
            }
        }
    }

    #[cfg_attr(feature = "recursive_protection", recursive::recursive)]
    fn rewrite(
        &mut self,
        plan: &Arc<LogicalPlan>,
        edge: InputEdge,
        domain: Option<&Domain>,
    ) -> Result<RewrittenSubtree> {
        let operator = *self.operators.get(&edge).ok_or_else(|| {
            internal_datafusion_err!("missing original occurrence at {edge:?}")
        })?;
        let end = self.index.operators[operator.0].end;
        if let Some(shared) = self.work_tables.get(&operator) {
            let read = shared.read(plan, None)?;
            return self.match_shared_read(plan, read, shared.narrowed_domain(domain));
        }
        if let LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(scan)) =
            plan.as_ref()
            && let Some(shared) = self.ctes.get(&scan.id())
        {
            let read = shared.read(plan, scan.projection())?;
            return self.match_shared_read(plan, read, shared.narrowed_domain(domain));
        }
        let reads_shared = self
            .cte_reads
            .range(operator..end)
            .any(|(_, id)| self.ctes.contains_key(id))
            || self.work_tables.range(operator..end).next().is_some();
        let active =
            domain.filter(|domain| {
                reads_shared
                    || domain.scan.output.representatives.keys().any(|binding| {
                        match binding.slot {
                            BindingSlot::Occurrence(_) => self
                                .volatile_join_evaluations
                                .range(operator..end)
                                .next()
                                .is_some(),
                            BindingSlot::Value(_) => {
                                self.accesses.get(binding).is_some_and(|accesses| {
                                    accesses
                                        .get(
                                            accesses.partition_point(|access| {
                                                *access < operator
                                            }),
                                        )
                                        .is_some_and(|&access| access < end)
                                })
                            }
                        }
                    })
            });
        let pending = self.owners.range(operator..end).next().is_some();
        let result = if !pending && !reads_shared && active.is_none() {
            RewrittenSubtree::unchanged(plan)?
        } else {
            self.rewrite_node(plan, operator, active)?
        };
        match (active, domain) {
            (None, Some(domain)) => {
                let representatives = append_bindings(&result, &domain.scan);
                let joined = domain.join_input(result.plan)?;
                checked(plan, joined, representatives)
            }
            _ => Ok(result),
        }
    }

    fn rewrite_node(
        &mut self,
        plan: &Arc<LogicalPlan>,
        operator: OperatorId,
        domain: Option<&Domain>,
    ) -> Result<RewrittenSubtree> {
        let child = |this: &mut Self, plan, ordinal| {
            this.rewrite(plan, InputEdge::Child(operator, ordinal), domain)
        };
        match plan.as_ref() {
            LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(cte)) => {
                self.materialized_cte(plan, cte, operator, domain)
            }
            LogicalPlan::RecursiveQuery(query) => {
                self.recursive(plan, query, operator, domain)
            }
            LogicalPlan::Filter(filter) => {
                let mut result = child(self, &filter.input, 0)?;
                let mut clauses = Vec::new();
                for predicate in split_conjunction(&filter.predicate) {
                    if Consumer::from_expr(predicate)?.is_none() {
                        clauses.push(self.bind(predicate, operator, &result)?);
                    }
                }
                if let Some(predicate) = conjunction(clauses) {
                    result.plan = Arc::new(LogicalPlan::Filter(Filter::try_new(
                        predicate,
                        result.plan,
                    )?));
                }
                if let Some(owners) = self.owners.get(&operator).cloned() {
                    for dependency in owners {
                        if let Some(joined) =
                            self.direct_predicate_join(&result, dependency)?
                        {
                            result.plan = Arc::new(joined);
                        } else if matches!(
                            self.index.dependencies[dependency].consumer,
                            Consumer::Exists { .. }
                        ) {
                            result = self.exists(result, dependency)?;
                        } else {
                            let (mut marked, predicate) =
                                self.projected_consumer(result, dependency, None)?;
                            let visible = marked
                                .output
                                .visible
                                .iter()
                                .map(|&slot| column_at(marked.plan.schema(), slot))
                                .collect();
                            marked.plan = Arc::new(LogicalPlan::Filter(Filter::try_new(
                                predicate,
                                marked.plan,
                            )?));
                            result = project(plan, visible, &marked)?;
                        }
                    }
                }
                Ok(result)
            }
            LogicalPlan::Aggregate(aggregate) => {
                let input = child(self, &aggregate.input, 0)?;
                self.aggregate(plan, aggregate, operator, input, domain)
            }
            LogicalPlan::Projection(projection) => {
                let mut result = child(self, &projection.input, 0)?;
                let mut expressions = Vec::with_capacity(projection.expr.len());
                let owners = self.owners.get(&operator).cloned().unwrap_or_default();
                let estimated_outer_rows = if owners.iter().any(|&id| {
                    matches!(
                        self.index.dependencies[id].consumer,
                        Consumer::Single { .. }
                    )
                }) {
                    equality::estimated_input_rows(&projection.input)
                } else {
                    None
                };
                let mut owners = owners.into_iter().peekable();
                let mixed = self.retained_projections.contains(&operator);
                let mut projected_values = Vec::new();
                for (slot, expression) in projection.expr.iter().enumerate() {
                    let mut replacements = BTreeMap::new();
                    while let Some(id) = owners
                        .next_if(|&id| self.index.dependencies[id].usage.root == slot)
                    {
                        let (rewritten, value) =
                            self.projected_consumer(result, id, estimated_outer_rows)?;
                        result = rewritten;
                        replacements.insert(
                            self.index.dependencies[id].usage.path.clone(),
                            value,
                        );
                    }
                    let expression = if replacements.is_empty() {
                        expression.clone()
                    } else {
                        let rewritten = replace_consumers(
                            expression.clone(),
                            &mut Vec::new(),
                            &mut replacements,
                            &mut |original, value| {
                                let value = if consumer::two_valued_mark(
                                    original,
                                    projection.input.schema(),
                                )? {
                                    value.is_true()
                                } else {
                                    value
                                };
                                if !mixed {
                                    return Ok(value);
                                }
                                let name = self.name();
                                let (_, field) =
                                    original.to_field(projection.input.schema())?;
                                let field = Arc::unwrap_or_clone(field).with_name(&name);
                                projected_values
                                    .push((value.alias(&name), (None, Arc::new(field))));
                                Ok(Expr::Column(Column::from_name(name)))
                            },
                        )?
                        .data;
                        if !replacements.is_empty() {
                            return internal_err!("missing indexed projection subquery");
                        }
                        rewritten
                    };
                    expressions.push(self.bind(&expression, operator, &result)?);
                }
                if !projected_values.is_empty() {
                    // Extra join columns can hide an unqualified capture. Give
                    // each result a private name and its original nullability,
                    // since a left join can make even COUNT look nullable.
                    let schema = projection.input.schema();
                    let (columns, fields) = schema
                        .iter()
                        .zip(&result.output.visible)
                        .map(|((relation, field), &slot)| {
                            (
                                column_at(result.plan.schema(), slot),
                                (relation.cloned(), Arc::clone(field)),
                            )
                        })
                        .chain(projected_values)
                        .unzip();
                    let schema = DFSchema::new_with_metadata(
                        fields,
                        schema.as_ref().metadata().clone(),
                    )?;
                    let input = Projection::try_new_with_schema(
                        columns,
                        result.plan,
                        Arc::new(schema),
                    )?;
                    result = checked(
                        &projection.input,
                        LogicalPlan::Projection(input),
                        BTreeMap::new(),
                    )?;
                }
                project(plan, expressions, &result)
            }
            LogicalPlan::Distinct(Distinct::All(input)) => {
                let result = child(self, input, 0)?;
                self.distinct(plan, &result)
            }
            LogicalPlan::Union(union) => {
                let inputs = union
                    .inputs
                    .iter()
                    .enumerate()
                    .map(|(ordinal, input)| child(self, input, ordinal))
                    .collect::<Result<Vec<_>>>()?;
                self.union(plan, union, &inputs)
            }
            plan if let Some(set) = set_operation(plan) => {
                let (left, right) = set.sides();
                let left_result = child(self, left, 0)?;
                let right_result = child(self, right, 1)?;
                self.set_all(plan, set, &left_result, &right_result)
            }
            LogicalPlan::Join(join) if sets::distinct_set_keys(join)? => {
                let left = child(self, &join.left, 0)?;
                let right = child(self, &join.right, 1)?;
                self.set_distinct(plan, join, &left, &right)
            }
            LogicalPlan::Join(Join { left, right, .. })
            | LogicalPlan::AsOfJoin(AsOfJoin { left, right, .. })
                if lateral_subquery(right).is_some() =>
            {
                let left = child(self, left, 0)?;
                let id = self
                    .owners
                    .get(&operator)
                    .and_then(|ids| ids.first())
                    .copied()
                    .ok_or_else(|| {
                        internal_datafusion_err!("missing lateral consumer")
                    })?;
                self.lateral(plan, right, left, id)
            }
            LogicalPlan::Join(join) => {
                let left = child(self, &join.left, 0)?;
                let right = child(self, &join.right, 1)?;
                self.ordinary_join(plan, join, operator, left, right)
            }
            LogicalPlan::AsOfJoin(join) => {
                let left = child(self, &join.left, 0)?;
                let right = child(self, &join.right, 1)?;
                self.asof_join(plan, join, operator, left, right, None)
            }
            LogicalPlan::SubqueryAlias(alias) => {
                let result = child(self, &alias.input, 0)?;
                let aliased = LogicalPlan::SubqueryAlias(SubqueryAlias::try_new(
                    result.plan,
                    alias.alias.clone(),
                )?);
                checked(plan, aliased, result.output.representatives)
            }
            LogicalPlan::Values(values) => {
                let Some(domain) = domain else {
                    return internal_err!("correlated VALUES has no binding domain");
                };
                let mut rows = values
                    .values
                    .iter()
                    .map(|row| {
                        let expressions = row
                            .iter()
                            .map(|expr| self.bind(expr, operator, &domain.scan))
                            .collect::<Result<Vec<_>>>()?;
                        project(plan, expressions, &domain.scan)
                    })
                    .collect::<Result<Vec<_>>>()?;
                if rows.len() == 1 {
                    return Ok(rows.swap_remove(0));
                }
                let representatives = rows
                    .first()
                    .ok_or_else(|| internal_datafusion_err!("empty correlated VALUES"))?
                    .output
                    .representatives
                    .clone();
                let inputs = rows.into_iter().map(|row| row.plan).collect();
                checked(
                    plan,
                    LogicalPlan::Union(Union::try_new(inputs)?),
                    representatives,
                )
            }
            LogicalPlan::Window(window) => {
                let input = child(self, &window.input, 0)?;
                self.window(plan, window, operator, input)
            }
            LogicalPlan::Distinct(Distinct::On(distinct)) => {
                let input = child(self, &distinct.input, 0)?;
                self.distinct_on(plan, distinct, operator, input)
            }
            LogicalPlan::Sort(sort) => {
                let input = child(self, &sort.input, 0)?;
                self.sort(plan, sort, operator, input)
            }
            LogicalPlan::Limit(limit) => {
                let input = child(self, &limit.input, 0)?;
                self.slice(plan, limit, input)
            }
            _ => internal_err!("missing admitted top-down decorrelation operator"),
        }
    }

    fn bind(
        &self,
        expression: &Expr,
        operator: OperatorId,
        input: &RewrittenSubtree,
    ) -> Result<Expr> {
        expression
            .clone()
            .transform_up(|expr| {
                let Expr::OuterReferenceColumn(field, column) = &expr else {
                    return Ok(Transformed::no(expr));
                };
                let binding = self.binding(operator, field, column)?;
                Ok(Transformed::yes(representative(input, binding)?))
            })
            .data()
    }

    fn binding(
        &self,
        operator: OperatorId,
        field: &FieldRef,
        column: &Column,
    ) -> Result<&Binding> {
        self.index
            .references
            .get(&operator)
            .and_then(|references| references.get(&(Arc::as_ptr(field), column.clone())))
            .ok_or_else(|| {
                internal_datafusion_err!("missing resolved outer reference {column}")
            })
    }
}

#[cfg_attr(feature = "recursive_protection", recursive::recursive)]
fn replace_consumers(
    expr: Expr,
    path: &mut Vec<usize>,
    replacements: &mut BTreeMap<Vec<usize>, Expr>,
    replacement: &mut impl FnMut(&Expr, Expr) -> Result<Expr>,
) -> Result<Transformed<Expr>> {
    if let Some(value) = replacements.remove(path.as_slice()) {
        if subquery(&expr).is_none() {
            return internal_err!("the indexed projection expression is not a subquery");
        }
        return Ok(Transformed::yes(replacement(&expr, value)?));
    }
    if !replacements.keys().any(|key| key.starts_with(path)) {
        return Ok(Transformed::no(expr));
    }
    // The admitted projection expressions use the same child ordinals as
    // binding analysis. Leave the native evaluation of their parent intact.
    let mut ordinal = 0;
    expr.map_children(|child| {
        path.push(ordinal);
        ordinal += 1;
        let result = replace_consumers(child, path, replacements, replacement);
        path.pop();
        result
    })
}

pub(super) fn column_at(schema: &DFSchema, slot: usize) -> Expr {
    Expr::Column(schema.qualified_field(slot).into())
}

fn representative(input: &RewrittenSubtree, binding: &Binding) -> Result<Expr> {
    let slot = input.output.representatives.get(binding).ok_or_else(|| {
        internal_datafusion_err!("missing representative for binding {binding:?}")
    })?;
    Ok(column_at(input.plan.schema(), *slot))
}

// An occurrence determines the values captured from its own input row.
fn identity_slots(
    slots: &BTreeMap<Binding, usize>,
) -> impl Iterator<Item = (&Binding, &usize)> {
    let occurrence_owners = slots
        .keys()
        .filter_map(|binding| {
            matches!(binding.slot, BindingSlot::Occurrence(_)).then_some(binding.owner)
        })
        .collect::<BTreeSet<_>>();
    slots.iter().filter(move |(binding, _)| {
        matches!(binding.slot, BindingSlot::Occurrence(_))
            || !occurrence_owners.contains(&binding.owner)
    })
}

fn binding_keys(
    left: &LogicalPlan,
    right: &RewrittenSubtree,
    slots: &BTreeMap<Binding, usize>,
) -> Result<Vec<(Expr, Expr)>> {
    identity_slots(slots)
        .map(|(binding, &slot)| {
            Ok((
                column_at(left.schema(), slot),
                representative(right, binding)?,
            ))
        })
        .collect()
}

fn checked(
    original: &LogicalPlan,
    rewritten: LogicalPlan,
    representatives: BTreeMap<Binding, usize>,
) -> Result<RewrittenSubtree> {
    let output = OutputMap::checked(
        original.schema(),
        rewritten.schema(),
        (0..original.schema().fields().len()).collect(),
        representatives,
    )?;
    Ok(RewrittenSubtree {
        plan: Arc::new(rewritten),
        output,
    })
}

fn append_bindings(
    left: &RewrittenSubtree,
    right: &RewrittenSubtree,
) -> BTreeMap<Binding, usize> {
    let mut representatives = left.output.representatives.clone();
    let width = left.plan.schema().fields().len();
    representatives.extend(
        right
            .output
            .representatives
            .iter()
            .map(|(&key, &slot)| (key, width + slot)),
    );
    representatives
}

fn project(
    original: &LogicalPlan,
    expressions: Vec<Expr>,
    input: &RewrittenSubtree,
) -> Result<RewrittenSubtree> {
    let schema = original.schema();
    if expressions.len() != schema.fields().len() {
        return internal_err!(
            "top-down decorrelation changed the visible projection width"
        );
    }
    let mut expressions = expressions
        .into_iter()
        .zip(schema.iter())
        .map(|(expr, (relation, field))| {
            let (expr_relation, name) = expr.qualified_name();
            if expr_relation.as_ref() == relation && &name == field.name() {
                expr
            } else {
                let metadata = (!field.metadata().is_empty())
                    .then(|| FieldMetadata::from(field.metadata().clone()));
                expr.unalias().alias_qualified_with_metadata(
                    relation.cloned(),
                    field.name(),
                    metadata,
                )
            }
        })
        .collect::<Vec<_>>();
    let mut fields = schema
        .iter()
        .map(|(relation, field)| (relation.cloned(), Arc::clone(field)))
        .collect::<Vec<_>>();
    let mut representatives = BTreeMap::new();
    for (&binding, &slot) in &input.output.representatives {
        let (relation, field) = input.plan.schema().qualified_field(slot);
        representatives.insert(binding, fields.len());
        fields.push((relation.cloned(), Arc::clone(field)));
        expressions.push(column_at(input.plan.schema(), slot));
    }
    let schema = if representatives.is_empty() {
        Arc::clone(schema)
    } else {
        Arc::new(DFSchema::new_with_metadata(
            fields,
            schema.as_ref().metadata().clone(),
        )?)
    };
    let projection = LogicalPlan::Projection(Projection::try_new_with_schema(
        expressions,
        Arc::clone(&input.plan),
        schema,
    )?);
    checked(original, projection, representatives)
}

fn cross_join(left: Arc<LogicalPlan>, right: Arc<LogicalPlan>) -> Result<LogicalPlan> {
    Join::try_new(
        left,
        right,
        Vec::new(),
        None,
        JoinType::Inner,
        JoinConstraint::On,
        NullEquality::NullEqualsNothing,
        false,
    )
    .map(LogicalPlan::Join)
}
