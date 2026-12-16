// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use super::*;
use crate::utils::is_repeatable;
use datafusion_expr::utils::at_most_one;
use datafusion_expr::{Aggregate, FieldOrigin};

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum EqualitySlot {
    Local(usize),
    Captured(Binding),
}

// ScalarSubqueryToJoin can match a unique row or group a scan once.
// A buffered scan would still cost a pass per binding.
pub(in crate::top_down_decorrelation) fn scalar_for_join(
    query: &Subquery,
    projection_item: bool,
) -> Result<Option<Transformed<Expr>>> {
    let mut plan = &query.subquery;
    let mut projections = vec![];
    let mut occurrence = None;
    loop {
        match plan.as_ref() {
            LogicalPlan::SubqueryAlias(alias) => {
                if alias.has_scalar_occurrence() {
                    occurrence = Some(alias);
                }
                plan = &alias.input;
            }
            LogicalPlan::Projection(projection) => {
                let [expr] = projection.expr.as_slice() else {
                    return Ok(None);
                };
                if expr.contains_outer() || !is_repeatable(expr) {
                    return Ok(None);
                }
                projections.push(unalias(expr));
                plan = &projection.input;
            }
            _ => break,
        }
    }
    let passthrough = projections.iter().all(|e| matches!(e, Expr::Column(_)));
    // A predicate rewrite can move an operand into a join condition
    // before ScalarSubqueryToJoin has a chance to bind it.
    if projection_item
        && let LogicalPlan::Filter(filter) = plan.as_ref()
        && passthrough
        && at_most_one(plan)
        && crate::decorrelate::is_partitionable_equality(
            &filter.predicate,
            filter.input.schema(),
        )
        && total(&filter.predicate, filter.input.schema(), true)?
        && can_use_frontier(
            &filter.input,
            DependencyMode::None,
            false,
            RewriteContext {
                scans: ScanMode::Snapshot,
                ..Default::default()
            }
            .speculative(),
        )?
    {
        return Ok(Some(Transformed::no(Expr::ScalarSubquery(query.clone()))));
    }
    let LogicalPlan::Aggregate(aggregate) = plan.as_ref() else {
        return Ok(None);
    };
    if !aggregate.group_expr.is_empty() || !can_group_scan(aggregate)? {
        return Ok(None);
    }
    if passthrough {
        return Ok(Some(Transformed::no(Expr::ScalarSubquery(query.clone()))));
    }
    // Only the requested groups should evaluate a fallible projection.
    // A global aggregate gives us exactly one row, even for a missing key.
    if aggregate.aggr_expr.len() != 1 {
        return Ok(None);
    }
    let mut scalar = query.clone();
    scalar.subquery = match occurrence {
        Some(alias) => Arc::new(LogicalPlan::SubqueryAlias(
            alias.with_input(Arc::clone(plan))?,
        )),
        None => Arc::clone(plan),
    };
    let mut result = Expr::ScalarSubquery(scalar);
    for projection in projections.into_iter().rev() {
        let mut uses = 0;
        result = projection
            .clone()
            .transform_up(|expr| {
                if matches!(expr, Expr::Column(_)) {
                    uses += 1;
                    Ok(Transformed::yes(result.clone()))
                } else {
                    Ok(Transformed::no(expr))
                }
            })?
            .data;
        if uses != 1 {
            return Ok(None);
        }
    }
    Ok(Some(Transformed::yes(result)))
}

fn can_group_scan(aggregate: &Aggregate) -> Result<bool> {
    let LogicalPlan::Filter(filter) = aggregate.input.as_ref() else {
        return Ok(false);
    };
    let schema = filter.input.schema();
    for expr in split_conjunction(&filter.predicate) {
        if expr.contains_outer() {
            if !crate::decorrelate::is_partitionable_equality(expr, schema)
                || !total(expr, schema, true)?
            {
                return Ok(false);
            }
        } else if !is_repeatable(expr) {
            return Ok(false);
        }
    }
    if !aggregate::supports_aggregate(aggregate, false, false)? {
        return Ok(false);
    }
    // A column in an aggregate argument or FILTER can hide a computation
    // that fails on rows the correlated predicate excludes.
    for column in aggregate.aggr_expr.iter().flat_map(Expr::column_refs) {
        let slot = schema.index_of_column(column)?;
        if !matches!(filter.input.field_origin(slot), FieldOrigin::Stored { .. }) {
            return Ok(false);
        }
    }
    let mut reads_provider = false;
    let independent = !filter.input.exists(|node| {
        reads_provider |= matches!(node, LogicalPlan::TableScan(scan) if !scan.source.is_bounded_memory_scan());
        Ok(node.expressions().iter().any(|e| e.contains_outer() || !is_repeatable(e)))
    })?;
    Ok(independent && reads_provider)
}

impl Frontier<'_> {
    pub(super) fn linear_equality_right(
        &mut self,
        id: usize,
        slots: &BTreeMap<Binding, usize>,
    ) -> Result<Option<RewrittenSubtree>> {
        let mut right = &self.index.dependencies[id].right;
        let mut edge = InputEdge::Dependent(id);
        // EXISTS observes only row presence. Skip projections with no captured work.
        loop {
            match right.as_ref() {
                LogicalPlan::Projection(projection) => {
                    for expr in &projection.expr {
                        if !total(expr, projection.input.schema(), false)? {
                            return Ok(None);
                        }
                    }
                    right = &projection.input;
                }
                LogicalPlan::SubqueryAlias(alias) => right = &alias.input,
                _ => break,
            }
            edge = InputEdge::Child(self.operators[&edge], 0);
        }

        self.equality_right(right, edge, slots, None)
    }

    pub(super) fn equality_scalar(
        &mut self,
        id: usize,
        slots: &BTreeMap<Binding, usize>,
        estimated_outer_rows: usize,
    ) -> Result<Option<(RewrittenSubtree, ScalarValue)>> {
        let dependency = &self.index.dependencies[id];
        if !matches!(dependency.consumer, Consumer::Single { at_most_one: true })
            || dependency.usage.context.guarded()
        {
            return Ok(None);
        }
        let mut plan = &dependency.right;
        let mut edge = InputEdge::Dependent(id);
        let mut slot = 0;
        let aggregate = loop {
            let operator = self.operators[&edge];
            match plan.as_ref() {
                LogicalPlan::Projection(projection) => {
                    for expr in &projection.expr {
                        if !total(expr, projection.input.schema(), false)? {
                            return Ok(None);
                        }
                    }
                    let Expr::Column(column) = unalias(&projection.expr[slot]) else {
                        return Ok(None);
                    };
                    slot = projection.input.schema().index_of_column(column)?;
                    plan = &projection.input;
                }
                LogicalPlan::SubqueryAlias(alias) => plan = &alias.input,
                LogicalPlan::Aggregate(aggregate) if aggregate.group_expr.is_empty() => {
                    edge = InputEdge::Child(operator, 0);
                    break aggregate;
                }
                _ => return Ok(None),
            }
            edge = InputEdge::Child(operator, 0);
        };
        let schema = aggregate.input.schema();
        for expr in &aggregate.aggr_expr {
            let Expr::AggregateFunction(function) = unalias(expr) else {
                return Ok(None);
            };
            if !function.func.inner().supports_eager_grouping()
                || function.params.distinct
                || !function.params.order_by.is_empty()
                || function.params.null_treatment.is_some()
            {
                return Ok(None);
            }
            for arg in &function.params.args {
                if !(exact_type(&arg.get_type(schema)?) && total(arg, schema, false)?) {
                    return Ok(None);
                }
            }
            if let Some(filter) = &function.params.filter
                && !total(filter, schema, false)?
            {
                return Ok(None);
            }
        }
        // The binding-domain route groups only requested keys. Prefer it if
        // grouping the whole inner input could create far more groups.
        let threshold = estimated_outer_rows.saturating_mul(2);
        let Some(right) =
            self.equality_right(&aggregate.input, edge, slots, Some(threshold))?
        else {
            return Ok(None);
        };
        let Expr::AggregateFunction(function) = unalias(&aggregate.aggr_expr[slot])
        else {
            unreachable!("aggregate functions checked above");
        };
        let empty = function
            .func
            .default_value(aggregate.schema.field(slot).data_type())?;
        let representatives = right
            .output
            .representatives
            .values()
            .copied()
            .collect::<BTreeSet<_>>();
        let groups = representatives
            .iter()
            .map(|&slot| column_at(right.plan.schema(), slot).alias(self.name()))
            .collect::<Vec<_>>();
        let group_slots = representatives
            .into_iter()
            .zip(0..)
            .collect::<BTreeMap<_, _>>();
        let payload = unalias(&aggregate.aggr_expr[slot])
            .clone()
            .alias(self.name());
        let value_slot = groups.len();
        let grouped = LogicalPlan::Aggregate(Aggregate::try_new(
            right.plan,
            groups,
            vec![payload],
        )?);
        Ok(Some((
            RewrittenSubtree {
                plan: Arc::new(grouped),
                output: OutputMap {
                    visible: vec![value_slot],
                    representatives: right
                        .output
                        .representatives
                        .into_iter()
                        .map(|(binding, slot)| (binding, group_slots[&slot]))
                        .collect(),
                },
            },
            empty,
        )))
    }

    fn equality_right(
        &mut self,
        mut right: &Arc<LogicalPlan>,
        mut edge: InputEdge,
        slots: &BTreeMap<Binding, usize>,
        grouping_threshold: Option<usize>,
    ) -> Result<Option<RewrittenSubtree>> {
        let mut equalities = BTreeMap::<EqualitySlot, Vec<EqualitySlot>>::new();
        let mut predicates = Vec::new();
        // Filters retain the input layout. An intervening operator may change
        // the slots or null-pad a key, so its equalities are outside this proof.
        while let LogicalPlan::Filter(filter) = right.as_ref() {
            let operator = self.operators[&edge];
            let input = filter.input.schema();
            for predicate in split_conjunction(&filter.predicate) {
                if matches!(predicate, Expr::Exists(_))
                    || grouping_threshold.is_some() && !total(predicate, input, true)?
                {
                    return Ok(None);
                }
                predicates.push((operator, predicate));
                let Expr::BinaryExpr(BinaryExpr {
                    left,
                    op: Operator::Eq,
                    right,
                }) = predicate
                else {
                    continue;
                };
                let data_type = left.get_type(input)?;
                if exact_type(&data_type)
                    && data_type == right.get_type(input)?
                    && let Some(left) = self.equality_slot(left, operator, input)?
                    && let Some(right) = self.equality_slot(right, operator, input)?
                {
                    equalities.entry(left).or_default().push(right);
                    equalities.entry(right).or_default().push(left);
                }
            }
            right = &filter.input;
            edge = InputEdge::Child(operator, 0);
        }

        if let Some(threshold) = grouping_threshold
            && estimated_input_rows(right).is_none_or(|rows| rows > threshold)
        {
            return Ok(None);
        }
        let representatives = local_representatives(&equalities);
        if representatives.len() != slots.len()
            || !slots
                .keys()
                .all(|binding| representatives.contains_key(binding))
            || !can_use_frontier(
                right,
                DependencyMode::None,
                false,
                RewriteContext {
                    scans: if grouping_threshold.is_some() {
                        ScanMode::Snapshot
                    } else {
                        ScanMode::None
                    },
                    ..RewriteContext::default()
                },
            )?
        {
            return Ok(None);
        }

        // Equality supplies representatives for this dependency. The input
        // still needs the lexical remap of any enclosing materialized CTE.
        let mut right = self.rewrite(right, edge, None)?;
        let non_null = representatives
            .values()
            .map(|&slot| column_at(right.plan.schema(), right.output.visible[slot]))
            .collect::<HashSet<_>>();
        right.output.representatives.extend(
            representatives
                .into_iter()
                .map(|(binding, slot)| (binding, right.output.visible[slot])),
        );
        let mut residuals = Vec::new();
        for (operator, predicate) in predicates {
            let residual = self.bind(predicate, operator, &right)?;
            // The ordinary join rejects NULL in its keys. Other equalities
            // still enforce the transitive match, including nullable members.
            if matches!(&residual, Expr::BinaryExpr(BinaryExpr { left, op: Operator::Eq, right })
                if left == right && non_null.contains(left.as_ref()))
            {
                continue;
            }
            residuals.push(residual);
        }
        if let Some(predicate) = conjunction(residuals) {
            right.plan =
                Arc::new(LogicalPlan::Filter(Filter::try_new(predicate, right.plan)?));
        }
        Ok(Some(right))
    }

    fn equality_slot(
        &self,
        expr: &Expr,
        operator: OperatorId,
        schema: &DFSchema,
    ) -> Result<Option<EqualitySlot>> {
        Ok(match expr {
            Expr::Column(column) => {
                Some(EqualitySlot::Local(schema.index_of_column(column)?))
            }
            Expr::OuterReferenceColumn(field, column) => Some(EqualitySlot::Captured(
                *self.binding(operator, field, column)?,
            )),
            _ => None,
        })
    }
}

pub(super) fn estimated_input_rows(mut plan: &LogicalPlan) -> Option<usize> {
    loop {
        plan = match plan {
            LogicalPlan::Projection(projection) => &projection.input,
            LogicalPlan::SubqueryAlias(alias) => &alias.input,
            LogicalPlan::Values(values) => return Some(values.values.len()),
            LogicalPlan::EmptyRelation(empty) => {
                return Some(usize::from(empty.produce_one_row));
            }
            LogicalPlan::TableScan(scan) if scan.source.is_bounded_memory_scan() => {
                let rows = scan
                    .source
                    .bounded_memory_scan_rows()?
                    .saturating_sub(scan.skip.unwrap_or(0));
                return Some(scan.fetch.map_or(rows, |fetch| fetch.min(rows)));
            }
            _ => return None,
        };
    }
}

fn local_representatives(
    equalities: &BTreeMap<EqualitySlot, Vec<EqualitySlot>>,
) -> BTreeMap<Binding, usize> {
    let mut representatives = BTreeMap::new();
    let mut seen = BTreeSet::new();
    for &key in equalities.keys() {
        let EqualitySlot::Local(slot) = key else {
            break;
        };
        if seen.contains(&key) {
            continue;
        }
        let mut pending = vec![key];
        while let Some(key) = pending.pop() {
            if seen.insert(key) {
                if let EqualitySlot::Captured(binding) = key {
                    representatives.insert(binding, slot);
                }
                pending.extend(&equalities[&key]);
            }
        }
    }
    representatives
}
