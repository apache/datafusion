// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use super::*;
use crate::decorrelate::{find_join_exprs, partitionable_equality};
use crate::utils::is_repeatable;
use datafusion_expr::utils::at_most_one;
use datafusion_expr::{Aggregate, FieldOrigin};

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum EqualitySlot {
    Local(usize),
    Captured(Binding),
}

struct ScalarInput<'a> {
    plan: &'a Arc<LogicalPlan>,
    occurrence: Option<&'a SubqueryAlias>,
    projections: Vec<&'a Expr>,
}

fn scalar_input(mut plan: &Arc<LogicalPlan>) -> Result<Option<ScalarInput<'_>>> {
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
                let expr = unalias(expr);
                if !matches!(expr, Expr::Column(_)) {
                    let uses = expr.column_refs_counts().values().sum::<usize>();
                    if uses != 1 || expr.contains_outer() || !is_repeatable(expr) {
                        return Ok(None);
                    }
                    projections.push(expr);
                }
                plan = &projection.input;
            }
            _ => break,
        }
    }
    Ok(Some(ScalarInput {
        plan,
        occurrence,
        projections,
    }))
}

// A fallible projection belongs above the join, after the aggregate has
// supplied its default for a missing group.
fn project_scalar(mut value: Expr, projections: Vec<&Expr>) -> Result<Expr> {
    for projection in projections.into_iter().rev() {
        value = projection
            .clone()
            .transform_up(|expr| {
                if matches!(expr, Expr::Column(_)) {
                    Ok(Transformed::yes(value.clone()))
                } else {
                    Ok(Transformed::no(expr))
                }
            })
            .data()?;
    }
    Ok(value)
}

// ScalarSubqueryToJoin can match a unique row or group a scan once.
// A buffered scan would still cost a pass per binding.
pub(in crate::top_down_decorrelation) fn scalar_for_join(
    query: &Subquery,
    projection_item: bool,
) -> Result<Option<Transformed<Expr>>> {
    let Some(input) = scalar_input(&query.subquery)? else {
        return Ok(None);
    };
    let plan = input.plan;
    // A predicate rewrite can move an operand into a join condition
    // before ScalarSubqueryToJoin has a chance to bind it.
    if projection_item
        && let LogicalPlan::Filter(filter) = plan.as_ref()
        && input.projections.is_empty()
        && at_most_one(plan)
        && partitionable_equality(&filter.predicate, filter.input.schema())
            == Some(NullEquality::NullEqualsNothing)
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
    if scan_filter(aggregate, ScanGrouping::PullUp)?.is_none() {
        return Ok(None);
    }
    if input.projections.is_empty() {
        return Ok(Some(Transformed::no(Expr::ScalarSubquery(query.clone()))));
    }
    if aggregate.aggr_expr.len() != 1 {
        return Ok(None);
    }
    let mut scalar = query.clone();
    scalar.subquery = match input.occurrence {
        Some(alias) => Arc::new(LogicalPlan::SubqueryAlias(
            alias.with_input(Arc::clone(plan))?,
        )),
        None => Arc::clone(plan),
    };
    let result = project_scalar(Expr::ScalarSubquery(scalar), input.projections)?;
    Ok(Some(Transformed::yes(result)))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ScanGrouping {
    PullUp,
    TopDown,
}

fn scan_filter(
    aggregate: &Aggregate,
    grouping: ScanGrouping,
) -> Result<Option<(&Filter, Vec<&Expr>)>> {
    let LogicalPlan::Filter(filter) = aggregate.input.as_ref() else {
        return Ok(None);
    };
    if !aggregate.group_expr.is_empty() {
        return Ok(None);
    }
    let supported = match grouping {
        ScanGrouping::PullUp => aggregate::supports_aggregate(aggregate, false, false)?,
        ScanGrouping::TopDown => supports_eager_grouping(aggregate)?,
    };
    if !supported {
        return Ok(None);
    }
    let schema = filter.input.schema();
    // A column can hide a computation that fails on rows excluded by the
    // correlation. Check the origin of fields evaluated before the join.
    let stored = |expr: &Expr| -> Result<bool> {
        for column in expr.column_refs() {
            let slot = schema.index_of_column(column)?;
            if !matches!(filter.input.field_origin(slot), FieldOrigin::Stored { .. }) {
                return Ok(false);
            }
        }
        Ok(true)
    };
    let predicates = split_conjunction(&filter.predicate);
    for expr in &predicates {
        let safe = if expr.contains_outer() {
            let Some(equality) = partitionable_equality(expr, schema) else {
                return Ok(None);
            };
            (grouping == ScanGrouping::TopDown
                || equality == NullEquality::NullEqualsNothing)
                && total(expr, schema, true)?
        } else {
            match grouping {
                ScanGrouping::PullUp => is_repeatable(expr),
                ScanGrouping::TopDown => total(expr, schema, false)? && stored(expr)?,
            }
        };
        if !safe {
            return Ok(None);
        }
    }
    for expr in &aggregate.aggr_expr {
        if !stored(expr)? {
            return Ok(None);
        }
    }
    let mut reads_provider = false;
    let independent = !filter.input.exists(|node| {
        match node {
            LogicalPlan::MaterializedCte(_) | LogicalPlan::RecursiveQuery(_)
                if grouping == ScanGrouping::TopDown =>
            {
                return Ok(true);
            }
            LogicalPlan::TableScan(scan) => {
                if grouping == ScanGrouping::TopDown && !ScanMode::Single.admits(scan) {
                    return Ok(true);
                }
                reads_provider |= !scan.source.is_bounded_memory_scan();
            }
            _ => {}
        }
        Ok(node
            .expressions()
            .iter()
            .any(|e| e.contains_outer() || !is_repeatable(e)))
    })?;
    Ok((independent && reads_provider).then_some((filter, predicates)))
}

pub(super) struct GroupedScan<'a> {
    operator: OperatorId,
    input: &'a Arc<LogicalPlan>,
    condition: Expr,
    local: Option<Expr>,
    aggregate: &'a Aggregate,
    projections: Vec<&'a Expr>,
}

pub(super) fn grouped_scan(dep: &Dependency) -> Result<Option<GroupedScan<'_>>> {
    if !matches!(dep.consumer, Consumer::Single { at_most_one: true })
        || !dep
            .usage
            .outer_projection
            .as_ref()
            .is_some_and(|usage| usage.whole_item)
        || dep.nested_capture
    {
        return Ok(None);
    }
    if let Some(access) = dep.accesses.first()
        && let Some(input) = scalar_input(&dep.right)?
        && let LogicalPlan::Aggregate(aggregate) = input.plan.as_ref()
        && aggregate.aggr_expr.len() == 1
        && let Some((filter, predicates)) = scan_filter(aggregate, ScanGrouping::TopDown)?
    {
        let (keys, local) = find_join_exprs(predicates);
        return Ok(conjunction(keys).map(|condition| GroupedScan {
            // Only the filter can reference outer fields.
            operator: access.at.operator,
            input: &filter.input,
            condition,
            local: conjunction(local),
            aggregate,
            projections: input.projections,
        }));
    }
    Ok(None)
}

fn supports_eager_grouping(aggregate: &Aggregate) -> Result<bool> {
    if !aggregate::supports_aggregate(aggregate, false, false)? {
        return Ok(false);
    }
    let schema = aggregate.input.schema();
    for expr in &aggregate.aggr_expr {
        let Expr::AggregateFunction(function) = unalias(expr) else {
            return Ok(false);
        };
        if !function.func.inner().supports_eager_grouping()
            || function.params.distinct
            || !function.params.order_by.is_empty()
            || function.params.null_treatment.is_some()
        {
            return Ok(false);
        }
        for arg in &function.params.args {
            if !exact_type(&arg.get_type(schema)?) {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

fn aggregate_payload(aggregate: &Aggregate, slot: usize) -> Result<(&Expr, ScalarValue)> {
    let expr = unalias(&aggregate.aggr_expr[slot]);
    let Expr::AggregateFunction(function) = expr else {
        return internal_err!("missing aggregate function for eager grouping");
    };
    let empty = function
        .func
        .default_value(aggregate.schema.field(slot).data_type())?;
    Ok((expr, empty))
}

pub(super) fn grouped_value(
    payload: Expr,
    empty: ScalarValue,
    marker: Option<Expr>,
) -> Result<Expr> {
    if empty.is_null() {
        return Ok(payload);
    }
    // Testing the payload preserves the non-nullability of COUNT after a left join.
    let matched = marker.unwrap_or_else(|| payload.clone()).is_not_null();
    datafusion_expr::when(matched, payload).otherwise(lit(empty))
}

impl Frontier<'_> {
    pub(super) fn join_grouped_scan(
        &mut self,
        left: RewrittenSubtree,
        slots: &BTreeMap<Binding, usize>,
        scan: GroupedScan<'_>,
    ) -> Result<(RewrittenSubtree, Expr)> {
        let mut input = Arc::clone(scan.input);
        if let Some(predicate) = scan.local {
            input = Arc::new(LogicalPlan::Filter(Filter::try_new(predicate, input)?));
        }
        let mut group_names = BTreeMap::new();
        let condition = scan
            .condition
            .transform_up(|expr| {
                Ok(Transformed::yes(match expr {
                    Expr::Column(col) => {
                        let slot = input.schema().index_of_column(&col)?;
                        let name = group_names.entry(slot).or_insert_with(|| self.name());
                        Expr::Column(Column::from_name(name.clone()))
                    }
                    Expr::OuterReferenceColumn(field, column) => {
                        let binding = self.binding(scan.operator, &field, &column)?;
                        column_at(left.plan.schema(), slots[binding])
                    }
                    _ => return Ok(Transformed::no(expr)),
                }))
            })
            .data()?;
        let mut groups = group_names
            .into_iter()
            .map(|(slot, name)| column_at(input.schema(), slot).alias(name))
            .collect::<Vec<_>>();
        let (expr, empty) = aggregate_payload(scan.aggregate, 0)?;
        // A matching group can have NULL in every key and in its result.
        let marker = (!empty.is_null() && scan.aggregate.schema.field(0).is_nullable())
            .then(|| {
                let name = self.name();
                groups.push(lit(true).alias(&name));
                Expr::Column(Column::from_name(name))
            });
        let payload = self.name();
        let mut right = Arc::new(LogicalPlan::Aggregate(Aggregate::try_new(
            input,
            groups,
            vec![expr.clone().alias(&payload)],
        )?));
        let mut materialized = Vec::new();
        let mut outer = left.plan;
        if outer.min_rows() == 0 {
            let owner =
                MaterializedCteBuilder::new(self.name(), Arc::unwrap_or_clone(outer));
            outer = Arc::new(LogicalPlan::from(owner.scan()));
            right = require_request(&outer, right)?;
            materialized.push(owner);
        }
        let joined = consumers::consumer_join(
            outer,
            right,
            JoinType::Left,
            vec![],
            Some(condition),
            NullEquality::NullEqualsNothing,
        )?;
        let value =
            grouped_value(Expr::Column(Column::from_name(payload)), empty, marker)?;
        Ok((
            RewrittenSubtree {
                plan: Arc::new(consumers::with_materialized(joined, materialized)?),
                output: left.output,
            },
            project_scalar(value, scan.projections)?,
        ))
    }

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
        if !supports_eager_grouping(aggregate)? {
            return Ok(None);
        }
        // The binding-domain route groups only requested keys. Prefer it if
        // grouping the whole inner input could create far more groups.
        let threshold = estimated_outer_rows.saturating_mul(2);
        let Some(right) =
            self.equality_right(&aggregate.input, edge, slots, Some(threshold))?
        else {
            return Ok(None);
        };
        let (payload, empty) = aggregate_payload(aggregate, slot)?;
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
        let payload = payload.clone().alias(self.name());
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
