// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use super::*;
use datafusion_expr::{AsOfBoundShape, AsOfMatch, TableScan, when};
use indexmap::IndexSet;

pub(super) enum AsOfInput {
    Direct(RewrittenSubtree),
    KeyedDomain,
    Domain,
}

struct DirectInput {
    plan: Arc<LogicalPlan>,
    keys: Vec<Comparison>,
    bounds: Vec<Comparison>,
    guard: Option<Expr>,
}

struct FlatInput<'a> {
    source: &'a Arc<LogicalPlan>,
    path: Vec<Layer<'a>>,
    deferred: Option<DeferredInput<'a>>,
}

enum Layer<'a> {
    Project(&'a LogicalPlan),
    Filter(Vec<Predicate<'a>>),
}

enum Predicate<'a> {
    Local(&'a Expr),
    Guard(&'a Expr),
    Comparison(&'a Expr, Operator, &'a Expr),
    DomainOnly,
}

enum DeferredInput<'a> {
    Scan(&'a TableScan),
    Direct,
}

struct Comparison {
    left: Expr,
    op: Operator,
    right: Expr,
}

// Each input has its own value numbers. Source slots come first, followed
// by expressions interned over their children's numbers. A projection that
// uses the same child twice must not double the size of its identity.
struct Lineage {
    source_width: usize,
    slots: Vec<usize>,
    expressions: IndexSet<Expr>,
}

impl Lineage {
    fn new(schema: &DFSchema) -> Self {
        let source_width = schema.fields().len();
        Self {
            source_width,
            slots: (0..source_width).collect(),
            expressions: IndexSet::new(),
        }
    }

    fn value(&mut self, expr: Expr, schema: &DFSchema) -> Result<usize> {
        match expr {
            Expr::Column(column) => Ok(self.slots[schema.index_of_column(&column)?]),
            Expr::Alias(alias) if alias.metadata.is_none() => {
                self.value(*alias.expr, schema)
            }
            expr => {
                // These literals encode child IDs only in the lookup key.
                // The plan keeps the original typed expressions.
                let key = expr
                    .map_children(|child| {
                        Ok(Transformed::yes(lit(self.value(child, schema)? as u64)))
                    })?
                    .data;
                Ok(self.source_width + self.expressions.insert_full(key).0)
            }
        }
    }
}

fn asof_total(expr: &Expr, schema: &DFSchema) -> Result<bool> {
    total_with_consumers(expr, schema, Totality::DirectAsOf, &|_| Ok(false))
}

fn classify_predicate<'a>(
    predicate: &'a Expr,
    schema: &DFSchema,
    side: JoinSide,
) -> Result<Option<Predicate<'a>>> {
    if !predicate.contains_outer() {
        return Ok(asof_total(predicate, schema)?.then_some(Predicate::Local(predicate)));
    }
    if side != JoinSide::Right {
        return Ok(None);
    }
    if !predicate.any_column_refs() {
        return Ok(asof_total(predicate, schema)?.then_some(Predicate::Guard(predicate)));
    }
    let Expr::BinaryExpr(expr) = predicate else {
        return Ok(None);
    };
    let (left, op, right) =
        match (expr.left.contains_outer(), expr.right.contains_outer()) {
            (true, false) => (expr.left.as_ref(), expr.op, expr.right.as_ref()),
            (false, true) => {
                let Some(op) = expr.op.swap() else {
                    return Ok(None);
                };
                (expr.right.as_ref(), op, expr.left.as_ref())
            }
            _ => return Ok(None),
        };
    if left.any_column_refs() || !right.any_column_refs() {
        return Ok(None);
    }
    let left_type = left.get_type(schema)?;
    let right_type = right.get_type(schema)?;
    let supported = match op {
        Operator::Eq => {
            matches!(left, Expr::OuterReferenceColumn(..))
                && matches!(right, Expr::Column(_))
                && exact_type(&left_type)
                && left_type == right_type
        }
        Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq => {
            AsOfJoin::supports_bound(&left_type, &right_type)
                && asof_total(left, schema)?
                && asof_total(right, schema)?
        }
        _ => false,
    };
    Ok(supported.then_some(Predicate::Comparison(left, op, right)))
}

// A direct search can evaluate more expressions than a distinct binding
// relation can replay. Keep the latter decision independent of the former.
fn flat_input(
    mut plan: &Arc<LogicalPlan>,
    side: JoinSide,
) -> Result<Option<FlatInput<'_>>> {
    let mut path = vec![];
    let mut requires_direct = false;
    let deferred = loop {
        match plan.as_ref() {
            LogicalPlan::SubqueryAlias(alias) => {
                path.push(Layer::Project(plan));
                plan = &alias.input;
            }
            LogicalPlan::Projection(projection) => {
                let schema = projection.input.schema();
                for expr in &projection.expr {
                    if expr.contains_outer() || !asof_total(expr, schema)? {
                        return Ok(None);
                    }
                    requires_direct |= !total(expr, schema, false)?;
                }
                path.push(Layer::Project(plan));
                plan = &projection.input;
            }
            LogicalPlan::Filter(filter) => {
                let schema = filter.input.schema();
                let mut predicates = vec![];
                for expr in split_conjunction(&filter.predicate) {
                    let domain = total(expr, schema, true)?;
                    requires_direct |= !domain;
                    predicates.push(match classify_predicate(expr, schema, side)? {
                        Some(predicate) => predicate,
                        None if domain => Predicate::DomainOnly,
                        None => return Ok(None),
                    });
                }
                path.push(Layer::Filter(predicates));
                plan = &filter.input;
            }
            LogicalPlan::TableScan(scan)
                if scan.filters.is_empty()
                    && scan.source.cte_work_table_name().is_none() =>
            {
                if !scan.source.is_bounded_memory_scan() {
                    break Some(DeferredInput::Scan(scan));
                }
                break requires_direct.then_some(DeferredInput::Direct);
            }
            LogicalPlan::Values(_)
                if finite(plan, false, false, BoundedAdmission::default())? =>
            {
                break requires_direct.then_some(DeferredInput::Direct);
            }
            // Neither a keyed domain nor a direct search may move filters
            // across row selection such as LIMIT or window ranking.
            _ => return Ok(None),
        }
    };
    Ok(Some(FlatInput {
        source: plan,
        path,
        deferred,
    }))
}

pub(super) fn can_defer_input(plan: &Arc<LogicalPlan>, side: JoinSide) -> Result<bool> {
    Ok(flat_input(plan, side)?.is_some_and(|input| input.deferred.is_some()))
}

impl Frontier<'_> {
    pub(super) fn asof_input(
        &mut self,
        original: &LogicalPlan,
        join: &AsOfJoin,
        left: &RewrittenSubtree,
        id: usize,
    ) -> Result<AsOfInput> {
        let dependency = &self.index.dependencies[id];
        let right = flat_input(&dependency.right.plan, JoinSide::Right)?;
        let mut input = AsOfInput::Domain;
        if !dependency.accesses.is_empty()
            && let Some(path) = &right
        {
            input = if let Some(candidate) =
                self.direct_asof_input(id, path, left, join)?
                && let Some(result) = self.direct_asof(original, join, left, candidate)?
            {
                AsOfInput::Direct(result)
            } else {
                AsOfInput::KeyedDomain
            };
        }
        for operand in [right, flat_input(&join.left, JoinSide::Left)?]
            .into_iter()
            .flatten()
        {
            let Some(requirement) = operand.deferred else {
                continue;
            };
            if !matches!(input, AsOfInput::Direct(_)) || dependency.parent.is_some() {
                return unsupported_lateral_asof();
            }
            if let DeferredInput::Scan(scan) = requirement
                && !scan.source.supports_single_bounded_scan()
            {
                return unsupported_lateral_asof();
            }
        }
        Ok(input)
    }

    fn asof_left(
        &self,
        expr: &Expr,
        operator: OperatorId,
        owner: Evaluation,
        left: &RewrittenSubtree,
    ) -> Result<Option<Expr>> {
        let bound = expr
            .clone()
            .transform_up(|expr| {
                if let Expr::OuterReferenceColumn(field, column) = &expr {
                    let binding = self.binding(operator, field, column)?;
                    if binding.owner == owner
                        && let BindingSlot::Value(slot) = binding.slot
                    {
                        return Ok(Transformed::yes(column_at(
                            left.plan.schema(),
                            left.output.visible[slot],
                        )));
                    }
                }
                Ok(Transformed::no(expr))
            })?
            .data;
        Ok((!bound.contains_outer()).then_some(bound))
    }

    fn project_asof_operands<'b>(
        &mut self,
        mut plan: Arc<LogicalPlan>,
        lineage: &mut Lineage,
        layer: Option<&LogicalPlan>,
        operands: impl Iterator<Item = &'b mut Expr>,
    ) -> Result<Arc<LogicalPlan>> {
        let projection = match layer {
            Some(LogicalPlan::Projection(p)) => Some(p),
            _ => None,
        };
        let mut output = match projection {
            Some(p) => p
                .expr
                .iter()
                .map(|expr| lineage.value(expr.clone(), plan.schema()))
                .collect::<Result<Vec<_>>>()?,
            None => lineage.slots.clone(),
        };
        let mut by_value = HashMap::new();
        for (slot, &value) in output.iter().enumerate() {
            by_value.entry(value).or_insert(slot);
        }
        let mut extra = vec![];
        let mut slots = vec![];
        for operand in operands {
            let value = lineage.value(operand.clone(), plan.schema())?;
            let slot = *by_value.entry(value).or_insert_with(|| {
                output.push(value);
                extra.push(operand.clone());
                output.len() - 1
            });
            slots.push((operand, slot));
        }
        lineage.slots = output;
        if projection.is_some() || !extra.is_empty() {
            let mut expressions = match projection {
                Some(p) => p.expr.clone(),
                None => plan
                    .schema()
                    .columns()
                    .into_iter()
                    .map(Expr::Column)
                    .collect(),
            };
            expressions.extend(extra.into_iter().map(|expr| expr.alias(self.name())));
            plan = Arc::new(LogicalPlan::Projection(Projection::try_new(
                expressions,
                plan,
            )?));
        }
        if let Some(LogicalPlan::SubqueryAlias(alias)) = layer {
            plan = Arc::new(LogicalPlan::SubqueryAlias(alias.with_input(plan)?));
        }
        for (operand, slot) in slots {
            *operand = column_at(plan.schema(), slot);
        }
        Ok(plan)
    }

    fn direct_asof_input(
        &mut self,
        id: usize,
        input: &FlatInput<'_>,
        left: &RewrittenSubtree,
        join: &AsOfJoin,
    ) -> Result<Option<DirectInput>> {
        if self.join_applies.contains(&id) {
            return Ok(None);
        }
        let mut edge = InputEdge::Dependent(id);
        let operators = input
            .path
            .iter()
            .map(|_| {
                let operator = self.operators[&edge];
                edge = InputEdge::Child(operator, 0);
                operator
            })
            .collect::<Vec<_>>();
        let owner = self.index.dependencies[id].owner;
        let mut plan = Arc::clone(input.source);
        let mut lineage = Lineage::new(plan.schema());
        let mut keys = vec![];
        let mut bounds = vec![];
        let mut guards = vec![];
        for (layer, operator) in input.path.iter().zip(operators).rev() {
            plan = match layer {
                Layer::Filter(predicates) => {
                    let mut local = vec![];
                    for predicate in predicates {
                        let (outer, op, right) = match *predicate {
                            Predicate::Local(expr) => {
                                local.push(expr.clone());
                                continue;
                            }
                            Predicate::Guard(expr) => {
                                let Some(guard) =
                                    self.asof_left(expr, operator, owner, left)?
                                else {
                                    return Ok(None);
                                };
                                guards.push(guard);
                                continue;
                            }
                            Predicate::Comparison(outer, op, right) => (outer, op, right),
                            Predicate::DomainOnly => return Ok(None),
                        };
                        let Some(left) = self.asof_left(outer, operator, owner, left)?
                        else {
                            return Ok(None);
                        };
                        let comparison = Comparison {
                            left,
                            op,
                            right: right.clone(),
                        };
                        if comparison.op == Operator::Eq {
                            keys.push(comparison);
                        } else {
                            bounds.push(comparison);
                        }
                    }
                    if let Some(predicate) = conjunction(local) {
                        Arc::new(LogicalPlan::Filter(Filter::try_new(predicate, plan)?))
                    } else {
                        plan
                    }
                }
                Layer::Project(node) => self.project_asof_operands(
                    plan,
                    &mut lineage,
                    Some(node),
                    keys.iter_mut().chain(&mut bounds).map(|c| &mut c.right),
                )?,
            };
        }
        if keys.is_empty() && bounds.is_empty() && guards.is_empty() {
            return Ok(None);
        }
        let plan = self.project_asof_operands(
            plan,
            &mut lineage,
            Some(&join.right),
            keys.iter_mut().chain(&mut bounds).map(|c| &mut c.right),
        )?;
        // Bound comparisons may share a slot. USING must retain the
        // particular name chosen by the caller, even among equal aliases.
        for key in &mut keys {
            for (left, right) in &join.on {
                if key.left == *left
                    && matches!(right, Expr::Column(_))
                    && lineage.value(key.right.clone(), plan.schema())?
                        == lineage.value(right.clone(), plan.schema())?
                {
                    key.right = right.clone();
                    break;
                }
            }
        }
        for bound in join.bounds.iter() {
            let Expr::Column(_) = &bound.right else {
                return Ok(None);
            };
            let value = lineage.value(bound.right.clone(), plan.schema())?;
            let slot = lineage
                .slots
                .iter()
                .position(|&v| v == value)
                .ok_or_else(|| internal_datafusion_err!("missing ASOF bound slot"))?;
            bounds.push(Comparison {
                left: bound.left.clone(),
                op: bound.op,
                right: column_at(plan.schema(), slot),
            });
        }
        Ok(Some(DirectInput {
            plan,
            keys,
            bounds,
            guard: conjunction(guards),
        }))
    }

    fn direct_asof(
        &mut self,
        original: &LogicalPlan,
        join: &AsOfJoin,
        left: &RewrittenSubtree,
        input: DirectInput,
    ) -> Result<Option<RewrittenSubtree>> {
        if !left.output.representatives.is_empty() {
            return Ok(None);
        }
        let DirectInput {
            plan,
            mut keys,
            mut bounds,
            guard,
        } = input;
        let right = checked(&join.right, Arc::unwrap_or_clone(plan), BTreeMap::new())?;
        let mut left = RewrittenSubtree {
            plan: Arc::clone(&left.plan),
            output: left.output.clone(),
        };
        let mut condition = *join.match_condition.clone();
        let mut guarded_time = None;
        if let Some(guard) = guard {
            if bounds.is_empty()
                && let Some(key) = keys.first()
            {
                // The keys already compare equal and non-NULL. Guarding an
                // inclusive test on them preserves both input sort orders.
                bounds.push(Comparison {
                    left: key.left.clone(),
                    op: Operator::GtEq,
                    right: key.right.clone(),
                });
            }
            // NULL blocks the match without filtering the request.
            if let Some(bound) = bounds.first_mut() {
                bound.left = when(guard, bound.left.clone()).end()?;
            } else {
                condition.left = when(guard, condition.left).end()?;
                guarded_time = Some(&mut condition.left);
            }
        }
        let mut lineage = Lineage::new(left.plan.schema());
        left.plan = self.project_asof_operands(
            left.plan,
            &mut lineage,
            None,
            keys.iter_mut()
                .chain(&mut bounds)
                .map(|c| &mut c.left)
                .chain(guarded_time),
        )?;
        let mut on = join.on.clone();
        for key in keys {
            let pair = (key.left, key.right);
            if !on.contains(&pair) {
                // Adding a key would change the names exposed by USING.
                if join.join_constraint == JoinConstraint::Using {
                    return Ok(None);
                }
                on.push(pair);
            }
        }
        let bounds = bounds
            .into_iter()
            .map(|b| AsOfMatch::new(b.left, b.op, b.right))
            .collect();
        let mut result = AsOfJoin::try_new(
            Arc::clone(&left.plan),
            Arc::clone(&right.plan),
            on,
            condition,
            join.join_constraint,
        )?;
        result.bounds = bounds;
        if matches!(result.bound_shape()?, AsOfBoundShape::MultipleColumns) {
            return Ok(None);
        }
        self.join_output(
            original,
            JoinType::Left,
            &left,
            &right,
            LogicalPlan::AsOfJoin(result),
        )
        .map(Some)
    }
}
