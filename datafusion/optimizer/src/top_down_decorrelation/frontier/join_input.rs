// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Carry correlated filter inputs through projections for ordinary and ASOF joins.

use super::*;
use datafusion_expr::{AsOfBoundShape, AsOfMatch, when};
use indexmap::IndexSet;

#[derive(Clone, Copy)]
enum InputKind {
    Join,
    AsOf(JoinSide),
}

pub(super) enum AsOfInput {
    Direct(RewrittenSubtree),
    KeyedDomain,
    Domain,
}

struct DirectInput {
    plan: Arc<LogicalPlan>,
    lineage: Lineage,
    comparisons: Vec<Comparison>,
    filter: Option<Expr>,
}

struct FlatInput<'a> {
    source: &'a Arc<LogicalPlan>,
    path: Vec<Layer<'a>>,
    requires_direct: bool,
}

enum Layer<'a> {
    Project(&'a LogicalPlan),
    Filter(Vec<Predicate<'a>>),
}

enum Predicate<'a> {
    Local(&'a Expr),
    JoinFilter(&'a Expr),
    Comparison(&'a Expr, Operator, &'a Expr),
    DomainOnly,
}

struct JoinFilter<'a> {
    operator: OperatorId,
    expr: &'a Expr,
    // The same name can refer to different columns in successive projections.
    // Resolve each reference where the filter occurs, before crossing an alias.
    columns: BTreeMap<&'a Column, Expr>,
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

impl InputKind {
    fn total(self, expr: &Expr, schema: &DFSchema) -> Result<bool> {
        match self {
            Self::Join => total(expr, schema, true),
            Self::AsOf(_) => Totality::DirectAsOf.check(expr, schema),
        }
    }
}

fn classify_predicate<'a>(
    predicate: &'a Expr,
    schema: &DFSchema,
    kind: InputKind,
) -> Result<Option<Predicate<'a>>> {
    if !predicate.contains_outer() {
        return Ok(kind
            .total(predicate, schema)?
            .then_some(Predicate::Local(predicate)));
    }
    if matches!(kind, InputKind::AsOf(side) if side != JoinSide::Right) {
        return Ok(None);
    }
    if matches!(kind, InputKind::Join) || !predicate.any_column_refs() {
        return Ok(kind
            .total(predicate, schema)?
            .then_some(Predicate::JoinFilter(predicate)));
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
                && kind.total(left, schema)?
                && kind.total(right, schema)?
        }
        _ => false,
    };
    Ok(supported.then_some(Predicate::Comparison(left, op, right)))
}

// A direct search can evaluate more expressions than a distinct binding
// relation can replay. Keep the latter decision independent of the former.
fn flat_input(
    mut plan: &Arc<LogicalPlan>,
    kind: InputKind,
) -> Result<Option<FlatInput<'_>>> {
    let mut path = vec![];
    let mut requires_direct = false;
    loop {
        match plan.as_ref() {
            LogicalPlan::SubqueryAlias(alias) => {
                path.push(Layer::Project(plan));
                plan = &alias.input;
            }
            LogicalPlan::Projection(projection) => {
                let schema = projection.input.schema();
                for expr in &projection.expr {
                    if expr.contains_outer() || !kind.total(expr, schema)? {
                        return Ok(None);
                    }
                    requires_direct |= matches!(kind, InputKind::AsOf(_))
                        && !Totality::AsOfDomain.check(expr, schema)?;
                }
                path.push(Layer::Project(plan));
                plan = &projection.input;
            }
            LogicalPlan::Filter(filter) => {
                let schema = filter.input.schema();
                let mut predicates = vec![];
                for expr in split_conjunction(&filter.predicate) {
                    let domain = matches!(kind, InputKind::AsOf(_))
                        && Totality::AsOfDomain.check(expr, schema)?;
                    requires_direct |= matches!(kind, InputKind::AsOf(_)) && !domain;
                    predicates.push(match classify_predicate(expr, schema, kind)? {
                        Some(predicate) => predicate,
                        None if domain => Predicate::DomainOnly,
                        None => return Ok(None),
                    });
                }
                path.push(Layer::Filter(predicates));
                plan = &filter.input;
            }
            LogicalPlan::TableScan(scan) if ScanMode::Single.admits(scan) => break,
            LogicalPlan::Values(_)
                if can_use_frontier(
                    plan,
                    DependencyMode::None,
                    false,
                    RewriteContext::default(),
                )? =>
            {
                break;
            }
            // Moving a correlation test above LIMIT or window ranking would
            // select rows once for the whole input instead of per binding.
            _ => return Ok(None),
        }
    }
    Ok(Some(FlatInput {
        source: plan,
        path,
        requires_direct,
    }))
}

pub(super) fn can_defer_asof_input(
    plan: &Arc<LogicalPlan>,
    side: JoinSide,
) -> Result<bool> {
    Ok(flat_input(plan, InputKind::AsOf(side))?
        .is_some_and(|input| input.requires_direct))
}

impl Frontier<'_> {
    pub(super) fn predicate_input(
        &mut self,
        left: &RewrittenSubtree,
        id: usize,
    ) -> Result<Option<(RewrittenSubtree, Expr)>> {
        let dependency = &self.index.dependencies[id];
        if filter_mapping(&dependency.right) != FilterMapping::Rebound {
            return Ok(None);
        }
        let alias = LogicalPlan::SubqueryAlias(SubqueryAlias::try_new(
            Arc::clone(&dependency.right),
            self.name(),
        )?);
        self.filter_input(left, id, &alias)
    }

    fn filter_input(
        &mut self,
        left: &RewrittenSubtree,
        id: usize,
        right: &LogicalPlan,
    ) -> Result<Option<(RewrittenSubtree, Expr)>> {
        let dependency = &self.index.dependencies[id];
        if dependency.accesses.is_empty() {
            return Ok(None);
        }
        let Some(input) = flat_input(&dependency.right, InputKind::Join)? else {
            return Ok(None);
        };
        let Some(input) = self.direct_input(id, &input, left, right)? else {
            return Ok(None);
        };
        let right = checked(right, Arc::unwrap_or_clone(input.plan), BTreeMap::new())?;
        Ok(input.filter.map(|filter| (right, filter)))
    }

    pub(super) fn direct_lateral_join(
        &mut self,
        original: &LogicalPlan,
        join: &Join,
        left: &RewrittenSubtree,
        id: usize,
    ) -> Result<Option<RewrittenSubtree>> {
        let Some((right, filter)) = self.filter_input(left, id, &join.right)? else {
            return Ok(None);
        };
        // Keep both conditions inside the join so a failed match still pads
        // the left row. ExtractEquijoinPredicate chooses keys and NULL equality.
        let joined = self.direct_join(
            Arc::clone(&left.plan),
            Arc::clone(&right.plan),
            join.join_type,
            join.on.clone(),
            conjunction(std::iter::once(filter).chain(join.filter.clone())),
            join.null_equality,
        )?;
        self.join_output(original, join.join_type, left, &right, joined)
            .map(Some)
    }

    pub(super) fn asof_input(
        &mut self,
        original: &LogicalPlan,
        join: &AsOfJoin,
        left: &RewrittenSubtree,
        id: usize,
    ) -> Result<AsOfInput> {
        let dependency = &self.index.dependencies[id];
        let right = flat_input(&dependency.right, InputKind::AsOf(JoinSide::Right))?;
        let mut input = AsOfInput::Domain;
        if !dependency.accesses.is_empty()
            && let Some(path) = &right
        {
            input = if let Some(candidate) =
                self.direct_input(id, path, left, &join.right)?
                && let Some(result) = self.direct_asof(original, join, left, candidate)?
            {
                AsOfInput::Direct(result)
            } else {
                AsOfInput::KeyedDomain
            };
        }
        if (right.is_some_and(|input| input.requires_direct)
            || can_defer_asof_input(&join.left, JoinSide::Left)?)
            && (!matches!(input, AsOfInput::Direct(_)) || dependency.parent.is_some())
        {
            return unsupported_lateral_asof();
        }
        Ok(input)
    }

    fn bind_left_operand(
        &self,
        expr: Expr,
        operator: OperatorId,
        owner: Evaluation,
        left: &RewrittenSubtree,
    ) -> Result<Option<Expr>> {
        let bound = expr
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

    fn project_join_operands<'b>(
        &mut self,
        mut plan: Arc<LogicalPlan>,
        lineage: &mut Lineage,
        layer: Option<&LogicalPlan>,
        other: &DFSchema,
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
            expressions.extend(extra.into_iter().map(|expr| {
                // A plain column can pass through a scan without a physical
                // rename. Keep it private if either side already uses its name.
                if let Expr::Column(c) = &expr
                    && !needs_column_alias(c, |name| {
                        other.has_column_with_unqualified_name(name)
                            || layer.is_some_and(|node| {
                                node.schema().has_column_with_unqualified_name(name)
                            })
                    })
                {
                    expr
                } else {
                    expr.alias(self.name())
                }
            }));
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

    fn direct_input(
        &mut self,
        id: usize,
        input: &FlatInput<'_>,
        left: &RewrittenSubtree,
        right: &LogicalPlan,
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
        let mut comparisons = vec![];
        let mut filters = vec![];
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
                            Predicate::JoinFilter(expr) => {
                                let columns = expr
                                    .column_refs()
                                    .into_iter()
                                    .map(|c| (c, Expr::Column(c.clone())))
                                    .collect();
                                filters.push(JoinFilter {
                                    operator,
                                    expr,
                                    columns,
                                });
                                continue;
                            }
                            Predicate::Comparison(outer, op, right) => (outer, op, right),
                            Predicate::DomainOnly => return Ok(None),
                        };
                        let Some(left) =
                            self.bind_left_operand(outer.clone(), operator, owner, left)?
                        else {
                            return Ok(None);
                        };
                        comparisons.push(Comparison {
                            left,
                            op,
                            right: right.clone(),
                        });
                    }
                    if let Some(predicate) = conjunction(local) {
                        Arc::new(LogicalPlan::Filter(Filter::try_new(predicate, plan)?))
                    } else {
                        plan
                    }
                }
                Layer::Project(node) => self.project_join_operands(
                    plan,
                    &mut lineage,
                    Some(node),
                    left.plan.schema(),
                    comparisons
                        .iter_mut()
                        .map(|c| &mut c.right)
                        .chain(filters.iter_mut().flat_map(|f| f.columns.values_mut())),
                )?,
            };
        }
        if comparisons.is_empty() && filters.is_empty() {
            return Ok(None);
        }
        let plan = self.project_join_operands(
            plan,
            &mut lineage,
            Some(right),
            left.plan.schema(),
            comparisons
                .iter_mut()
                .map(|c| &mut c.right)
                .chain(filters.iter_mut().flat_map(|f| f.columns.values_mut())),
        )?;
        let mut predicates = vec![];
        for filter in filters {
            let expr = filter
                .expr
                .clone()
                .transform_up(|expr| {
                    if let Expr::Column(column) = &expr {
                        return Ok(Transformed::yes(filter.columns[column].clone()));
                    }
                    Ok(Transformed::no(expr))
                })
                .data()?;
            let Some(predicate) =
                self.bind_left_operand(expr, filter.operator, owner, left)?
            else {
                return Ok(None);
            };
            predicates.push(predicate);
        }
        Ok(Some(DirectInput {
            plan,
            lineage,
            comparisons,
            filter: conjunction(predicates),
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
            mut lineage,
            comparisons,
            filter: guard,
        } = input;
        let (mut keys, mut bounds): (Vec<_>, Vec<_>) =
            comparisons.into_iter().partition(|c| c.op == Operator::Eq);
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
        left.plan = self.project_join_operands(
            left.plan,
            &mut lineage,
            None,
            right.plan.schema(),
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
