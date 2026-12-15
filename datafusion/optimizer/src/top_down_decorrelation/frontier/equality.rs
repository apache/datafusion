// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use super::*;
use datafusion_expr::Aggregate;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum EqualitySlot {
    Local(usize),
    Captured(Binding),
}

impl Frontier<'_> {
    pub(super) fn linear_equality_right(
        &mut self,
        id: usize,
        slots: &BTreeMap<Binding, usize>,
    ) -> Result<Option<RewrittenSubtree>> {
        let mut right = &self.index.dependencies[id].right.plan;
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
        outer_rows: usize,
    ) -> Result<Option<(RewrittenSubtree, ScalarValue)>> {
        let dependency = &self.index.dependencies[id];
        if !matches!(dependency.consumer, Consumer::Single { at_most_one: true })
            || !dependency.usage.guards.is_empty()
        {
            return Ok(None);
        }
        let mut plan = &dependency.right.plan;
        let mut edge = InputEdge::Dependent(id);
        let mut slot = dependency.demand.payload.start;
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
        let max_rows = outer_rows.saturating_mul(2);
        let Some(right) =
            self.equality_right(&aggregate.input, edge, slots, Some(max_rows))?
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
        max_group_input_rows: Option<usize>,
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
                    || max_group_input_rows.is_some() && !total(predicate, input, true)?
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

        if let Some(max_rows) = max_group_input_rows
            && bounded_rows(right).is_none_or(|rows| rows > max_rows)
        {
            return Ok(None);
        }
        let representatives = local_representatives(&equalities);
        if representatives.len() != slots.len()
            || !slots
                .keys()
                .all(|binding| representatives.contains_key(binding))
            || !finite(
                right,
                false,
                false,
                BoundedAdmission {
                    scans: if max_group_input_rows.is_some() {
                        ScanMode::Snapshot
                    } else {
                        ScanMode::None
                    },
                    ..BoundedAdmission::default()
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

pub(super) fn bounded_rows(mut plan: &LogicalPlan) -> Option<usize> {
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
