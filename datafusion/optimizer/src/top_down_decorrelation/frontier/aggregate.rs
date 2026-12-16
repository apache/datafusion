// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use datafusion_common::{
    FunctionalDependence, FunctionalDependencies, Spans, not_impl_err,
};
use datafusion_expr::expr::Case;
use datafusion_expr::utils::grouping_set_to_exprlist;
use datafusion_expr::{Aggregate, EmptyRelation, GroupingSet, Volatility};

use super::*;
use crate::utils::is_repeatable;

pub(in crate::top_down_decorrelation) fn supports_aggregate(
    aggregate: &Aggregate,
    outer: bool,
    fallible: bool,
) -> Result<bool> {
    let schema = aggregate.input.schema();
    for expr in grouping_set_to_exprlist(&aggregate.group_expr)? {
        if !total(expr, schema, outer)? {
            return Ok(false);
        }
    }
    for expr in &aggregate.aggr_expr {
        let Expr::AggregateFunction(function) = unalias(expr) else {
            return Ok(false);
        };
        if function.func.signature().volatility != Volatility::Immutable {
            return Ok(false);
        }
        for operand in function
            .params
            .args
            .iter()
            .chain(function.params.filter.as_deref())
            .chain(function.params.order_by.iter().map(|sort| &sort.expr))
        {
            if total(operand, schema, outer)? {
                continue;
            }
            if !fallible
                || operand.is_volatile()
                || operand.exists(|expr| {
                    Ok(subquery(expr).is_some()
                        || matches!(
                            expr,
                            Expr::OuterReferenceColumn(field, _)
                                if !outer || !exact_type(field.data_type())
                        ))
                })?
            {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

pub(in crate::top_down_decorrelation) fn prepare_group_input(
    aggregate: &mut Aggregate,
) -> Result<bool> {
    let Some((filter, _)) = group_filter(aggregate)? else {
        return Ok(false);
    };
    let moved = move_group_filter(filter)?;
    let changed = moved.is_some();
    if let Some(moved) = moved {
        let mut input = &mut aggregate.input;
        loop {
            input = match Arc::make_mut(input) {
                LogicalPlan::SubqueryAlias(a) => &mut a.input,
                LogicalPlan::Projection(p) => &mut p.input,
                node => {
                    *node = Arc::unwrap_or_clone(moved);
                    break;
                }
            };
        }
    }
    // A deterministic expression of another group key can still fail. Keep it
    // in an input field so simplification preserves the requested calculation.
    let mut demands = demand::InputDemands::new(Arc::clone(&aggregate.input), &[]);
    let mut fields = HashMap::<Expr, Expr>::new();
    let mut project = |expr: Expr| -> Result<Transformed<Expr>> {
        if total(&expr, aggregate.input.schema(), true)?
            || expr.contains_outer()
            || !is_repeatable(&expr)
        {
            return Ok(Transformed::no(expr));
        }
        if let Some(field) = fields.get(&expr) {
            return Ok(Transformed::yes(field.clone()));
        }
        let (relation, name) = expr.qualified_name();
        let field = demands.add(expr.clone())?.alias_qualified(relation, name);
        fields.insert(expr, field.clone());
        Ok(Transformed::yes(field))
    };
    for key in &mut aggregate.group_expr {
        *key = if matches!(key, Expr::GroupingSet(_)) {
            key.clone().map_children(&mut project)?.data
        } else {
            project(key.clone())?.data
        };
    }
    aggregate.input = demands.input;
    Ok(changed || !fields.is_empty())
}

fn projection_input(plan: &LogicalPlan) -> Result<Option<(&Arc<LogicalPlan>, bool)>> {
    match plan {
        LogicalPlan::SubqueryAlias(a) => Ok(Some((&a.input, false))),
        LogicalPlan::Projection(p) => {
            let mut fallible = false;
            for expr in &p.expr {
                if expr.contains_outer() || !is_repeatable(expr) {
                    return Ok(None);
                }
                fallible |= !total(expr, p.input.schema(), false)?;
            }
            Ok(Some((&p.input, fallible)))
        }
        _ => Ok(None),
    }
}

fn group_filter(aggregate: &Aggregate) -> Result<Option<(&Filter, bool)>> {
    if aggregate.group_expr.is_empty() {
        return Ok(None);
    }
    let mut input = aggregate.input.as_ref();
    let mut fallible = false;
    while let Some((next, may_fail)) = projection_input(input)? {
        fallible |= may_fail;
        input = next;
    }
    if let LogicalPlan::Filter(filter) = input
        && filter.predicate.contains_outer()
        && total(&filter.predicate, filter.input.schema(), true)?
    {
        return Ok(Some((filter, fallible)));
    }
    Ok(None)
}

pub(in crate::top_down_decorrelation) fn matched_group_source(
    aggregate: &Aggregate,
) -> Result<Option<&LogicalPlan>> {
    Ok(group_filter(aggregate)?
        .and_then(|(filter, fallible)| fallible.then_some(filter.input.as_ref())))
}

fn move_group_filter(filter: &Filter) -> Result<Option<Arc<LogicalPlan>>> {
    let mut source = &filter.input;
    let mut projections = vec![];
    let mut last_fallible = None;
    while let Some((input, fallible)) = projection_input(source)? {
        projections.push(source.as_ref());
        if fallible {
            last_fallible = Some((projections.len(), input));
        }
        source = input;
    }
    let Some((depth, source)) = last_fallible else {
        return Ok(None);
    };
    projections.truncate(depth);
    let mut required = filter
        .predicate
        .column_refs()
        .into_iter()
        .map(|column| filter.input.schema().index_of_column(column))
        .collect::<Result<BTreeSet<_>>>()?;
    let mut keys = vec![];
    for layer in &projections {
        let LogicalPlan::Projection(projection) = layer else {
            continue;
        };
        let schema = projection.input.schema();
        let mut inputs = BTreeSet::new();
        for &slot in &required {
            let key = &projection.expr[slot];
            if !total(key, schema, false)? {
                return Ok(None);
            }
            for column in key.column_refs() {
                inputs.insert(schema.index_of_column(column)?);
            }
        }
        keys.push((projection, required));
        required = inputs;
    }

    // Keep each calculated key in one field. Inlining k + k through a chain of
    // projections could double the size of the predicate at each step.
    let mut slots = required
        .into_iter()
        .map(|i| (i, column_at(source.schema(), i)))
        .collect();
    let mut demands = demand::InputDemands::new(Arc::clone(source), &[]);
    for (projection, required) in keys.into_iter().rev() {
        let mut projected = BTreeMap::new();
        for slot in required {
            let key = remap_group_columns(
                unalias(&projection.expr[slot]),
                projection.input.schema(),
                &slots,
            )?;
            let key = if matches!(key, Expr::Column(_)) {
                key
            } else {
                demands.add(key)?
            };
            projected.insert(slot, key);
        }
        slots = projected;
    }
    let predicate =
        remap_group_columns(&filter.predicate, filter.input.schema(), &slots)?;
    let mut input = Arc::new(LogicalPlan::Filter(Filter::try_new(
        predicate,
        demands.input,
    )?));
    for layer in projections.into_iter().rev() {
        let mut layer = layer.clone();
        match &mut layer {
            LogicalPlan::Projection(p) => p.input = input,
            LogicalPlan::SubqueryAlias(a) => a.input = input,
            _ => unreachable!(),
        }
        input = Arc::new(layer);
    }
    Ok(Some(input))
}

fn remap_group_columns(
    expr: &Expr,
    schema: &DFSchema,
    slots: &BTreeMap<usize, Expr>,
) -> Result<Expr> {
    expr.clone()
        .transform_up(|expr| {
            let Expr::Column(column) = &expr else {
                return Ok(Transformed::no(expr));
            };
            Ok(Transformed::yes(
                slots[&schema.index_of_column(column)?].clone(),
            ))
        })
        .data()
}

// The analyzer expresses GROUPING as an integer calculation on the native ID.
// A cast to Int32 is total only if the selected bits fit in its positive range.
pub(super) fn safe_grouping_mask(expr: &Expr) -> bool {
    grouping_bits(expr).is_some_and(|bits| i32::try_from(bits).is_ok())
}

fn grouping_bits(expr: &Expr) -> Option<u64> {
    let literal = |expr: &Expr| match expr {
        Expr::Literal(ScalarValue::UInt8(Some(n)), _) => Some(u64::from(*n)),
        Expr::Literal(ScalarValue::UInt16(Some(n)), _) => Some(u64::from(*n)),
        Expr::Literal(ScalarValue::UInt32(Some(n)), _) => Some(u64::from(*n)),
        Expr::Literal(ScalarValue::UInt64(Some(n)), _) => Some(*n),
        _ => None,
    };
    match expr {
        Expr::Column(column)
            if column.relation.is_none()
                && column.name == Aggregate::INTERNAL_GROUPING_ID =>
        {
            Some(u64::MAX)
        }
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => match op {
            Operator::BitwiseAnd => Some(grouping_bits(left)? & literal(right)?),
            Operator::BitwiseOr => Some(grouping_bits(left)? | grouping_bits(right)?),
            Operator::BitwiseShiftLeft => {
                grouping_bits(left)?.checked_shl(literal(right)?.try_into().ok()?)
            }
            Operator::BitwiseShiftRight => {
                grouping_bits(left)?.checked_shr(literal(right)?.try_into().ok()?)
            }
            _ => None,
        },
        _ => None,
    }
}

struct Grouping {
    omitted: Vec<bool>,
    id: Option<ScalarValue>,
}

fn groupings(aggregate: &Aggregate, columns: &[&Expr]) -> Result<Vec<Grouping>> {
    let [Expr::GroupingSet(grouping_set)] = aggregate.group_expr.as_slice() else {
        return Ok(vec![Grouping {
            omitted: vec![false; columns.len()],
            id: None,
        }]);
    };
    let n = columns.len();
    // Check before expanding a CUBE into exponentially many masks.
    if n > 64 {
        return not_impl_err!(
            "Grouping sets with more than 64 columns are not supported"
        );
    }
    let sets: Vec<Vec<bool>> = match grouping_set {
        GroupingSet::GroupingSets(sets) => {
            Aggregate::grouping_set_masks(columns, sets).collect()
        }
        GroupingSet::Rollup(_) => (0..=n)
            .map(|length| (0..n).map(|slot| slot >= length).collect())
            .collect(),
        GroupingSet::Cube(_) => {
            use itertools::Itertools;
            (0..=n)
                .flat_map(|excluded| (0..n).combinations(excluded))
                .map(|excluded| (0..n).map(|slot| excluded.contains(&slot)).collect())
                .collect()
        }
    };
    let (required_type, ids) = Aggregate::grouping_ids(n, &sets)?;
    let id_type = aggregate.schema.field(n).data_type();
    if id_type.primitive_width() < required_type.primitive_width() {
        return internal_err!(
            "Grouping IDs require {required_type} but the aggregate schema specifies {id_type}"
        );
    }
    sets.into_iter()
        .zip(ids)
        .map(|(omitted, id)| {
            let id = match id_type {
                DataType::UInt8 => ScalarValue::from(id as u8),
                DataType::UInt16 => ScalarValue::from(id as u16),
                DataType::UInt32 => ScalarValue::from(id as u32),
                DataType::UInt64 => ScalarValue::from(id),
                _ => return internal_err!("unexpected grouping ID type {id_type}"),
            };
            Ok(Grouping {
                omitted,
                id: Some(id),
            })
        })
        .collect()
}

impl Frontier<'_> {
    pub(super) fn prune_inferred_groups(
        &self,
        plan: Arc<LogicalPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<LogicalPlan>> {
        use crate::optimize_projections::OptimizeProjections;
        use crate::{OptimizerContext, OptimizerRule};

        if self.inferred_groups.is_empty() {
            return Ok(plan);
        }
        // Only the complete plan tells us which inferred columns the caller reads.
        // SQL cannot reconstruct the added dependency across the binding join.
        let context = OptimizerContext::new_with_config_options(Arc::new(config.clone()));
        let pruned =
            OptimizeProjections::new().rewrite(Arc::unwrap_or_clone(plan), &context)?;
        let result = pruned.data.transform_up_with_subqueries(|mut plan| {
            if let LogicalPlan::Aggregate(aggregate) = &mut plan
                && let LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(scan)) =
                    aggregate.input.as_ref()
                && self.inferred_groups.contains(&scan.id())
            {
                aggregate.implicit_group_expr_count = 0;
                return Ok(Transformed::yes(plan));
            }
            Ok(Transformed::no(plan))
        })?;
        Ok(Arc::new(result.data))
    }

    pub(super) fn aggregate(
        &mut self,
        original: &LogicalPlan,
        aggregate: &Aggregate,
        operator: OperatorId,
        mut input: RewrittenSubtree,
        domain: Option<&Domain>,
    ) -> Result<RewrittenSubtree> {
        let Some(domain) = domain else {
            let mut rebuilt = Aggregate::try_new_with_schema(
                input.plan,
                aggregate.group_expr.clone(),
                aggregate.aggr_expr.clone(),
                Arc::clone(&aggregate.schema),
            )?;
            rebuilt.implicit_group_expr_count = aggregate.implicit_group_expr_count;
            return checked(original, LogicalPlan::Aggregate(rebuilt), BTreeMap::new());
        };
        let matched = matched_group_source(aggregate)?.is_some();
        let explicit = if matched {
            aggregate.explicit_group_exprs()?
        } else {
            &aggregate.group_expr
        };
        let implicit = &aggregate.group_expr[explicit.len()..];
        if !implicit.is_empty() {
            // Different bindings can give the same key different values.
            // Include the binding columns before reusing the original dependencies.
            let original = aggregate.input.schema();
            let dependencies = original
                .functional_dependencies()
                .iter()
                .filter(|fd| fd.is_valid_across_nulls(original))
                .map(|fd| {
                    let mut keys = fd.source_indices.clone();
                    keys.extend(input.output.representatives.values().copied());
                    FunctionalDependence::new(keys, fd.target_indices.clone(), true)
                        .with_null_equality(NullEquality::NullEqualsNull)
                })
                .collect();
            let schema = match Arc::make_mut(&mut input.plan) {
                LogicalPlan::Projection(p) => &mut p.schema,
                LogicalPlan::SubqueryAlias(a) => &mut a.schema,
                _ => unreachable!(),
            };
            *schema = Arc::new(schema.as_ref().clone().with_functional_dependencies(
                FunctionalDependencies::new(dependencies),
            )?);
        }
        let columns = grouping_set_to_exprlist(explicit)?;
        let groupings = groupings(aggregate, &columns)?;
        let visible = columns
            .into_iter()
            .map(|expr| {
                self.bind(expr, operator, &input)
                    .map(|expr| expr.alias(self.name()))
            })
            .collect::<Result<Vec<_>>>()?;
        let functions = aggregate
            .aggr_expr
            .iter()
            .map(|expr| {
                self.bind(unalias(expr), operator, &input)
                    .map(|expr| expr.alias(self.name()))
            })
            .collect::<Result<Vec<_>>>()?;
        // HAVING can move through an aggregate and evaluate a projected group
        // key below the binding join, including on rows the join excluded.
        let shared = if groupings.len() > 1 || matched {
            let shared = MaterializedCteBuilder::new(
                self.name(),
                Arc::unwrap_or_clone(input.plan),
            );
            let scan = shared.scan();
            if !implicit.is_empty() {
                self.inferred_groups.insert(scan.id());
            }
            input.plan = Arc::new(LogicalPlan::from(scan));
            Some(shared)
        } else {
            None
        };
        let bindings = input
            .output
            .representatives
            .keys()
            .copied()
            .collect::<Vec<_>>();
        let binding_groups = bindings
            .iter()
            .map(|binding| {
                representative(&input, binding).map(|expr| expr.alias(self.name()))
            })
            .collect::<Result<Vec<_>>>()?;

        let mut branches = Vec::with_capacity(groupings.len());
        for grouping in groupings {
            let mut groups = visible
                .iter()
                .zip(&grouping.omitted)
                .filter(|(_, omitted)| !**omitted)
                .map(|(expr, _)| expr.clone())
                .collect::<Vec<_>>();
            let group_count = groups.len();
            groups.extend(binding_groups.iter().cloned());
            groups.extend_from_slice(implicit);
            let mut rebuilt =
                Aggregate::try_new(Arc::clone(&input.plan), groups, functions.clone())?;
            rebuilt.implicit_group_expr_count = implicit.len();
            let aggregate = LogicalPlan::Aggregate(rebuilt);
            let representatives = bindings.iter().copied().zip(group_count..).collect();
            let mut result = RewrittenSubtree {
                plan: Arc::new(aggregate),
                output: OutputMap {
                    visible: Vec::new(),
                    representatives,
                },
            };
            if group_count == 0 {
                result = self.complete_static(result, domain, &input, &functions)?;
            }
            let mut present_slots = 0..group_count;
            let mut output = grouping
                .omitted
                .iter()
                .enumerate()
                .map(|(slot, omitted)| {
                    if !*omitted {
                        let slot =
                            present_slots.next().expect("one slot per present key");
                        Ok(column_at(result.plan.schema(), slot))
                    } else {
                        Ok(lit(ScalarValue::try_from(
                            original.schema().field(slot).data_type(),
                        )?))
                    }
                })
                .collect::<Result<Vec<_>>>()?;
            output.extend(grouping.id.map(lit));
            output.extend(
                (group_count + bindings.len()..result.plan.schema().fields().len())
                    .map(|slot| column_at(result.plan.schema(), slot)),
            );
            branches.push(project(original, output, &result)?);
        }
        let mut result = combine(original, branches)?;
        if let Some(shared) = shared {
            result.plan =
                Arc::new(shared.build(Arc::unwrap_or_clone(result.plan))?.into());
        }
        Ok(result)
    }

    fn complete_static(
        &mut self,
        mut grouped: RewrittenSubtree,
        domain: &Domain,
        input: &RewrittenSubtree,
        functions: &[Expr],
    ) -> Result<RewrittenSubtree> {
        let schema = Arc::clone(grouped.plan.schema());
        let keys = binding_keys(
            &domain.scan.plan,
            &grouped,
            &domain.scan.output.representatives,
        )?;
        let left_width = domain.scan.plan.schema().fields().len();
        let mut columns = schema
            .columns()
            .into_iter()
            .map(Expr::Column)
            .collect::<Vec<_>>();
        columns.push(lit(true).alias(self.name()));
        let present =
            LogicalPlan::Projection(Projection::try_new(columns, grouped.plan)?);
        let joined = Arc::new(LogicalPlan::Join(Join::try_new(
            Arc::clone(&domain.scan.plan),
            Arc::new(present),
            keys,
            None,
            JoinType::Left,
            JoinConstraint::On,
            NullEquality::NullEqualsNull,
            false,
        )?));
        let present = Expr::IsNotNull(Box::new(column_at(
            joined.schema(),
            left_width + schema.fields().len(),
        )));
        let mut payload = domain
            .scan
            .output
            .representatives
            .keys()
            .map(|binding| {
                column_at(joined.schema(), domain.scan.output.representatives[binding])
                    .alias(schema.field(grouped.output.representatives[binding]).name())
            })
            .collect::<Vec<_>>();
        // An existing group can return NULL. Only an absent group demands the
        // native accumulator on a zero-row input.
        let empty = Arc::new(LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::clone(input.plan.schema()),
        }));
        for (slot, function) in functions.iter().enumerate() {
            let scalar = Subquery {
                subquery: Arc::new(LogicalPlan::Aggregate(Aggregate::try_new(
                    Arc::clone(&empty),
                    vec![],
                    vec![function.clone()],
                )?)),
                outer_ref_columns: vec![],
                spans: Spans::new(),
            }
            .with_scalar_occurrence()?;
            let name = function.schema_name().to_string();
            let empty = datafusion_expr::dependent_scalar::DependentScalar::expression(
                name.clone(),
                true,
                false,
                vec![Expr::ScalarSubquery(scalar)],
            );
            let real = column_at(
                joined.schema(),
                left_width + grouped.output.representatives.len() + slot,
            );
            payload.push(
                Expr::Case(Case::new(
                    None,
                    vec![(Box::new(present.clone()), Box::new(real))],
                    Some(Box::new(empty)),
                ))
                .alias(name),
            );
        }
        grouped.plan = Arc::new(LogicalPlan::Projection(
            Projection::try_new_with_schema(payload, joined, schema)?,
        ));
        Ok(grouped)
    }
}

fn combine(
    original: &LogicalPlan,
    mut branches: Vec<RewrittenSubtree>,
) -> Result<RewrittenSubtree> {
    if branches.len() == 1 {
        return Ok(branches.swap_remove(0));
    }
    let representatives = branches
        .first()
        .ok_or_else(|| internal_datafusion_err!("aggregate has no grouping sets"))?
        .output
        .representatives
        .clone();
    let inputs = branches.into_iter().map(|branch| branch.plan).collect();
    let plan = Arc::new(LogicalPlan::Union(Union::try_new(inputs)?));
    let output = (0..original.schema().fields().len())
        .map(|slot| column_at(plan.schema(), slot))
        .collect();
    project(
        original,
        output,
        &RewrittenSubtree {
            plan,
            output: OutputMap {
                visible: Vec::new(),
                representatives,
            },
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion_expr::{LogicalPlanBuilder, col};

    #[test]
    fn grouping_budget_rejects_a_stale_schema() -> Result<()> {
        let input = LogicalPlanBuilder::empty(true)
            .project((0..8).map(|i| lit(i).alias(format!("c{i}"))))?
            .build()?;
        let keys = (0..8).map(|i| col(format!("c{i}"))).collect::<Vec<_>>();
        let sets = |sets| vec![Expr::GroupingSet(GroupingSet::GroupingSets(sets))];
        let original = Aggregate::try_new(
            Arc::new(input),
            sets(vec![keys.clone(), vec![]]),
            vec![],
        )?;
        let repeated = Aggregate::try_new_with_schema(
            original.input,
            sets(vec![keys, vec![], vec![]]),
            vec![],
            original.schema,
        )?;
        let columns = grouping_set_to_exprlist(&repeated.group_expr)?;
        let result = groupings(&repeated, &columns);
        assert!(
            matches!(result, Err(DataFusionError::Internal(message)) if message.contains("UInt16"))
        );
        Ok(())
    }
}
