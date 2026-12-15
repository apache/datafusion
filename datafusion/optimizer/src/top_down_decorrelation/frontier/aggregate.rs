// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use datafusion_common::{Spans, not_impl_err};
use datafusion_expr::expr::Case;
use datafusion_expr::utils::grouping_set_to_exprlist;
use datafusion_expr::{Aggregate, EmptyRelation, GroupingSet, Volatility};

use super::*;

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
        let columns = grouping_set_to_exprlist(&aggregate.group_expr)?;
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
        let shared = if groupings.len() > 1 {
            let shared = MaterializedCteBuilder::new(
                self.name(),
                Arc::unwrap_or_clone(input.plan),
            );
            input.plan = Arc::new(LogicalPlan::from(shared.scan()));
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
            let aggregate = LogicalPlan::Aggregate(Aggregate::try_new(
                Arc::clone(&input.plan),
                groups,
                functions.clone(),
            )?);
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
