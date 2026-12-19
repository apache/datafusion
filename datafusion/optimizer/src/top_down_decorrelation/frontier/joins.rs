// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use datafusion_expr::expr::Case;
use datafusion_expr::{AsOfJoin, AsOfMatch};

use super::*;

pub(super) fn has_join(plan: &LogicalPlan) -> Result<bool> {
    plan.exists(|plan| {
        Ok(match plan {
            LogicalPlan::Join(join) => lateral_subquery(&join.right).is_none(),
            LogicalPlan::AsOfJoin(_) => true,
            _ => false,
        })
    })
}

pub(super) fn supports_operands(
    left: &LogicalPlan,
    right: &LogicalPlan,
    allow_volatile: bool,
    mode: DependencyMode,
    context: RewriteContext,
) -> Result<bool> {
    let context = if allow_volatile {
        RewriteContext {
            join_operand: true,
            cte_demand: false,
            ..context
        }
    } else {
        context.total()
    };
    Ok(can_use_frontier(left, mode, false, context)?
        && can_use_frontier(right, mode, false, context)?)
}

pub(super) fn volatile_scalar(
    expr: &Expr,
    schema: &DFSchema,
    dependencies: bool,
) -> Result<bool> {
    let Expr::ScalarFunction(function) = expr else {
        return Ok(false);
    };
    if !expr.is_volatile_node() {
        return Ok(false);
    }
    for argument in &function.args {
        if !total(argument, schema, dependencies)? {
            return Ok(false);
        }
    }
    Ok(true)
}

pub(super) fn supports_join(
    join: &Join,
    dependencies: bool,
    context: RewriteContext,
) -> Result<bool> {
    if join.null_aware
        || !matches!(
            join.join_type,
            JoinType::Inner
                | JoinType::Left
                | JoinType::Right
                | JoinType::Full
                | JoinType::LeftSemi
                | JoinType::RightSemi
                | JoinType::LeftAnti
                | JoinType::RightAnti
        )
        || !supports_join_keys(
            &join.on,
            join.left.schema(),
            join.right.schema(),
            dependencies,
        )?
    {
        return Ok(false);
    }
    if let Some(filter) = &join.filter {
        let schema = join.left.schema().join(join.right.schema())?;
        let allow_volatile = context.fallible_operands
            && !filter.exists(|expr| Ok(subquery(expr).is_some()))?
            && matches!(
                join.join_type,
                JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full
            );
        for clause in split_conjunction(filter) {
            if dependencies
                && let Some((subquery, consumer)) = Consumer::from_expr(clause)?
            {
                let safe = match consumer {
                    Consumer::Exists { .. } => true,
                    Consumer::Mark(mark) => {
                        supports_mark(&mark, &subquery.subquery, &schema)?
                    }
                    Consumer::Single { at_most_one: true } => {
                        subquery.subquery.schema().fields().len() == 1
                            && subquery.subquery.schema().field(0).data_type()
                                == &DataType::Boolean
                    }
                    _ => false,
                };
                if !safe
                    || !can_use_frontier(
                        &subquery.subquery,
                        DependencyMode::Joint,
                        false,
                        context.total(),
                    )?
                {
                    return Ok(false);
                }
            } else if !(total(clause, &schema, dependencies)?
                || allow_volatile && volatile_scalar(clause, &schema, dependencies)?)
            {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

pub(super) fn supports_asof(join: &AsOfJoin, dependencies: bool) -> Result<bool> {
    for condition in
        std::iter::once(join.match_condition.as_ref()).chain(join.bounds.iter())
    {
        if !total(&condition.left, join.left.schema(), dependencies)?
            || !total(&condition.right, join.right.schema(), dependencies)?
        {
            return Ok(false);
        }
    }
    supports_join_keys(
        &join.on,
        join.left.schema(),
        join.right.schema(),
        dependencies,
    )
}

fn supports_join_keys(
    keys: &[(Expr, Expr)],
    left: &DFSchema,
    right: &DFSchema,
    dependencies: bool,
) -> Result<bool> {
    for (lhs, rhs) in keys {
        if !total(lhs, left, dependencies)? || !total(rhs, right, dependencies)? {
            return Ok(false);
        }
    }
    Ok(true)
}

impl Frontier<'_> {
    pub(super) fn ordinary_join(
        &mut self,
        original: &LogicalPlan,
        join: &Join,
        operator: OperatorId,
        left: RewrittenSubtree,
        right: RewrittenSubtree,
    ) -> Result<RewrittenSubtree> {
        let right = self.disjoint_right(&left, right)?;
        let owners = self.owners.get(&operator).cloned().unwrap_or_default();
        if owners.is_empty() {
            let result =
                self.comparison_join(join, operator, &left, &right, join.join_type)?;
            return self.join_output(original, join.join_type, &left, &right, result);
        }

        if join.join_type == JoinType::Inner {
            let matched = self.matched_pairs(join, operator, &left, &right, owners)?;
            return project(original, visible_columns(&matched), &matched);
        }

        // Number each side before it fans out to candidate evaluation and
        // preservation. Equal payloads can be separate matched occurrences.
        let (left_cte, mut left, left_id) = self.numbered_side(left)?;
        let (right_cte, right, right_id) = self.numbered_side(right)?;
        let matched = self.matched_pairs(join, operator, &left, &right, owners)?;
        let edge_left = self.name();
        let edge_right = self.name();
        let edges = Arc::new(LogicalPlan::Projection(Projection::try_new(
            vec![
                Expr::Column(left_id.clone()).alias(&edge_left),
                Expr::Column(right_id.clone()).alias(&edge_right),
            ],
            matched.plan,
        )?));
        let kind = join.join_type;
        let left_key = (
            Expr::Column(left_id),
            Expr::Column(Column::from_name(edge_left)),
        );
        let right_key = (
            Expr::Column(Column::from_name(edge_right)),
            Expr::Column(right_id),
        );
        let result = match kind {
            JoinType::LeftSemi | JoinType::LeftAnti => {
                rematch(Arc::clone(&left.plan), edges, left_key, kind)?
            }
            JoinType::RightSemi | JoinType::RightAnti => {
                rematch(edges, Arc::clone(&right.plan), right_key, kind)?
            }
            _ => {
                let first_kind = if matches!(kind, JoinType::Left | JoinType::Full) {
                    JoinType::Left
                } else {
                    JoinType::Inner
                };
                left.plan = Arc::new(rematch(
                    Arc::clone(&left.plan),
                    edges,
                    left_key,
                    first_kind,
                )?);
                rematch(
                    Arc::clone(&left.plan),
                    Arc::clone(&right.plan),
                    right_key,
                    kind,
                )?
            }
        };
        let restored =
            self.join_output(original, join.join_type, &left, &right, result)?;
        checked(
            original,
            consumers::with_materialized(
                Arc::unwrap_or_clone(restored.plan),
                vec![left_cte, right_cte],
            )?,
            restored.output.representatives,
        )
    }

    fn matched_pairs(
        &mut self,
        join: &Join,
        operator: OperatorId,
        left: &RewrittenSubtree,
        right: &RewrittenSubtree,
        owners: Vec<usize>,
    ) -> Result<RewrittenSubtree> {
        let joined =
            self.comparison_join(join, operator, left, right, JoinType::Inner)?;
        let schema = join.left.schema().join(join.right.schema())?;
        let mut result = RewrittenSubtree {
            output: OutputMap::checked(
                &schema,
                joined.schema(),
                join_visible(JoinType::Inner, left, right),
                left.output.representatives.clone(),
            )?,
            plan: Arc::new(joined),
        };
        // Candidate predicates see both original input rows. Keep the
        // auxiliary occurrence IDs available for preserving-join rematching.
        for owner in owners {
            if matches!(
                self.index.dependencies[owner].consumer,
                Consumer::Exists { .. }
            ) {
                result = self.exists(result, owner)?;
            } else {
                let (mut evaluated, predicate) =
                    self.projected_consumer(result, owner, None)?;
                evaluated.plan = Arc::new(LogicalPlan::Filter(Filter::try_new(
                    predicate,
                    evaluated.plan,
                )?));
                result = evaluated;
            }
        }
        Ok(result)
    }

    fn comparison_join(
        &self,
        join: &Join,
        operator: OperatorId,
        left: &RewrittenSubtree,
        right: &RewrittenSubtree,
        kind: JoinType,
    ) -> Result<LogicalPlan> {
        let mut on = self.join_keys(&join.on, operator, left, right)?;
        on.extend(private_keys(
            left,
            right,
            &left.output.representatives,
            join.null_equality,
        )?);
        let mut clauses = Vec::new();
        for clause in join.filter.iter().flat_map(split_conjunction) {
            if Consumer::from_expr(clause)?.is_none() {
                clauses.push(self.bind(clause, operator, left)?);
            }
        }
        Ok(LogicalPlan::Join(Join::try_new(
            Arc::clone(&left.plan),
            Arc::clone(&right.plan),
            on,
            conjunction(clauses),
            kind,
            join.join_constraint,
            join.null_equality,
            false,
        )?))
    }

    pub(super) fn asof_join(
        &mut self,
        original: &LogicalPlan,
        join: &AsOfJoin,
        operator: OperatorId,
        mut left: RewrittenSubtree,
        right: RewrittenSubtree,
        lateral_slots: Option<&BTreeMap<Binding, usize>>,
    ) -> Result<RewrittenSubtree> {
        let mut right = self.disjoint_right(&left, right)?;
        let mut on = self.join_keys(&join.on, operator, &left, &right)?;
        let comparison = |condition: &AsOfMatch| -> Result<_> {
            Ok(AsOfMatch::new(
                self.bind(&condition.left, operator, &left)?,
                condition.op,
                self.bind(&condition.right, operator, &right)?,
            ))
        };
        let match_condition = comparison(&join.match_condition)?;
        let bounds = join.bounds.iter().map(comparison).collect::<Result<_>>()?;
        // Captures from this ASOF left input constrain the search but expire
        // here. Only inherited bindings belong in the join's output map.
        let slots = lateral_slots.unwrap_or(&left.output.representatives);
        let keys = private_keys(&left, &right, slots, NullEquality::NullEqualsNothing)?;
        // ASOF has one equality mode. Non-null private keys isolate the
        // active bindings without changing SQL equality or nearest-row order.
        let (left_keys, right_keys): (Vec<_>, Vec<_>) = keys.into_iter().unzip();
        let left_keys = self.project_join_keys(&mut left, left_keys)?;
        let right_keys = self.project_join_keys(&mut right, right_keys)?;
        on.extend(left_keys.into_iter().zip(right_keys));
        let result = LogicalPlan::AsOfJoin(
            AsOfJoin::try_new(
                Arc::clone(&left.plan),
                Arc::clone(&right.plan),
                on,
                match_condition,
                join.join_constraint,
            )?
            .with_bounds(bounds)?,
        );
        self.join_output(original, JoinType::Left, &left, &right, result)
    }

    fn join_keys(
        &self,
        keys: &[(Expr, Expr)],
        operator: OperatorId,
        left: &RewrittenSubtree,
        right: &RewrittenSubtree,
    ) -> Result<Vec<(Expr, Expr)>> {
        keys.iter()
            .map(|(lhs, rhs)| {
                Ok((
                    self.bind(lhs, operator, left)?,
                    self.bind(rhs, operator, right)?,
                ))
            })
            .collect()
    }

    fn project_join_keys(
        &mut self,
        input: &mut RewrittenSubtree,
        keys: Vec<Expr>,
    ) -> Result<Vec<Expr>> {
        let mut projection = schema_columns(input.plan.schema());
        let width = projection.len();
        let keys = keys
            .into_iter()
            .map(|key| {
                if matches!(key, Expr::Column(_)) {
                    key
                } else {
                    let name = self.name();
                    projection.push(key.alias(&name));
                    Expr::Column(Column::from_name(name))
                }
            })
            .collect();
        if projection.len() != width {
            input.plan = Arc::new(LogicalPlan::Projection(Projection::try_new(
                projection,
                Arc::clone(&input.plan),
            )?));
        }
        Ok(keys)
    }

    fn disjoint_right(
        &mut self,
        left: &RewrittenSubtree,
        mut right: RewrittenSubtree,
    ) -> Result<RewrittenSubtree> {
        let mut columns = schema_columns(right.plan.schema());
        let mut changed = false;
        for &slot in right.output.representatives.values() {
            let name = right.plan.schema().field(slot).name();
            if left
                .plan
                .schema()
                .fields()
                .iter()
                .any(|field| field.name() == name)
            {
                columns[slot] = columns[slot].clone().alias(self.name());
                changed = true;
            }
        }
        if changed {
            right.plan = Arc::new(LogicalPlan::Projection(Projection::try_new(
                columns, right.plan,
            )?));
        }
        Ok(right)
    }

    fn numbered_side(
        &mut self,
        input: RewrittenSubtree,
    ) -> Result<(MaterializedCteBuilder, RewrittenSubtree, Column)> {
        let (numbered, key) = self.number_rows(input.plan, vec![], vec![])?;
        let cte = MaterializedCteBuilder::new(self.name(), numbered);
        let plan = Arc::new(LogicalPlan::from(cte.scan()));
        Ok((
            cte,
            RewrittenSubtree {
                plan,
                output: input.output,
            },
            key,
        ))
    }

    pub(super) fn join_output(
        &mut self,
        original: &LogicalPlan,
        kind: JoinType,
        left: &RewrittenSubtree,
        right: &RewrittenSubtree,
        joined: LogicalPlan,
    ) -> Result<RewrittenSubtree> {
        let visible = join_visible(kind, left, right);
        let width = left.plan.schema().fields().len();
        let representatives = match kind {
            JoinType::RightSemi | JoinType::RightAnti => {
                right.output.representatives.clone()
            }
            JoinType::Right => right
                .output
                .representatives
                .iter()
                .map(|(&binding, &slot)| (binding, width + slot))
                .collect(),
            _ => left.output.representatives.clone(),
        };
        let mut input = RewrittenSubtree {
            plan: Arc::new(joined),
            output: OutputMap {
                visible,
                representatives,
            },
        };
        if kind == JoinType::Full && !input.output.representatives.is_empty() {
            let schema = input.plan.schema();
            let mut columns = schema_columns(schema);
            for (&binding, slot) in &mut input.output.representatives {
                let left = column_at(schema, *slot);
                let right =
                    column_at(schema, width + right.output.representatives[&binding]);
                *slot = columns.len();
                columns.push(if_null(left, right).alias(self.name()));
            }
            input.plan = Arc::new(LogicalPlan::Projection(Projection::try_new(
                columns, input.plan,
            )?));
        }
        project(original, visible_columns(&input), &input)
    }
}

fn rematch(
    left: Arc<LogicalPlan>,
    right: Arc<LogicalPlan>,
    occurrence_keys: (Expr, Expr),
    kind: JoinType,
) -> Result<LogicalPlan> {
    Join::try_new(
        left,
        right,
        vec![occurrence_keys],
        None,
        kind,
        JoinConstraint::On,
        NullEquality::NullEqualsNothing,
        false,
    )
    .map(LogicalPlan::Join)
}

fn schema_columns(schema: &DFSchema) -> Vec<Expr> {
    schema.columns().into_iter().map(Expr::Column).collect()
}

fn visible_columns(input: &RewrittenSubtree) -> Vec<Expr> {
    input
        .output
        .visible
        .iter()
        .map(|&slot| column_at(input.plan.schema(), slot))
        .collect()
}

fn join_visible(
    kind: JoinType,
    left: &RewrittenSubtree,
    right: &RewrittenSubtree,
) -> Vec<usize> {
    match kind {
        JoinType::RightSemi | JoinType::RightAnti => right.output.visible.clone(),
        JoinType::LeftSemi | JoinType::LeftAnti => left.output.visible.clone(),
        _ => {
            let width = left.plan.schema().fields().len();
            left.output
                .visible
                .iter()
                .copied()
                .chain(right.output.visible.iter().map(|&slot| width + slot))
                .collect()
        }
    }
}

pub(super) fn private_keys(
    left: &RewrittenSubtree,
    right: &RewrittenSubtree,
    slots: &BTreeMap<Binding, usize>,
    null_equality: NullEquality,
) -> Result<Vec<(Expr, Expr)>> {
    if slots.keys().ne(right.output.representatives.keys()) {
        return internal_err!("join inputs carry different binding slots");
    }
    let keys = binding_keys(&left.plan, right, slots)?;
    if null_equality == NullEquality::NullEqualsNull {
        return Ok(keys);
    }
    let mut encoded = Vec::with_capacity(keys.len());
    for (lhs, rhs) in keys {
        if lhs.nullable(left.plan.schema())? || rhs.nullable(right.plan.schema())? {
            // A NULL binding and a real binding equal to the pad differ in the tag.
            let pad = lit(ScalarValue::new_default(
                &lhs.get_type(left.plan.schema())?,
            )?);
            encoded.push((lhs.clone().is_null(), rhs.clone().is_null()));
            encoded.push((if_null(lhs, pad.clone()), if_null(rhs, pad)));
        } else {
            encoded.push((lhs, rhs));
        }
    }
    Ok(encoded)
}

fn if_null(value: Expr, fallback: Expr) -> Expr {
    Expr::Case(Case::new(
        None,
        vec![(Box::new(value.clone().is_null()), Box::new(fallback))],
        Some(Box::new(value)),
    ))
}
