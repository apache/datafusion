// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use super::super::consumer::{Mark, RightRows};
use super::*;
use datafusion_expr::expr::Case;

struct DependentInputs {
    left: Arc<LogicalPlan>,
    right: RewrittenSubtree,
    slots: BTreeMap<Binding, usize>,
    materialized: Vec<MaterializedCteBuilder>,
}

impl DependentInputs {
    fn null_equality(&self) -> NullEquality {
        if self.materialized.is_empty() {
            NullEquality::NullEqualsNothing
        } else {
            NullEquality::NullEqualsNull
        }
    }
}

pub(super) fn with_materialized(
    mut plan: LogicalPlan,
    materialized: Vec<MaterializedCteBuilder>,
) -> Result<LogicalPlan> {
    for cte in materialized.into_iter().rev() {
        plan = cte.build(plan)?.into();
    }
    Ok(plan)
}

fn check_exists_output(input: &DFSchema, joined: &LogicalPlan) -> Result<()> {
    if !input.iter().eq(joined.schema().iter()) {
        return internal_err!("EXISTS changed its input schema");
    }
    Ok(())
}

fn add_asof_domain_keys(
    join: &AsOfJoin,
    dependency: &Dependency,
    left_output: &OutputMap,
    slots: &mut BTreeMap<Binding, usize>,
) -> Result<Vec<(Binding, usize)>> {
    let left = join.left.schema();
    let right = join.right.schema();
    let mut keys = vec![];
    for (lhs, rhs) in &join.on {
        let (Expr::Column(lhs), Expr::Column(rhs)) = (lhs, rhs) else {
            continue;
        };
        let left_slot = left.index_of_column(lhs)?;
        let right_slot = right.index_of_column(rhs)?;
        let ty = left.field(left_slot).data_type();
        if exact_type(ty) && ty == right.field(right_slot).data_type() {
            let binding = Binding {
                owner: dependency.owner,
                slot: BindingSlot::Value(left_slot),
            };
            slots.insert(binding, left_output.visible[left_slot]);
            keys.push((binding, right_slot));
        }
    }
    Ok(keys)
}

impl Frontier<'_> {
    fn binding_slots(
        &mut self,
        left: &RewrittenSubtree,
        id: usize,
    ) -> Result<BTreeMap<Binding, usize>> {
        if !self.processed.insert(id) {
            return internal_err!(
                "top-down decorrelation processed dependency {id} twice"
            );
        }
        let dependency = &self.index.dependencies[id];
        let mut slots = left.output.representatives.clone();
        for binding in dependency
            .accesses
            .values()
            .flatten()
            .map(|access| access.binding)
        {
            let BindingSlot::Value(slot) = binding.slot else {
                return internal_err!(
                    "an outer expression references a generated occurrence"
                );
            };
            let slot = left.output.visible.get(slot).ok_or_else(|| {
                internal_datafusion_err!(
                    "binding {binding:?} is absent from its input schema"
                )
            })?;
            slots.insert(binding, *slot);
        }
        Ok(slots)
    }

    fn dependent_inputs(
        &mut self,
        left: Arc<LogicalPlan>,
        id: usize,
        mut slots: BTreeMap<Binding, usize>,
    ) -> Result<DependentInputs> {
        let dependency = &self.index.dependencies[id];
        let incoming = InputEdge::Dependent(id);
        let unique_occurrence = self.join_applies.contains(&id);
        let left = if unique_occurrence {
            // Observable join operands and shared producers run per occurrence, even
            // when several occurrences carry the same tuple of free values.
            slots.insert(
                Binding {
                    owner: dependency.owner,
                    slot: BindingSlot::Occurrence(id),
                },
                left.schema().fields().len(),
            );
            self.number_rows(left, vec![], vec![])?.0
        } else {
            Arc::unwrap_or_clone(left)
        };
        let left = Arc::new(left);
        if slots.is_empty() {
            let right = self.rewrite(&dependency.right.plan, incoming, None)?;
            return Ok(DependentInputs {
                left,
                right,
                slots,
                materialized: Vec::new(),
            });
        }
        let left_cte =
            MaterializedCteBuilder::new(self.name(), Arc::unwrap_or_clone(left));
        let left_scan = Arc::new(LogicalPlan::from(left_cte.scan()));
        let keys = slots
            .values()
            .map(|&slot| column_at(left_scan.schema(), slot).alias(self.name()))
            .collect();
        let keys = Arc::new(LogicalPlan::Projection(Projection::try_new(
            keys,
            Arc::clone(&left_scan),
        )?));
        let representatives = slots.keys().copied().zip(0..).collect();
        let keys = if unique_occurrence {
            Arc::unwrap_or_clone(keys)
        } else {
            self.distinct_domain(keys, &representatives)?
        };
        let domain_cte = MaterializedCteBuilder::new(self.name(), keys);
        let domain_plan = Arc::new(LogicalPlan::from(domain_cte.scan()));
        let domain_output = OutputMap::checked(
            &DFSchema::empty(),
            domain_plan.schema(),
            Vec::new(),
            representatives,
        )?;
        let domain = Domain {
            scan: RewrittenSubtree {
                plan: domain_plan,
                output: domain_output,
            },
        };
        let right = self.rewrite(&dependency.right.plan, incoming, Some(&domain))?;
        Ok(DependentInputs {
            left: left_scan,
            right,
            slots,
            materialized: vec![left_cte, domain_cte],
        })
    }

    pub(super) fn exists(
        &mut self,
        left: RewrittenSubtree,
        id: usize,
    ) -> Result<RewrittenSubtree> {
        let input_schema = Arc::clone(left.plan.schema());
        let output = left.output.clone();
        let slots = self.binding_slots(&left, id)?;
        let Consumer::Exists { negated } = self.index.dependencies[id].consumer else {
            return internal_err!("missing EXISTS consumer");
        };
        if !negated
            && !slots.is_empty()
            && left.output.representatives.is_empty()
            && let Some(right) = self.linear_equality_right(id, &slots)?
        {
            let on = binding_keys(&left.plan, &right, &slots)?;
            let joined = consumer_join(
                left.plan,
                right.plan,
                JoinType::LeftSemi,
                on,
                None,
                NullEquality::NullEqualsNothing,
            )?;
            check_exists_output(&input_schema, &joined)?;
            return Ok(RewrittenSubtree {
                plan: Arc::new(joined),
                output,
            });
        }
        let inputs = self.dependent_inputs(left.plan, id, slots)?;
        let on = binding_keys(&inputs.left, &inputs.right, &inputs.slots)?;
        // A domain column identifies an outer binding even when its value is NULL.
        let null_equality = inputs.null_equality();
        let kind = if negated {
            JoinType::LeftAnti
        } else {
            JoinType::LeftSemi
        };
        let joined = consumer_join(
            inputs.left,
            inputs.right.plan,
            kind,
            on,
            None,
            null_equality,
        )?;
        let joined = with_materialized(joined, inputs.materialized)?;
        check_exists_output(&input_schema, &joined)?;
        Ok(RewrittenSubtree {
            plan: Arc::new(joined),
            output,
        })
    }

    pub(super) fn projected_consumer(
        &mut self,
        left: RewrittenSubtree,
        id: usize,
        outer_rows: Option<usize>,
    ) -> Result<(RewrittenSubtree, Expr)> {
        let slots = self.binding_slots(&left, id)?;
        if !slots.is_empty()
            && left.output.representatives.is_empty()
            && let Some(outer_rows) = outer_rows
            && let Some((grouped, empty)) =
                self.equality_scalar(id, &slots, outer_rows)?
        {
            let grouped = alias_right(grouped, self.name())?;
            let keys = binding_keys(&left.plan, &grouped, &slots)?;
            let width = left.plan.schema().fields().len();
            let payload = width + grouped.output.visible[0];
            let joined = consumer_join(
                left.plan,
                grouped.plan,
                JoinType::Left,
                keys,
                None,
                NullEquality::NullEqualsNothing,
            )?;
            let value = Expr::Case(Case::new(
                None,
                vec![(
                    // Regular equality can match only a non-NULL group key.
                    Box::new(Expr::IsNull(Box::new(column_at(joined.schema(), width)))),
                    Box::new(lit(empty)),
                )],
                Some(Box::new(column_at(joined.schema(), payload))),
            ));
            return Ok((
                RewrittenSubtree {
                    plan: Arc::new(joined),
                    output: left.output,
                },
                value,
            ));
        }
        let inputs = self.dependent_inputs(left.plan, id, slots)?;
        let dependency = &self.index.dependencies[id];
        let (plan, value) = match &dependency.consumer {
            Consumer::Exists { negated } => {
                let null_equality = inputs.null_equality();
                let right = alias_right(inputs.right, self.name())?;
                let on = binding_keys(&inputs.left, &right, &inputs.slots)?;
                let joined = consumer_join(
                    inputs.left,
                    right.plan,
                    JoinType::LeftMark,
                    on,
                    None,
                    null_equality,
                )?;
                let value =
                    column_at(joined.schema(), joined.schema().fields().len() - 1);
                let value = if *negated {
                    Expr::Not(Box::new(value))
                } else {
                    value
                };
                (with_materialized(joined, inputs.materialized)?, value)
            }
            Consumer::Single { at_most_one: true } => {
                debug_assert_eq!(dependency.demand.rows, RightRows::SecondRow);
                let null_equality = inputs.null_equality();
                let right = alias_right(inputs.right, self.name())?;
                let on = binding_keys(&inputs.left, &right, &inputs.slots)?;
                let value_slot = inputs.left.schema().fields().len()
                    + right.output.visible[dependency.demand.payload.start];
                let joined = consumer_join(
                    inputs.left,
                    right.plan,
                    JoinType::Left,
                    on,
                    None,
                    null_equality,
                )?;
                let value = column_at(joined.schema(), value_slot);
                (with_materialized(joined, inputs.materialized)?, value)
            }
            Consumer::Mark(mark) => {
                debug_assert_eq!(dependency.demand.rows, RightRows::DecisiveComparison);
                let right_slots = dependency.demand.payload.clone();
                self.mark(
                    inputs,
                    mark,
                    right_slots,
                    dependency.owner.operator,
                    &left.output,
                )?
            }
            _ => return internal_err!("missing admitted projected consumer"),
        };
        Ok((
            RewrittenSubtree {
                plan: Arc::new(plan),
                output: left.output,
            },
            value,
        ))
    }

    fn mark(
        &mut self,
        inputs: DependentInputs,
        mark: &Mark,
        right_slots: std::ops::Range<usize>,
        operator: OperatorId,
        left_output: &OutputMap,
    ) -> Result<(LogicalPlan, Expr)> {
        let null_equality = inputs.null_equality();
        let mut right = inputs.right;
        let mut projection = right
            .plan
            .schema()
            .iter()
            .map(|field| Expr::Column(Column::from(field)))
            .collect::<Vec<_>>();
        let mut renamed = false;
        // A name-only lookup during filter pushdown must not treat a needle
        // from the left input as the similarly named value from the right.
        for slot in right_slots.clone() {
            let slot = right.output.visible[slot];
            let name = right.plan.schema().field(slot).name();
            if inputs
                .left
                .schema()
                .fields()
                .iter()
                .any(|field| field.name() == name)
            {
                projection[slot] = projection[slot].clone().alias(self.name());
                renamed = true;
            }
        }
        if renamed {
            right.plan = Arc::new(LogicalPlan::Projection(Projection::try_new(
                projection, right.plan,
            )?));
        }
        let right_cte =
            MaterializedCteBuilder::new(self.name(), Arc::unwrap_or_clone(right.plan));
        let right_scan = Arc::new(LogicalPlan::from(right_cte.scan()));
        let first = alias_right(
            RewrittenSubtree {
                plan: Arc::clone(&right_scan),
                output: right.output.clone(),
            },
            self.name(),
        )?;
        let second = alias_right(
            RewrittenSubtree {
                plan: right_scan,
                output: right.output,
            },
            self.name(),
        )?;
        let mut left = RewrittenSubtree {
            plan: inputs.left,
            output: left_output.clone(),
        };

        let comparison = |this: &Self, right: &RewrittenSubtree| {
            let clauses = mark
                .left
                .iter()
                .zip(right_slots.clone())
                .map(|(arg, slot)| {
                    Ok(Expr::BinaryExpr(BinaryExpr::new(
                        Box::new(this.bind(arg, operator, &left)?),
                        mark.comparison,
                        Box::new(column_at(
                            right.plan.schema(),
                            right.output.visible[slot],
                        )),
                    )))
                })
                .collect::<Result<Vec<_>>>()?;
            conjunction(clauses)
                .ok_or_else(|| internal_datafusion_err!("missing comparison operands"))
        };
        // The binding key is matched null-safely. The separate SQL comparison
        // can be UNKNOWN, even when both inputs belong to the same binding.
        let (decisive, value) = mark.decisive(comparison(self, &first)?);
        let unknown = Expr::IsNull(Box::new(comparison(self, &second)?));
        let on = binding_keys(&left.plan, &first, &inputs.slots)?;
        let found = consumer_join(
            left.plan,
            first.plan,
            JoinType::LeftMark,
            on,
            Some(decisive),
            null_equality,
        )?;
        let found_column = column_at(found.schema(), found.schema().fields().len() - 1);
        left.plan = Arc::new(found);
        let on = binding_keys(&left.plan, &second, &inputs.slots)?;
        let marked = consumer_join(
            left.plan,
            second.plan,
            JoinType::LeftMark,
            on,
            Some(unknown),
            null_equality,
        )?;
        let unknown_column =
            column_at(marked.schema(), marked.schema().fields().len() - 1);
        let expression = Expr::Case(Case::new(
            None,
            vec![
                (Box::new(found_column), Box::new(lit(value))),
                (
                    Box::new(unknown_column),
                    Box::new(Expr::Literal(ScalarValue::Boolean(None), None)),
                ),
            ],
            Some(Box::new(lit(!value))),
        ));
        let mut materialized = inputs.materialized;
        materialized.push(right_cte);
        Ok((with_materialized(marked, materialized)?, expression))
    }

    pub(super) fn lateral(
        &mut self,
        original: &LogicalPlan,
        right_input: &LogicalPlan,
        left: RewrittenSubtree,
        id: usize,
    ) -> Result<RewrittenSubtree> {
        let mut slots = self.binding_slots(&left, id)?;
        let dependency = &self.index.dependencies[id];
        let mut keys = vec![];
        if let LogicalPlan::AsOfJoin(join) = original {
            match self.asof_input(original, join, &left, id)? {
                asof::AsOfInput::Direct(result) => return Ok(result),
                asof::AsOfInput::KeyedDomain => {
                    keys =
                        add_asof_domain_keys(join, dependency, &left.output, &mut slots)?;
                }
                asof::AsOfInput::Domain => {}
            }
        }
        let mut inputs = self.dependent_inputs(left.plan, id, slots)?;
        let mut predicates = vec![];
        for (binding, slot) in &keys {
            let right = &inputs.right;
            let key = column_at(right.plan.schema(), right.output.visible[*slot]);
            predicates.push(key.eq(representative(right, binding)?));
        }
        if let Some(predicate) = conjunction(predicates) {
            inputs.right.plan = Arc::new(LogicalPlan::Filter(Filter::try_new(
                predicate,
                inputs.right.plan,
            )?));
            // The original ASOF equality already identifies this part of the
            // domain and rejects NULL. Only other bindings need private keys.
            for (binding, _) in keys {
                inputs.slots.remove(&binding);
                inputs.right.output.representatives.remove(&binding);
            }
        }
        debug_assert_eq!(dependency.demand.rows, RightRows::All);
        let null_equality = inputs.null_equality();
        let right = if let LogicalPlan::SubqueryAlias(alias) = right_input {
            alias_right(inputs.right, alias.alias.clone())?
        } else {
            inputs.right
        };
        let left = RewrittenSubtree {
            plan: inputs.left,
            output: left.output,
        };
        let result = match original {
            LogicalPlan::AsOfJoin(join) => self.asof_join(
                original,
                join,
                self.index.dependencies[id].owner.operator,
                left,
                right,
                Some(&inputs.slots),
            )?,
            LogicalPlan::Join(join) => {
                let on = binding_keys(&left.plan, &right, &inputs.slots)?;
                let joined = consumer_join(
                    Arc::clone(&left.plan),
                    Arc::clone(&right.plan),
                    join.join_type,
                    on,
                    None,
                    null_equality,
                )?;
                self.join_output(original, join.join_type, &left, &right, joined)?
            }
            _ => return internal_err!("expected a lateral join"),
        };
        let plan =
            with_materialized(Arc::unwrap_or_clone(result.plan), inputs.materialized)?;
        checked(original, plan, result.output.representatives)
    }
}

fn alias_right(
    mut right: RewrittenSubtree,
    alias: impl Into<TableReference>,
) -> Result<RewrittenSubtree> {
    right.plan = Arc::new(LogicalPlan::SubqueryAlias(SubqueryAlias::try_new(
        right.plan, alias,
    )?));
    Ok(right)
}

fn consumer_join(
    left: Arc<LogicalPlan>,
    right: Arc<LogicalPlan>,
    kind: JoinType,
    on: Vec<(Expr, Expr)>,
    filter: Option<Expr>,
    null_equality: NullEquality,
) -> Result<LogicalPlan> {
    let filter = filter.or_else(|| on.is_empty().then(|| lit(true)));
    Join::try_new(
        left,
        right,
        on,
        filter,
        kind,
        JoinConstraint::On,
        null_equality,
        false,
    )
    .map(LogicalPlan::Join)
}
