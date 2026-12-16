// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use datafusion_common::arrow::datatypes::Schema;
use datafusion_expr::logical_plan::{
    MaterializedCte, MaterializedCteScan, RecursiveQuery, TableScan, TableScanBuilder,
    renumber_materialized_ctes,
};

use super::*;

pub(super) fn has_shared_input(plan: &LogicalPlan) -> Result<bool> {
    plan.exists(|node| {
        Ok(matches!(
            node,
            LogicalPlan::MaterializedCte(_) | LogicalPlan::RecursiveQuery(_)
        ))
    })
}

pub(in crate::top_down_decorrelation) fn observable_cte(
    cte: &MaterializedCte,
) -> Result<bool> {
    let mut volatile = false;
    cte.body().apply_with_subqueries(|node| {
        node.apply_expressions(|expr| {
            volatile = expr.is_volatile();
            Ok(if volatile {
                TreeNodeRecursion::Stop
            } else {
                TreeNodeRecursion::Continue
            })
        })
    })?;
    Ok(volatile && !cte.scans()?.is_empty())
}

pub(in crate::top_down_decorrelation) fn inline_correlated_ctes(
    plan: LogicalPlan,
) -> Result<LogicalPlan> {
    plan.transform_down_with_subqueries(|node| {
        let LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(cte)) = &node else {
            return Ok(Transformed::no(node));
        };
        if cte.body().all_out_ref_exprs().is_empty() {
            return Ok(Transformed::no(node));
        }
        if observable_cte(cte)? {
            return unsupported_cte();
        }
        let continuation = cte
            .continuation()
            .as_ref()
            .clone()
            .transform_up_with_subqueries(|reader| {
                let LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(scan)) =
                    &reader
                else {
                    return Ok(Transformed::no(reader));
                };
                if scan.id() != cte.id() {
                    return Ok(Transformed::no(reader));
                }
                let body = renumber_materialized_ctes(cte.body())?
                    .map(Arc::new)
                    .unwrap_or_else(|| Arc::clone(cte.body()));
                let replacement =
                    if scan.projection().is_none() && body.schema() == scan.schema() {
                        Arc::unwrap_or_clone(body)
                    } else {
                        let columns = match scan.projection() {
                            Some(projection) => projection.to_vec(),
                            None => (0..scan.schema().fields().len()).collect(),
                        };
                        let expressions = columns
                            .into_iter()
                            .map(|slot| column_at(body.schema(), slot))
                            .collect();
                        LogicalPlan::Projection(Projection::try_new_with_schema(
                            expressions,
                            body,
                            Arc::clone(scan.schema()),
                        )?)
                    };
                Ok(Transformed::yes(replacement))
            })?
            .data;
        Ok(Transformed::yes(continuation))
    })
    .data()
}

pub(super) fn unsupported_cte<T>() -> Result<T> {
    datafusion_common::not_impl_err!(
        "No occurrence-preserving plan for this correlated MATERIALIZED CTE"
    )
}

#[cfg_attr(feature = "recursive_protection", recursive::recursive)]
pub(super) fn volatile_join_operand(plan: &LogicalPlan) -> Result<bool> {
    if let LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(cte)) = plan {
        return volatile_join_operand(cte.continuation());
    }
    if volatile_join_evaluation(plan)? {
        return Ok(true);
    }
    for input in plan.inputs() {
        if volatile_join_operand(input)? {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(super) fn supports_volatile_cte_body(mut plan: &LogicalPlan) -> bool {
    loop {
        match plan {
            LogicalPlan::Projection(p) => plan = &p.input,
            LogicalPlan::Filter(f) => plan = &f.input,
            LogicalPlan::SubqueryAlias(a) => plan = &a.input,
            LogicalPlan::EmptyRelation(_) | LogicalPlan::Values(_) => return true,
            _ => return false,
        }
    }
}

#[cfg_attr(feature = "recursive_protection", recursive::recursive)]
pub(super) fn demands_cte(plan: &LogicalPlan, id: MaterializedCteId) -> bool {
    // One complete read suffices. The body is shared with the other readers
    // of that lexical occurrence, even if their local inputs are narrower.
    match plan {
        LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(scan)) => scan.id() == id,
        LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(cte)) => {
            demands_cte(cte.continuation(), id)
        }
        LogicalPlan::Projection(p) => demands_cte(&p.input, id),
        LogicalPlan::SubqueryAlias(a) => demands_cte(&a.input, id),
        LogicalPlan::Sort(s) if s.fetch.is_none() => demands_cte(&s.input, id),
        LogicalPlan::Join(join)
            if join.join_type == JoinType::Inner
                && join.on.is_empty()
                && join.filter.is_none() =>
        {
            let left = demands_cte(&join.left, id);
            if let Some(right) = lateral_subquery(&join.right) {
                left || (join.left.min_rows() > 0 && demands_cte(&right.subquery, id))
            } else {
                let right = demands_cte(&join.right, id);
                match (left, right) {
                    (true, true) => true,
                    (true, false) => join.right.min_rows() > 0,
                    (false, true) => join.left.min_rows() > 0,
                    (false, false) => false,
                }
            }
        }
        _ => false,
    }
}

pub(super) fn working_table(query: &RecursiveQuery) -> Result<Option<&TableScan>> {
    let mut work_tables = Vec::new();
    let mut nested = false;
    query.recursive_term.apply(|node| match node {
        LogicalPlan::RecursiveQuery(_) => {
            nested = true;
            Ok(TreeNodeRecursion::Stop)
        }
        LogicalPlan::TableScan(scan) if scan.source.cte_work_table_name().is_some() => {
            work_tables.push(scan);
            Ok(TreeNodeRecursion::Continue)
        }
        _ => Ok(TreeNodeRecursion::Continue),
    })?;
    Ok(match work_tables.as_slice() {
        [scan]
            if !nested
                && scan.source.cte_work_table_name() == Some(query.name.as_str())
                && scan.projection.is_none()
                && scan.filters.is_empty()
                && scan.fetch.is_none()
                && scan.skip.is_none() =>
        {
            Some(*scan)
        }
        _ => None,
    })
}

pub(super) fn iteration_projection(
    expr: &Expr,
    mut input: &LogicalPlan,
    outer: bool,
) -> Result<bool> {
    // A projection over the aggregate sees exactly its demanded groups for the
    // current frontier, including the empty group of each still-active binding.
    let schema = input.schema();
    while let LogicalPlan::Filter(filter) = input {
        input = &filter.input;
    }
    if matches!(input, LogicalPlan::Aggregate(_))
        && let Expr::ScalarFunction(function) = unalias(expr)
        && function.func.signature().volatility == datafusion_expr::Volatility::Immutable
    {
        for argument in &function.args {
            if !total(argument, schema, outer)? {
                return Ok(false);
            }
        }
        return Ok(true);
    }
    Ok(false)
}

pub(super) struct SharedInput {
    scan: MaterializedCteScan,
    output: OutputMap,
    domain: Option<Arc<LogicalPlan>>,
}

impl SharedInput {
    pub(super) fn narrowed_domain<'a>(
        &self,
        domain: Option<&'a Domain>,
    ) -> Option<&'a Domain> {
        domain.filter(|domain| {
            self.domain
                .as_ref()
                .is_none_or(|owner| !Arc::ptr_eq(owner, &domain.scan.plan))
        })
    }

    fn new(
        builder: &MaterializedCteBuilder,
        output: OutputMap,
        domain: Option<&Domain>,
    ) -> Self {
        Self {
            scan: builder.scan(),
            output,
            domain: domain.map(|domain| Arc::clone(&domain.scan.plan)),
        }
    }

    pub(super) fn read(
        &self,
        original: &LogicalPlan,
        projection: Option<&[usize]>,
    ) -> Result<RewrittenSubtree> {
        let indices = match projection {
            Some(projection) => projection
                .iter()
                .map(|&slot| {
                    self.output.visible.get(slot).copied().ok_or_else(|| {
                        internal_datafusion_err!(
                            "column {slot} is absent from the shared input"
                        )
                    })
                })
                .collect::<Result<Vec<_>>>()?,
            None => self.output.visible.clone(),
        };
        let width = indices.len();
        let indices = indices
            .into_iter()
            .chain(self.output.representatives.values().copied())
            .collect::<Vec<_>>();
        let plan = self.scan.with_projection(&indices)?.into();
        checked(
            original,
            plan,
            self.output
                .representatives
                .keys()
                .copied()
                .zip(width..)
                .collect(),
        )
    }
}

impl Frontier<'_> {
    pub(super) fn distinct_domain(
        &mut self,
        input: Arc<LogicalPlan>,
        representatives: &BTreeMap<Binding, usize>,
    ) -> Result<LogicalPlan> {
        let partition = identity_slots(representatives)
            .map(|(_, &slot)| column_at(input.schema(), slot))
            .collect::<Vec<_>>();
        if partition.len() == representatives.len() {
            return Ok(LogicalPlan::Distinct(Distinct::All(input)));
        }
        // GROUP BY can normalize a captured float. Keep the payload from an
        // actual row, even when the identity is sufficient for deduplication.
        let schema = Arc::clone(input.schema());
        let (numbered, rank) = self.number_rows(input, partition, vec![])?;
        let first = LogicalPlan::Filter(Filter::try_new(
            Expr::Column(rank).eq(lit(1u64)),
            Arc::new(numbered),
        )?);
        let columns = (0..schema.fields().len())
            .map(|slot| column_at(&schema, slot))
            .collect();
        Ok(LogicalPlan::Projection(Projection::try_new_with_schema(
            columns,
            Arc::new(first),
            schema,
        )?))
    }

    pub(super) fn materialized_cte(
        &mut self,
        original: &LogicalPlan,
        cte: &MaterializedCte,
        operator: OperatorId,
        domain: Option<&Domain>,
    ) -> Result<RewrittenSubtree> {
        let body = self.rewrite(cte.body(), InputEdge::CteBody(operator), domain)?;
        // A retained subquery still refers to the original producer. Without
        // extra binding columns all its scans can keep their lexical identity.
        if domain.is_none() {
            let continuation = self.rewrite(
                cte.continuation(),
                InputEdge::CteContinuation(operator),
                None,
            )?;
            let plan = original.with_new_exprs(
                vec![],
                vec![
                    Arc::unwrap_or_clone(body.plan),
                    Arc::unwrap_or_clone(continuation.plan),
                ],
            )?;
            return checked(original, plan, continuation.output.representatives);
        }
        let builder =
            MaterializedCteBuilder::new(cte.name(), Arc::unwrap_or_clone(body.plan));
        let previous = self
            .ctes
            .insert(cte.id(), SharedInput::new(&builder, body.output, domain));
        let continuation = self.rewrite(
            cte.continuation(),
            InputEdge::CteContinuation(operator),
            domain,
        )?;
        self.ctes.remove(&cte.id());
        if let Some(previous) = previous {
            self.ctes.insert(cte.id(), previous);
        }
        checked(
            original,
            builder
                .build(Arc::unwrap_or_clone(continuation.plan))?
                .into(),
            continuation.output.representatives,
        )
    }

    pub(super) fn match_shared_read(
        &mut self,
        original: &LogicalPlan,
        mut read: RewrittenSubtree,
        domain: Option<&Domain>,
    ) -> Result<RewrittenSubtree> {
        let visible = read
            .output
            .visible
            .iter()
            .map(|&slot| column_at(read.plan.schema(), slot))
            .collect::<Vec<_>>();
        let mut fields = original
            .schema()
            .iter()
            .map(|(qualifier, field)| (qualifier.cloned(), Arc::clone(field)))
            .collect::<Vec<_>>();
        let mut expressions = visible.clone();
        for &slot in read.output.representatives.values() {
            let name = self.name();
            let field = read
                .plan
                .schema()
                .field(slot)
                .as_ref()
                .clone()
                .with_name(&name);
            fields.push((None, Arc::new(field)));
            expressions.push(column_at(read.plan.schema(), slot).alias(name));
        }
        let schema = Arc::new(DFSchema::new_with_metadata(
            fields,
            original.schema().as_ref().metadata().clone(),
        )?);
        read.plan = Arc::new(LogicalPlan::Projection(Projection::try_new_with_schema(
            expressions,
            read.plan,
            schema,
        )?));
        let Some(domain) = domain else {
            return Ok(read);
        };
        let keys = binding_keys(&read.plan, &domain.scan, &read.output.representatives)?;
        let width = read.plan.schema().fields().len();
        let joined = Join::try_new(
            read.plan,
            Arc::clone(&domain.scan.plan),
            keys,
            None,
            JoinType::Inner,
            JoinConstraint::On,
            NullEquality::NullEqualsNull,
            false,
        )?;
        let input = RewrittenSubtree {
            plan: Arc::new(LogicalPlan::Join(joined)),
            output: OutputMap {
                visible: read.output.visible,
                representatives: domain
                    .scan
                    .output
                    .representatives
                    .iter()
                    .map(|(&binding, &slot)| (binding, width + slot))
                    .collect(),
            },
        };
        project(original, visible, &input)
    }

    pub(super) fn recursive(
        &mut self,
        original: &LogicalPlan,
        query: &RecursiveQuery,
        operator: OperatorId,
        domain: Option<&Domain>,
    ) -> Result<RewrittenSubtree> {
        let seed =
            self.rewrite(&query.static_term, InputEdge::Child(operator, 0), domain)?;
        let edge = InputEdge::Child(operator, 1);
        let step = if domain.is_some() {
            self.recursive_step(query, edge, &seed)?
        } else {
            self.rewrite(&query.recursive_term, edge, None)?
        };
        checked(
            original,
            LogicalPlan::RecursiveQuery(RecursiveQuery::try_new(
                query.name.clone(),
                seed.plan,
                step.plan,
                query.is_distinct,
            )?),
            seed.output.representatives,
        )
    }

    fn recursive_step(
        &mut self,
        query: &RecursiveQuery,
        edge: InputEdge,
        seed: &RewrittenSubtree,
    ) -> Result<RewrittenSubtree> {
        let working = working_table(query)?.ok_or_else(|| {
            internal_datafusion_err!("missing admitted recursive working table")
        })?;
        let root = self.operators[&edge];
        let end = self.index.operators[root.0].end;
        let read = (root.0..end.0)
            .find(|&id| self.index.operators[id].work_table_read)
            .map(OperatorId)
            .ok_or_else(|| {
                internal_datafusion_err!("missing recursive working-table occurrence")
            })?;

        let mut fields = working.source.schema().fields().to_vec();
        fields.extend(seed.output.representatives.values().map(|&slot| {
            Arc::new(
                seed.plan
                    .schema()
                    .field(slot)
                    .as_ref()
                    .clone()
                    .with_name(self.name())
                    .with_nullable(true),
            )
        }));
        let source = working
            .source
            .with_cte_work_table_schema(Arc::new(Schema::new_with_metadata(
                fields,
                working.source.schema().metadata().clone(),
            )))
            .ok_or_else(|| {
                internal_datafusion_err!("cannot widen the recursive working table")
            })?;
        let table = TableScanBuilder::new(working.table_name.clone(), source).build()?;
        let width = working.projected_schema.fields().len();
        let output = OutputMap::checked(
            &working.projected_schema,
            &table.projected_schema,
            (0..width).collect(),
            seed.output
                .representatives
                .keys()
                .copied()
                .zip(width..)
                .collect(),
        )?;

        // The executor assigns one native working-table scan. The two CTE reads
        // must observe the same delta and the buffer must reset each iteration.
        let working =
            MaterializedCteBuilder::new(self.name(), LogicalPlan::TableScan(table));
        let scan: LogicalPlan = working.scan().into();
        let keys = output
            .representatives
            .values()
            .map(|&slot| column_at(scan.schema(), slot).alias(self.name()))
            .collect();
        let keys = Arc::new(LogicalPlan::Projection(Projection::try_new(
            keys,
            Arc::new(scan),
        )?));
        let active_slots = output.representatives.keys().copied().zip(0..).collect();
        let distinct = self.distinct_domain(keys, &active_slots)?;
        let active = MaterializedCteBuilder::new(self.name(), distinct);
        let scan = Arc::new(LogicalPlan::from(active.scan()));
        let active_domain = Domain {
            scan: RewrittenSubtree {
                output: OutputMap::checked(
                    &DFSchema::empty(),
                    scan.schema(),
                    vec![],
                    active_slots,
                )?,
                plan: scan,
            },
        };
        self.work_tables.insert(
            read,
            SharedInput::new(&working, output, Some(&active_domain)),
        );
        let step = self.rewrite(&query.recursive_term, edge, Some(&active_domain))?;
        self.work_tables.remove(&read);
        let plan = consumers::with_materialized(
            Arc::unwrap_or_clone(step.plan),
            vec![working, active],
        )?;
        checked(&query.recursive_term, plan, step.output.representatives)
    }
}
