// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::sync::LazyLock;

use datafusion_common::float_semantics::has_float_leaf;
use datafusion_expr::expr::{Sort as SortExpr, WindowFunction};
use datafusion_expr::row_number::RowNumber;
use datafusion_expr::set_operation::normalize_set_key_udf;
use datafusion_expr::simplify::SimplifyContext;
use datafusion_expr::{
    DistinctOn, EmptyRelation, FetchType, Limit, SkipType, Sort, Volatility, Window,
    WindowFrame, WindowFunctionDefinition, WindowUDF,
};

use crate::simplify_expressions::ExprSimplifier;

use super::*;

pub(super) fn has_ordered(plan: &LogicalPlan) -> Result<bool> {
    plan.exists(|plan| {
        Ok(matches!(
            plan,
            LogicalPlan::Window(_)
                | LogicalPlan::Sort(_)
                | LogicalPlan::Limit(_)
                | LogicalPlan::Distinct(Distinct::On(_))
        ))
    })
}

// A zero fetch does not demand its input, including when it encloses a
// dependent operand whose observable evaluation could not otherwise move.
pub(in crate::top_down_decorrelation) fn prune_zero_fetches(
    plan: LogicalPlan,
) -> Result<LogicalPlan> {
    plan.transform_down_up_with_subqueries(
        |plan| {
            let empty = match &plan {
                LogicalPlan::Sort(sort) => sort.fetch == Some(0),
                LogicalPlan::Limit(limit) => {
                    matches!(slice_bounds(limit), Ok(Some((_, Some(0)))))
                }
                _ => false,
            };
            if empty {
                Ok(Transformed::yes(LogicalPlan::EmptyRelation(
                    EmptyRelation {
                        produce_one_row: false,
                        schema: Arc::clone(plan.schema()),
                    },
                )))
            } else {
                Ok(Transformed::no(plan))
            }
        },
        |plan| {
            let LogicalPlan::Join(mut join) = plan else {
                return Ok(Transformed::no(plan));
            };
            if let Some(subquery) = lateral_subquery(&join.right) {
                let mut input = subquery.subquery.as_ref();
                loop {
                    match input {
                        LogicalPlan::Projection(projection) => input = &projection.input,
                        LogicalPlan::SubqueryAlias(alias) => input = &alias.input,
                        LogicalPlan::EmptyRelation(empty) if !empty.produce_one_row => {
                            join.right =
                                Arc::new(LogicalPlan::EmptyRelation(EmptyRelation {
                                    produce_one_row: false,
                                    schema: Arc::clone(join.right.schema()),
                                }));
                            return Ok(Transformed::yes(LogicalPlan::Join(join)));
                        }
                        _ => break,
                    }
                }
            }
            Ok(Transformed::no(LogicalPlan::Join(join)))
        },
    )
    .data()
}

pub(super) fn finite_window(
    window: &Window,
    dependencies: bool,
    fully_demanded: bool,
) -> Result<bool> {
    let schema = window.input.schema();
    for expr in &window.window_expr {
        let Expr::WindowFunction(function) = unalias(expr) else {
            return Ok(false);
        };
        if function.fun.signature().volatility != Volatility::Immutable
            || matches!(&function.fun, WindowFunctionDefinition::WindowUDF(udf)
                if !fully_demanded && !udf.inner().is::<RowNumber>())
        {
            return Ok(false);
        }
        for operand in function
            .params
            .args
            .iter()
            .chain(&function.params.partition_by)
            .chain(function.params.order_by.iter().map(|sort| &sort.expr))
            .chain(function.params.filter.as_deref())
        {
            if !total(operand, schema, dependencies)? {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

pub(super) fn finite_distinct_on(
    distinct: &DistinctOn,
    dependencies: bool,
) -> Result<bool> {
    let schema = distinct.input.schema();
    for expr in distinct.on_expr.iter().chain(&distinct.select_expr) {
        if !total(expr, schema, dependencies)? {
            return Ok(false);
        }
    }
    finite_sort(
        distinct.sort_expr.as_deref().unwrap_or_default(),
        schema,
        dependencies,
    )
}

pub(super) fn independent_sort(exprs: &[SortExpr]) -> Result<bool> {
    for sort in exprs {
        if !independent_expression(&sort.expr)? {
            return Ok(false);
        }
    }
    Ok(true)
}

pub(super) fn finite_sort(
    exprs: &[SortExpr],
    schema: &DFSchema,
    dependencies: bool,
) -> Result<bool> {
    for sort in exprs {
        if !total(&sort.expr, schema, dependencies)? {
            return Ok(false);
        }
    }
    Ok(true)
}

pub(super) fn slice_bounds(limit: &Limit) -> Result<Option<(u64, Option<u64>)>> {
    let mut bounds = limit.clone();
    // SQL and the physical Limit evaluate bounds in an empty scope. Only fold
    // native constant expressions here. An unresolved parameter, capture or UDF
    // must keep the original planning and demand behavior.
    for expr in [&mut bounds.skip, &mut bounds.fetch].into_iter().flatten() {
        if !matches!(expr.as_ref(), Expr::Literal(..))
            && !expr.exists(|expr| {
                Ok(!matches!(
                    expr,
                    Expr::Literal(..)
                        | Expr::BinaryExpr(_)
                        | Expr::Negative(_)
                        | Expr::Cast(_)
                        | Expr::TryCast(_)
                ))
            })?
        {
            let simplifier = ExprSimplifier::new(SimplifyContext::default());
            if let Ok(value) = simplifier.simplify(expr.as_ref().clone()) {
                **expr = value;
            }
        }
    }
    let (SkipType::Literal(skip), FetchType::Literal(fetch)) =
        (bounds.get_skip_type()?, bounds.get_fetch_type()?)
    else {
        return Ok(None);
    };
    Ok(Some((skip as u64, fetch.map(|n| n as u64))))
}

fn partitions(input: &RewrittenSubtree) -> impl Iterator<Item = Expr> + '_ {
    input
        .output
        .representatives
        .values()
        .map(|&slot| column_at(input.plan.schema(), slot))
}

impl Frontier<'_> {
    fn bind_ordered(
        &self,
        expr: &Expr,
        operator: OperatorId,
        schema: &DFSchema,
        input: &RewrittenSubtree,
    ) -> Result<Expr> {
        expr.clone()
            .transform_up(|expr| match &expr {
                Expr::Column(column) => {
                    let slot = schema.index_of_column(column)?;
                    Ok(Transformed::yes(column_at(
                        input.plan.schema(),
                        input.output.visible[slot],
                    )))
                }
                Expr::OuterReferenceColumn(field, column) => {
                    let binding = self.binding(operator, field, column)?;
                    Ok(Transformed::yes(representative(input, binding)?))
                }
                _ => Ok(Transformed::no(expr)),
            })
            .data()
    }

    pub(super) fn window(
        &self,
        original: &LogicalPlan,
        window: &Window,
        operator: OperatorId,
        mut input: RewrittenSubtree,
    ) -> Result<RewrittenSubtree> {
        let schema = window.input.schema();
        let window_expr = window
            .window_expr
            .iter()
            .zip(window.schema.iter().skip(schema.fields().len()))
            .map(|(expr, (relation, field))| {
                let rebound = self.bind_ordered(expr, operator, schema, &input)?;
                let Expr::WindowFunction(function) = unalias(&rebound) else {
                    return internal_err!("missing admitted window function");
                };
                let mut function = function.as_ref().clone();
                function.params.partition_by.extend(partitions(&input));
                // WindowFrame bounds are scalars. Keeping the original ORDER BY
                // also preserves the peer groups used by RANGE and GROUPS.
                let expr = Expr::from(function);
                let (qualifier, name) = expr.qualified_name();
                if qualifier.as_ref() == relation && &name == field.name() {
                    Ok(expr)
                } else {
                    let metadata = (!field.metadata().is_empty())
                        .then(|| FieldMetadata::from(field.metadata().clone()));
                    Ok(expr.alias_qualified_with_metadata(
                        relation.cloned(),
                        field.name(),
                        metadata,
                    ))
                }
            })
            .collect::<Result<Vec<_>>>()?;
        let width = input.plan.schema().fields().len();
        let columns = input
            .output
            .visible
            .iter()
            .copied()
            .chain(width..width + window_expr.len());
        input.plan = Arc::new(LogicalPlan::Window(Window::try_new(
            window_expr,
            input.plan,
        )?));
        let visible = columns
            .map(|slot| column_at(input.plan.schema(), slot))
            .collect();
        project(original, visible, &input)
    }

    pub(super) fn distinct_on(
        &mut self,
        original: &LogicalPlan,
        distinct: &DistinctOn,
        operator: OperatorId,
        mut input: RewrittenSubtree,
    ) -> Result<RewrittenSubtree> {
        let schema = distinct.input.schema();
        let bind = |expr: &Expr| self.bind_ordered(expr, operator, schema, &input);
        let visible = distinct
            .select_expr
            .iter()
            .map(bind)
            .collect::<Result<Vec<_>>>()?;
        let on = distinct
            .on_expr
            .iter()
            .map(bind)
            .collect::<Result<Vec<_>>>()?;
        let order = bind_sorts(distinct.sort_expr.as_deref().unwrap_or_default(), bind)?;
        if input.output.representatives.is_empty() {
            let plan = LogicalPlan::Distinct(Distinct::On(DistinctOn::try_new(
                on,
                visible,
                distinct.sort_expr.as_ref().map(|_| order),
                input.plan,
            )?));
            return checked(original, plan, BTreeMap::new());
        }
        // DISTINCT ON uses grouping equality, which merges the two signed
        // zeros. Normalize only the partition keys so ORDER BY still sees the
        // original values.
        let keys = on
            .into_iter()
            .map(|expr| {
                if has_float_leaf(&expr.get_type(input.plan.schema())?) {
                    Ok(normalize_set_key_udf().call(vec![expr]))
                } else {
                    Ok(expr)
                }
            })
            .collect::<Result<Vec<_>>>()?;
        let partition = partitions(&input).chain(keys).collect();
        input.plan = self.rank_slice(input.plan, partition, order, 0, Some(1))?;
        project(original, visible, &input)
    }

    pub(super) fn sort(
        &mut self,
        original: &LogicalPlan,
        sort: &Sort,
        operator: OperatorId,
        mut input: RewrittenSubtree,
    ) -> Result<RewrittenSubtree> {
        let order = bind_sorts(&sort.expr, |expr| {
            self.bind_ordered(expr, operator, sort.input.schema(), &input)
        })?;
        let partition: Vec<_> = partitions(&input).collect();
        input.plan = match sort.fetch {
            Some(fetch) if !partition.is_empty() => {
                self.rank_slice(input.plan, partition, order, 0, Some(fetch as u64))?
            }
            _ => Arc::new(LogicalPlan::Sort(Sort {
                expr: order,
                input: input.plan,
                fetch: sort.fetch,
            })),
        };
        self.keep_ordered_output(original, input)
    }

    pub(super) fn slice(
        &mut self,
        original: &LogicalPlan,
        limit: &Limit,
        mut input: RewrittenSubtree,
    ) -> Result<RewrittenSubtree> {
        let partition: Vec<_> = partitions(&input).collect();
        if partition.is_empty() {
            input.plan = Arc::new(LogicalPlan::Limit(Limit {
                input: input.plan,
                ..limit.clone()
            }));
            return self.keep_ordered_output(original, input);
        }
        let (skip, fetch) = slice_bounds(limit)?
            .ok_or_else(|| internal_datafusion_err!("missing admitted slice bounds"))?;
        if skip != 0 || fetch.is_some() {
            let (plan, order) = self.take_ordering(input.plan)?;
            input.plan = self.rank_slice(plan, partition, order, skip, fetch)?;
        }
        self.keep_ordered_output(original, input)
    }

    fn keep_ordered_output(
        &self,
        original: &LogicalPlan,
        input: RewrittenSubtree,
    ) -> Result<RewrittenSubtree> {
        if input.plan.schema().fields().len()
            == input.output.visible.len() + input.output.representatives.len()
        {
            let output = OutputMap::checked(
                original.schema(),
                input.plan.schema(),
                input.output.visible,
                input.output.representatives,
            )?;
            return Ok(RewrittenSubtree { output, ..input });
        }
        let visible = input
            .output
            .visible
            .iter()
            .map(|&slot| column_at(input.plan.schema(), slot))
            .collect();
        project(original, visible, &input)
    }

    // A projection can hide an ORDER BY key before Limit sees the rows. Move the
    // sort into the rank expression and carry such keys only as far as the slice.
    #[cfg_attr(feature = "recursive_protection", recursive::recursive)]
    fn take_ordering(
        &mut self,
        plan: Arc<LogicalPlan>,
    ) -> Result<(Arc<LogicalPlan>, Vec<SortExpr>)> {
        match plan.as_ref() {
            LogicalPlan::Sort(Sort {
                expr,
                input,
                fetch: None,
            }) => Ok((Arc::clone(input), expr.clone())),
            LogicalPlan::Projection(projection) => {
                let (input, order) = self.take_ordering(Arc::clone(&projection.input))?;
                if order.is_empty() {
                    return Ok((plan, order));
                }
                let mut expressions = projection.expr.clone();
                let mut fields = projection
                    .schema
                    .iter()
                    .map(|(relation, field)| (relation.cloned(), Arc::clone(field)))
                    .collect::<Vec<_>>();
                let order = order
                    .into_iter()
                    .map(|sort| {
                        let name = self.name();
                        let order =
                            sort.with_expr(Expr::Column(Column::from_name(&name)));
                        let expression = sort.expr.alias(name);
                        fields.push(expression.to_field(input.schema())?);
                        expressions.push(expression);
                        Ok(order)
                    })
                    .collect::<Result<Vec<_>>>()?;
                let schema = Arc::new(DFSchema::new_with_metadata(
                    fields,
                    projection.schema.as_ref().metadata().clone(),
                )?);
                let projected = LogicalPlan::Projection(Projection::try_new_with_schema(
                    expressions,
                    input,
                    schema,
                )?);
                Ok((Arc::new(projected), order))
            }
            LogicalPlan::Filter(filter) => {
                let (input, order) = self.take_ordering(Arc::clone(&filter.input))?;
                if order.is_empty() {
                    return Ok((plan, order));
                }
                let filtered = LogicalPlan::Filter(Filter::try_new(
                    filter.predicate.clone(),
                    input,
                )?);
                Ok((Arc::new(filtered), order))
            }
            LogicalPlan::SubqueryAlias(alias) => {
                let (input, order) = self.take_ordering(Arc::clone(&alias.input))?;
                if order.is_empty() {
                    return Ok((plan, order));
                }
                let aliased = LogicalPlan::SubqueryAlias(SubqueryAlias::try_new(
                    Arc::clone(&input),
                    alias.alias.clone(),
                )?);
                let order = bind_sorts(&order, |expr| {
                    expr.clone()
                        .transform_up(|expr| match expr {
                            Expr::Column(column) => {
                                let slot = input.schema().index_of_column(&column)?;
                                Ok(Transformed::yes(column_at(aliased.schema(), slot)))
                            }
                            expr => Ok(Transformed::no(expr)),
                        })
                        .data()
                })?;
                Ok((Arc::new(aliased), order))
            }
            _ => Ok((plan, vec![])),
        }
    }

    fn rank_slice(
        &mut self,
        input: Arc<LogicalPlan>,
        partition: Vec<Expr>,
        order: Vec<SortExpr>,
        skip: u64,
        fetch: Option<u64>,
    ) -> Result<Arc<LogicalPlan>> {
        let (plan, rank) = self.number_rows(input, partition, order.clone())?;
        let rank = Expr::Column(rank);
        // Comparing to a saturated UInt64 bound preserves every representable
        // rank even when a native fetch and offset cannot be added.
        let lower = (skip != 0).then(|| rank.clone().gt(lit(skip)));
        let upper = fetch.map(|fetch| rank.lt_eq(lit(skip.saturating_add(fetch))));
        let plan = if let Some(predicate) = conjunction(lower.into_iter().chain(upper)) {
            LogicalPlan::Filter(Filter::try_new(predicate, Arc::new(plan))?)
        } else {
            plan
        };
        if order.is_empty() {
            return Ok(Arc::new(plan));
        }
        Ok(Arc::new(LogicalPlan::Sort(Sort {
            expr: order,
            input: Arc::new(plan),
            fetch: None,
        })))
    }

    pub(super) fn number_rows(
        &mut self,
        input: Arc<LogicalPlan>,
        partition_by: Vec<Expr>,
        order_by: Vec<SortExpr>,
    ) -> Result<(LogicalPlan, Column)> {
        static ROW_NUMBER: LazyLock<Arc<WindowUDF>> =
            LazyLock::new(|| Arc::new(WindowUDF::from(RowNumber::new())));
        let name = self.name();
        let mut function = WindowFunction::new(Arc::clone(&ROW_NUMBER), vec![]);
        function.params.partition_by = partition_by;
        function.params.window_frame =
            WindowFrame::new((!order_by.is_empty()).then_some(false));
        function.params.order_by = order_by;
        let numbered = LogicalPlan::Window(Window::try_new(
            vec![Expr::WindowFunction(Box::new(function)).alias(&name)],
            input,
        )?);
        Ok((numbered, Column::from_name(name)))
    }
}

fn bind_sorts(
    sorts: &[SortExpr],
    mut bind: impl FnMut(&Expr) -> Result<Expr>,
) -> Result<Vec<SortExpr>> {
    sorts
        .iter()
        .map(|sort| bind(&sort.expr).map(|expr| sort.with_expr(expr)))
        .collect()
}
