// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use arrow::datatypes::{Field, FieldRef};
use std::sync::Arc;

use crate::planner::{ContextProvider, PlannerContext, SqlToRel};
use datafusion_common::tree_node::{
    Transformed, TransformedResult, TreeNode, TreeNodeRecursion, TreeNodeVisitor,
};

use datafusion_common::{
    Column, Constraints, DFSchema, HashMap, HashSet, Result, not_impl_err,
};
use datafusion_expr::expr::{Sort, SqlBindingAnnotations, WildcardOptions};

use datafusion_expr::select_expr::SelectExpr;
use datafusion_expr::{
    CreateMemoryTable, DdlStatement, Distinct, Expr, LogicalPlan, LogicalPlanBuilder,
    Projection,
};
use sqlparser::ast::{
    Expr as SQLExpr, ExprWithAliasAndOrderBy, LimitClause, ObjectName, Offset,
    OffsetRows, OrderBy, OrderByExpr, OrderByKind, PipeOperator, Query, SelectInto,
    SetExpr, SetOperator, SetQuantifier, TableAlias, Value,
};

impl<S: ContextProvider> SqlToRel<'_, S> {
    /// Generate a logical plan from an SQL query/subquery
    pub(crate) fn query_to_plan(
        &self,
        query: Query,
        outer_planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        // Each query has its own planner context, including CTEs that are visible within that query.
        // It also inherits the CTEs from the outer query by cloning the outer planner context.
        let mut query_plan_context = outer_planner_context.clone();
        query_plan_context.sql_bindings = Arc::default();
        query_plan_context.start_query_scope();
        query_plan_context.set_outer_from_schema(None);
        let planner_context = &mut query_plan_context;

        let Query {
            with,
            body,
            order_by,
            limit_clause,
            fetch,
            locks: _,
            for_clause: _,
            settings: _,
            format_clause: _,
            pipe_operators,
        } = query;

        if fetch.is_some() {
            return not_impl_err!("FETCH clause is not supported yet");
        }

        let materialized_ctes = match with {
            Some(with) => self.plan_with_clause(with, planner_context)?,
            None => vec![],
        };

        let set_expr = *body;
        let plan = match set_expr {
            SetExpr::Select(mut select) => {
                let select_into = select.into.take();
                let plan =
                    self.select_to_plan(*select, order_by.clone(), planner_context)?;
                let plan = self.limit(plan, limit_clause.clone(), planner_context)?;
                // Process the `SELECT INTO` after `LIMIT`.
                self.select_into(plan, select_into)
            }
            other => {
                // The functions called from `set_expr_to_plan()` need more than 128KB
                // stack in debug builds as investigated in:
                // https://github.com/apache/datafusion/pull/13310#discussion_r1836813902
                let plan = crate::stack::maybe_grow(|| {
                    self.set_expr_to_plan(other, planner_context)
                })?;
                let oby_exprs =
                    to_order_by_exprs(order_by, plan.schema().fields().len())?;
                let order_by_rex = self.order_by_to_sort_expr(
                    oby_exprs,
                    plan.schema(),
                    planner_context,
                    true,
                    None,
                )?;
                let plan = self.order_by(plan, order_by_rex)?;
                self.limit(plan, limit_clause, planner_context)
            }
        }?;

        let plan = self.pipe_operators(plan, pipe_operators, planner_context)?;
        let plan = attach_sql_bindings(plan, &mut planner_context.sql_bindings)?;
        if !materialized_ctes.is_empty() && matches!(plan, LogicalPlan::Ddl(_)) {
            return not_impl_err!("MATERIALIZED CTEs are not supported with SELECT INTO");
        }
        // A later CTE may read an earlier one, so the first CTE is the outermost.
        materialized_ctes
            .into_iter()
            .rev()
            .try_fold(plan, |plan, cte| cte.build(plan).map(LogicalPlan::from))
    }

    /// Apply pipe operators to a plan
    fn pipe_operators(
        &self,
        mut plan: LogicalPlan,
        pipe_operators: Vec<PipeOperator>,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        for pipe_operator in pipe_operators {
            plan = self.pipe_operator(plan, pipe_operator, planner_context)?;
        }
        Ok(plan)
    }

    /// Apply a pipe operator to a plan
    fn pipe_operator(
        &self,
        plan: LogicalPlan,
        pipe_operator: PipeOperator,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        match pipe_operator {
            PipeOperator::Where { expr } => {
                self.plan_selection(Some(expr), plan, planner_context)
            }
            PipeOperator::OrderBy { exprs } => {
                let sort_exprs = self.order_by_to_sort_expr(
                    exprs,
                    plan.schema(),
                    planner_context,
                    true,
                    None,
                )?;
                self.order_by(plan, sort_exprs)
            }
            PipeOperator::Limit { expr, offset } => self.limit(
                plan,
                Some(LimitClause::LimitOffset {
                    limit: Some(expr),
                    offset: offset.map(|offset| Offset {
                        value: offset,
                        rows: OffsetRows::None,
                    }),
                    limit_by: vec![],
                }),
                planner_context,
            ),
            PipeOperator::Select { exprs } => {
                let empty_from = matches!(plan, LogicalPlan::EmptyRelation(_));
                let select_exprs =
                    self.prepare_select_exprs(&plan, exprs, empty_from, planner_context)?;
                self.project(plan, select_exprs, None)
            }
            PipeOperator::Extend { exprs } => {
                let empty_from = matches!(plan, LogicalPlan::EmptyRelation(_));
                let extend_exprs =
                    self.prepare_select_exprs(&plan, exprs, empty_from, planner_context)?;
                let all_exprs = planner_context
                    .expand_wildcard(plan.schema(), &WildcardOptions::default())?
                    .into_iter()
                    .map(SelectExpr::Expression)
                    .chain(extend_exprs)
                    .collect();
                self.project(plan, all_exprs, None)
            }
            PipeOperator::As { alias } => self.apply_table_alias(
                plan,
                TableAlias {
                    name: alias,
                    // Apply to all fields
                    columns: vec![],
                    explicit: true,
                    at: None,
                },
            ),
            PipeOperator::Union {
                set_quantifier,
                queries,
            } => self.pipe_operator_set(
                plan,
                SetOperator::Union,
                set_quantifier,
                queries,
                planner_context,
            ),
            PipeOperator::Intersect {
                set_quantifier,
                queries,
            } => self.pipe_operator_set(
                plan,
                SetOperator::Intersect,
                set_quantifier,
                queries,
                planner_context,
            ),
            PipeOperator::Except {
                set_quantifier,
                queries,
            } => self.pipe_operator_set(
                plan,
                SetOperator::Except,
                set_quantifier,
                queries,
                planner_context,
            ),
            PipeOperator::Aggregate {
                full_table_exprs,
                group_by_expr,
            } => self.pipe_operator_aggregate(
                plan,
                full_table_exprs,
                group_by_expr,
                planner_context,
            ),
            PipeOperator::Join(join) => {
                self.parse_relation_join(plan, join, planner_context)
            }

            x => not_impl_err!("`{x}` pipe operator is not supported yet"),
        }
    }

    /// Handle Union/Intersect/Except pipe operators
    fn pipe_operator_set(
        &self,
        mut plan: LogicalPlan,
        set_operator: SetOperator,
        set_quantifier: SetQuantifier,
        queries: Vec<Query>,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        for query in queries {
            let right_plan = self.query_to_plan(query, planner_context)?;
            plan = self.set_operation_to_plan(
                set_operator,
                plan,
                right_plan,
                set_quantifier,
            )?;
        }

        Ok(plan)
    }

    /// Wrap a plan in a limit
    fn limit(
        &self,
        input: LogicalPlan,
        limit_clause: Option<LimitClause>,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        let Some(limit_clause) = limit_clause else {
            return Ok(input);
        };

        let empty_schema = DFSchema::empty();

        let (skip, fetch, limit_by_exprs) = match limit_clause {
            LimitClause::LimitOffset {
                limit,
                offset,
                limit_by,
            } => {
                let skip = offset
                    .map(|o| self.sql_to_expr(o.value, &empty_schema, planner_context))
                    .transpose()?;

                let fetch = limit
                    .map(|e| self.sql_to_expr(e, &empty_schema, planner_context))
                    .transpose()?;

                let limit_by_exprs = limit_by
                    .into_iter()
                    .map(|e| self.sql_to_expr(e, &empty_schema, planner_context))
                    .collect::<Result<Vec<_>>>()?;

                (skip, fetch, limit_by_exprs)
            }
            LimitClause::OffsetCommaLimit { offset, limit } => {
                let skip =
                    Some(self.sql_to_expr(offset, &empty_schema, planner_context)?);
                let fetch =
                    Some(self.sql_to_expr(limit, &empty_schema, planner_context)?);
                (skip, fetch, vec![])
            }
        };

        if !limit_by_exprs.is_empty() {
            return not_impl_err!("LIMIT BY clause is not supported yet");
        }

        if skip.is_none() && fetch.is_none() {
            return Ok(input);
        }

        LogicalPlanBuilder::from(input)
            .limit_by_expr(skip, fetch)?
            .build()
    }

    /// Wrap the logical in a sort
    pub(super) fn order_by(
        &self,
        plan: LogicalPlan,
        order_by: Vec<Sort>,
    ) -> Result<LogicalPlan> {
        if order_by.is_empty() {
            return Ok(plan);
        }

        if let LogicalPlan::Distinct(Distinct::On(ref distinct_on)) = plan {
            // In case of `DISTINCT ON` we must capture the sort expressions since during the plan
            // optimization we're effectively doing a `first_value` aggregation according to them.
            let distinct_on = distinct_on.clone().with_sort_expr(order_by)?;
            Ok(LogicalPlan::Distinct(Distinct::On(distinct_on)))
        } else {
            LogicalPlanBuilder::from(plan).sort(order_by)?.build()
        }
    }

    /// Handle AGGREGATE pipe operator
    fn pipe_operator_aggregate(
        &self,
        plan: LogicalPlan,
        full_table_exprs: Vec<ExprWithAliasAndOrderBy>,
        group_by_expr: Vec<ExprWithAliasAndOrderBy>,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        let plan_schema = plan.schema();
        let process_expr =
            |expr_with_alias_and_order_by: ExprWithAliasAndOrderBy,
             planner_context: &mut PlannerContext| {
                let expr_with_alias = expr_with_alias_and_order_by.expr;
                let sql_expr = expr_with_alias.expr;
                let alias = expr_with_alias.alias;

                let df_expr = self.sql_to_expr(sql_expr, plan_schema, planner_context)?;

                match alias {
                    Some(alias_ident) => df_expr.alias_if_changed(alias_ident.value),
                    None => Ok(df_expr),
                }
            };

        let aggr_exprs: Vec<Expr> = full_table_exprs
            .into_iter()
            .map(|e| process_expr(e, planner_context))
            .collect::<Result<Vec<_>>>()?;

        let group_by_exprs: Vec<Expr> = group_by_expr
            .into_iter()
            .map(|e| process_expr(e, planner_context))
            .collect::<Result<Vec<_>>>()?;

        LogicalPlanBuilder::from(plan)
            .aggregate(group_by_exprs, aggr_exprs)?
            .build()
    }

    /// Wrap the logical plan in a `SelectInto`
    fn select_into(
        &self,
        plan: LogicalPlan,
        select_into: Option<SelectInto>,
    ) -> Result<LogicalPlan> {
        match select_into {
            Some(into) => {
                let name = match into.targets.as_slice() {
                    [SQLExpr::Identifier(ident)] => ObjectName::from(vec![ident.clone()]),
                    [SQLExpr::CompoundIdentifier(idents)] => {
                        ObjectName::from(idents.clone())
                    }
                    _ => {
                        return not_impl_err!(
                            "SELECT INTO only supports a single table name target"
                        );
                    }
                };
                Ok(LogicalPlan::Ddl(DdlStatement::CreateMemoryTable(
                    CreateMemoryTable {
                        name: self.object_name_to_table_reference(name)?,
                        constraints: Constraints::default(),
                        input: Arc::new(plan),
                        if_not_exists: false,
                        or_replace: false,
                        temporary: false,
                        column_defaults: vec![],
                    },
                )))
            }
            _ => Ok(plan),
        }
    }
}

pub(crate) fn outer_ref_columns(plan: &LogicalPlan) -> Result<Vec<Expr>> {
    Ok(free_references(plan)?.map(|(_, expr)| expr).collect())
}

// A nested use can be the only reason a LATERAL needs its own scope.
// Count only references that cross the query boundary. The binding and
// its use can appear in either order, e.g. in ORDER BY above a projection.
pub(crate) fn free_references(
    plan: &LogicalPlan,
) -> Result<impl Iterator<Item = (usize, Expr)>> {
    #[derive(Default)]
    struct References {
        depth: usize,
        levels: HashMap<*const Field, usize>,
        uses: Vec<(usize, FieldRef, Column)>,
    }

    impl<'n> TreeNodeVisitor<'n> for References {
        type Node = LogicalPlan;

        fn f_down(&mut self, plan: &'n LogicalPlan) -> Result<TreeNodeRecursion> {
            if matches!(plan, LogicalPlan::Subquery(_)) {
                self.depth += 1;
            }
            if let LogicalPlan::Projection(projection) = plan
                && let Some(bindings) = projection.sql_bindings()
            {
                for reference in &bindings.references {
                    self.levels
                        .insert(Arc::as_ptr(&reference.reference), reference.levels_out);
                }
                for aggregate in &bindings.aggregates {
                    if let Some(field) = &aggregate.capture {
                        self.levels.insert(Arc::as_ptr(field), aggregate.levels_out);
                    }
                }
            }
            plan.apply_expressions(|expr| {
                expr.apply(|expr| {
                    if let Expr::OuterReferenceColumn(field, column) = expr {
                        self.uses
                            .push((self.depth, Arc::clone(field), column.clone()));
                    }
                    Ok(TreeNodeRecursion::Continue)
                })
            })
        }

        fn f_up(&mut self, plan: &'n LogicalPlan) -> Result<TreeNodeRecursion> {
            if matches!(plan, LogicalPlan::Subquery(_)) {
                self.depth -= 1;
            }
            Ok(TreeNodeRecursion::Continue)
        }
    }

    let mut refs = References::default();
    plan.visit_with_subqueries(&mut refs)?;
    let mut seen = HashSet::new();
    Ok(refs
        .uses
        .into_iter()
        .filter_map(move |(depth, field, column)| {
            let level = refs.levels.get(&Arc::as_ptr(&field)).copied().unwrap_or(1);
            if level <= depth || !seen.insert((level - depth, column.clone())) {
                return None;
            }
            Some((level - depth, Expr::OuterReferenceColumn(field, column)))
        }))
}

// Binding annotations live on a projection so Arrow schemas and plan codecs
// keep their upstream representation.
pub(crate) fn attach_sql_bindings(
    plan: LogicalPlan,
    pending: &mut Arc<SqlBindingAnnotations>,
) -> Result<LogicalPlan> {
    if pending.is_empty() {
        return Ok(plan);
    }
    let mut pending = Some(Arc::unwrap_or_clone(std::mem::take(pending)));
    let plan = plan
        .transform_down(|node| {
            if let LogicalPlan::Projection(mut projection) = node {
                if projection.sql_bindings().is_none() {
                    projection.set_sql_bindings(
                        pending.take().expect("attachment is visited once"),
                    );
                    return Ok(Transformed::new(
                        LogicalPlan::Projection(projection),
                        true,
                        TreeNodeRecursion::Stop,
                    ));
                }
                return Ok(Transformed::no(LogicalPlan::Projection(projection)));
            }
            Ok(Transformed::no(node))
        })
        .data()?;
    if let Some(pending) = pending {
        // VALUES can bind outer variables without introducing a projection.
        let schema = Arc::clone(plan.schema());
        let mut projection = Projection::new_from_schema(Arc::new(plan), schema);
        projection.set_sql_bindings(pending);
        return Ok(LogicalPlan::Projection(projection));
    }
    Ok(plan)
}

/// Returns the order by expressions from the query.
fn to_order_by_exprs(
    order_by: Option<OrderBy>,
    order_by_all_column_count: usize,
) -> Result<Vec<OrderByExpr>> {
    let Some(OrderBy { kind, interpolate }) = order_by else {
        return Ok(vec![]);
    };
    if let Some(_interpolate) = interpolate {
        return not_impl_err!("ORDER BY INTERPOLATE is not supported");
    }
    match kind {
        OrderByKind::All(options) => Ok((1..=order_by_all_column_count)
            .map(|position| OrderByExpr {
                expr: SQLExpr::value(Value::Number(position.to_string(), false)),
                options: options.clone(),
                with_fill: None,
            })
            .collect()),
        OrderByKind::Expressions(order_by_exprs) => Ok(order_by_exprs),
    }
}

/// Returns the order by expressions from the query with the select expressions.
pub(crate) fn to_order_by_exprs_with_select(
    order_by: Option<OrderBy>,
    select_exprs: Option<&Vec<Expr>>,
) -> Result<Vec<OrderByExpr>> {
    let Some(select_exprs) = select_exprs else {
        return to_order_by_exprs(order_by, 0);
    };
    to_order_by_exprs(order_by, select_exprs.len())
}
