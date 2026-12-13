// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::sync::Arc;

use crate::planner::{ContextProvider, PlannerContext, SqlToRel};

use arrow::datatypes::DataType;
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{
    DFSchema, Diagnostic, ExprSchema, Result, Span, Spans, TableReference, not_impl_err,
    plan_err,
};
use datafusion_expr::builder::subquery_alias;
use datafusion_expr::planner::{
    PlannedRelation, RelationPlannerContext, RelationPlanning,
};
use datafusion_expr::table_function_expansion::{
    TableFunctionExpansion, TableFunctionKind,
};
use datafusion_expr::{
    Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder, expr::Unnest,
};
use datafusion_expr::{Subquery, SubqueryAlias};
use sqlparser::ast::{FunctionArg, FunctionArgExpr, Spanned, TableFactor};

mod join;

struct SqlToRelRelationContext<'a, 'b, S: ContextProvider> {
    planner: &'a SqlToRel<'b, S>,
    planner_context: &'a mut PlannerContext,
}

/// Look up a CTE using the same string key as DataFusion's built-in relation
/// planning.
fn get_cte_for_table_reference<'a>(
    planner_context: &'a PlannerContext,
    name: &TableReference,
) -> Option<&'a LogicalPlan> {
    planner_context.get_cte(&name.to_string())
}

// Implement RelationPlannerContext
impl<S: ContextProvider> RelationPlannerContext for SqlToRelRelationContext<'_, '_, S> {
    fn context_provider(&self) -> &dyn ContextProvider {
        self.planner.context_provider
    }

    fn plan(&mut self, relation: TableFactor) -> Result<LogicalPlan> {
        self.planner.create_relation(relation, self.planner_context)
    }

    fn get_cte(&self, name: &TableReference) -> Option<&LogicalPlan> {
        get_cte_for_table_reference(self.planner_context, name)
    }

    fn sql_to_expr(
        &mut self,
        expr: sqlparser::ast::Expr,
        schema: &DFSchema,
    ) -> Result<Expr> {
        self.planner.sql_to_expr(expr, schema, self.planner_context)
    }

    fn sql_expr_to_logical_expr(
        &mut self,
        expr: sqlparser::ast::Expr,
        schema: &DFSchema,
    ) -> Result<Expr> {
        self.planner
            .sql_expr_to_logical_expr(expr, schema, self.planner_context)
    }

    fn normalize_ident(&self, ident: sqlparser::ast::Ident) -> String {
        self.planner.ident_normalizer.normalize(ident)
    }

    fn object_name_to_table_reference(
        &self,
        name: sqlparser::ast::ObjectName,
    ) -> Result<TableReference> {
        self.planner.object_name_to_table_reference(name)
    }
}

impl<S: ContextProvider> SqlToRel<'_, S> {
    /// Create a `LogicalPlan` that scans the named relation.
    ///
    /// First tries any registered extension planners. If no extension handles
    /// the relation, falls back to the default planner.
    fn create_relation(
        &self,
        relation: TableFactor,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        let planned_relation =
            match self.create_extension_relation(relation, planner_context)? {
                RelationPlanning::Planned(planned) => planned,
                RelationPlanning::Original(original) => {
                    Box::new(self.create_default_relation(*original, planner_context)?)
                }
            };

        let optimized_plan = optimize_subquery_sort(
            planned_relation.plan,
            self.context_provider
                .options()
                .sql_parser
                .enable_subquery_sort_elimination,
        )?
        .data;
        if let Some(alias) = planned_relation.alias {
            self.apply_table_alias(optimized_plan, alias)
        } else {
            Ok(optimized_plan)
        }
    }

    fn create_extension_relation(
        &self,
        relation: TableFactor,
        planner_context: &mut PlannerContext,
    ) -> Result<RelationPlanning> {
        let planners = self.context_provider.get_relation_planners();
        if planners.is_empty() {
            return Ok(RelationPlanning::Original(Box::new(relation)));
        }

        let mut current_relation = relation;
        for planner in planners.iter() {
            let mut context = SqlToRelRelationContext {
                planner: self,
                planner_context,
            };

            match planner.plan_relation(current_relation, &mut context)? {
                RelationPlanning::Planned(planned) => {
                    return Ok(RelationPlanning::Planned(planned));
                }
                RelationPlanning::Original(original) => {
                    current_relation = *original;
                }
            }
        }

        Ok(RelationPlanning::Original(Box::new(current_relation)))
    }

    fn create_default_relation(
        &self,
        relation: TableFactor,
        planner_context: &mut PlannerContext,
    ) -> Result<PlannedRelation> {
        let relation_span = relation.span();
        let expand = self
            .context_provider
            .options()
            .optimizer
            .enable_top_down_decorrelation;
        let (plan, alias) = match relation {
            TableFactor::Table {
                name,
                alias,
                args,
                with_ordinality,
                ..
            } => {
                if let Some(func_args) = args {
                    // Ordinary calls prefer the exact spelling. A custom planner
                    // may resolve calls without advertising a function registry.
                    let tbl_func_name = if let [part] = name.0.as_slice()
                        && let Some(ident) = part.as_ident()
                    {
                        let normalized = self.ident_normalizer.normalize(ident.clone());
                        if normalized != ident.value
                            && (self.context_provider.has_table_function(&ident.value)
                                || !self.context_provider.has_table_function(&normalized))
                        {
                            ident.value.clone()
                        } else {
                            normalized
                        }
                    } else {
                        self.object_name_to_table_reference(name)?
                            .table()
                            .to_owned()
                    };
                    let args = func_args
                        .args
                        .into_iter()
                        .map(|arg| {
                            if let FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) = arg
                            {
                                self.sql_expr_to_logical_expr(
                                    expr,
                                    &DFSchema::empty(),
                                    planner_context,
                                )
                            } else {
                                plan_err!("Unsupported function argument type: {}", arg)
                            }
                        })
                        .collect::<Result<Vec<_>>>()?;
                    if expand
                        && let Some(plan) =
                            self.context_provider.plan_table_function_expansion(
                                &tbl_func_name,
                                args.clone(),
                                with_ordinality,
                            )?
                    {
                        return Ok(PlannedRelation::new(plan, alias));
                    }
                    let provider = self
                        .context_provider
                        .get_table_function_source(&tbl_func_name, args)?;
                    let plan = LogicalPlanBuilder::scan(
                        TableReference::Bare {
                            table: format!("{tbl_func_name}()").into(),
                        },
                        provider,
                        None,
                    )?
                    .build()?;
                    (plan, alias)
                } else {
                    // Normalize name and alias
                    let table_ref = self.object_name_to_table_reference(name)?;
                    let cte = get_cte_for_table_reference(planner_context, &table_ref);
                    (
                        match (
                            cte,
                            self.context_provider.get_table_source(table_ref.clone()),
                        ) {
                            (Some(cte_plan), _) => Ok(cte_plan.clone()),
                            (_, Ok(provider)) => LogicalPlanBuilder::scan(
                                table_ref.clone(),
                                provider,
                                None,
                            )?
                            .build(),
                            (None, Err(e)) => {
                                let e = e.with_diagnostic(Diagnostic::new_error(
                                    format!("table '{table_ref}' not found"),
                                    Span::try_from_sqlparser_span(relation_span),
                                ));
                                Err(e)
                            }
                        }?,
                        alias,
                    )
                }
            }
            TableFactor::Derived {
                subquery, alias, ..
            } => {
                let logical_plan = self.query_to_plan(*subquery, planner_context)?;
                (logical_plan, alias)
            }
            TableFactor::NestedJoin {
                table_with_joins,
                alias,
            } => {
                let plan = if alias.is_some() {
                    planner_context.aliased_join(|ctx| {
                        self.plan_table_with_joins(*table_with_joins, ctx)
                    })?
                } else {
                    self.plan_table_with_joins(*table_with_joins, planner_context)?
                };
                (plan, alias)
            }
            TableFactor::UNNEST {
                alias,
                array_exprs,
                with_offset: false,
                with_offset_alias: None,
                with_ordinality,
            } => {
                let args = array_exprs
                    .into_iter()
                    .map(|sql_expr| {
                        self.sql_expr_to_logical_expr(
                            sql_expr,
                            &DFSchema::empty(),
                            planner_context,
                        )
                    })
                    .collect::<Result<Vec<_>>>()?;
                let plan =
                    self.plan_unnest_table(args, with_ordinality, expand, false)?;
                (plan, alias)
            }
            TableFactor::UNNEST { .. } => {
                return not_impl_err!(
                    "UNNEST table factor with offset is not supported yet"
                );
            }
            TableFactor::Function {
                name,
                args,
                alias,
                with_ordinality,
                ..
            } => {
                let native_unnest = expand
                    && matches!(name.0.as_slice(), [part]
                    if part.as_ident().is_some_and(|ident| ident.quote_style.is_none()
                        && ident.value.eq_ignore_ascii_case("unnest")));
                let tbl_func_ref = self.object_name_to_table_reference(name)?;
                let schema = planner_context
                    .outer_queries_schemas()
                    .last()
                    .cloned()
                    .unwrap_or_else(|| Arc::new(DFSchema::empty()));
                let func_args = args
                    .into_iter()
                    .map(|arg| match arg {
                        FunctionArg::Unnamed(FunctionArgExpr::Expr(expr))
                        | FunctionArg::Named {
                            arg: FunctionArgExpr::Expr(expr),
                            ..
                        } => {
                            self.sql_expr_to_logical_expr(expr, &schema, planner_context)
                        }
                        _ => plan_err!("Unsupported function argument: {arg:?}"),
                    })
                    .collect::<Result<Vec<Expr>>>()?;
                if expand {
                    let bound_args = func_args
                        .iter()
                        .map(|arg| {
                            arg.clone()
                                .transform_up(|arg| {
                                    if let Expr::Column(column) = &arg
                                        && let Ok(field) =
                                            schema.field_from_column(column)
                                    {
                                        return Ok(Transformed::yes(
                                            Expr::OuterReferenceColumn(
                                                Arc::clone(field),
                                                column.clone(),
                                            ),
                                        ));
                                    }
                                    Ok(Transformed::no(arg))
                                })
                                .map(|result| result.data)
                        })
                        .collect::<Result<Vec<_>>>()?;
                    if native_unnest
                        && !self
                            .context_provider
                            .has_table_function(tbl_func_ref.table())
                    {
                        let plan = self.plan_unnest_table(
                            bound_args,
                            with_ordinality,
                            true,
                            true,
                        )?;
                        return Ok(PlannedRelation::new(plan, alias));
                    }
                    if let Some(plan) =
                        self.context_provider.plan_table_function_expansion(
                            tbl_func_ref.table(),
                            bound_args,
                            with_ordinality,
                        )?
                    {
                        return Ok(PlannedRelation::new(plan, alias));
                    }
                }
                let provider = self
                    .context_provider
                    .get_table_function_source(tbl_func_ref.table(), func_args)?;
                let plan = LogicalPlanBuilder::scan(
                    TableReference::bare(tbl_func_ref.table()),
                    provider,
                    None,
                )?
                .build()?;
                (plan, alias)
            }
            // @todo Support TableFactory::TableFunction?
            _ => {
                return not_impl_err!(
                    "Unsupported ast node {relation:?} in create_relation"
                );
            }
        };
        Ok(PlannedRelation::new(plan, alias))
    }

    fn plan_unnest_table(
        &self,
        args: Vec<Expr>,
        with_ordinality: bool,
        expand: bool,
        explicit_lateral: bool,
    ) -> Result<LogicalPlan> {
        if args.is_empty() {
            return plan_err!("UNNEST must have at least one argument");
        }
        let schema = DFSchema::empty();
        if expand && (with_ordinality || explicit_lateral) {
            let fields = args
                .iter()
                .map(|arg| {
                    let (DataType::List(field)
                    | DataType::LargeList(field)
                    | DataType::FixedSizeList(field, _)
                    | DataType::ListView(field)
                    | DataType::LargeListView(field)) = arg.get_type(&schema)?
                    else {
                        return Ok(None);
                    };
                    let expr = Expr::Unnest(Unnest::new(arg.clone()));
                    let name = expr.schema_name().to_string();
                    Ok(Some((
                        None,
                        Arc::new(
                            field.as_ref().clone().with_name(name).with_nullable(true),
                        ),
                    )))
                })
                .collect::<Result<Option<Vec<_>>>>()?;
            if let Some(fields) = fields {
                return TableFunctionExpansion::plan(
                    TableFunctionKind::Unnest,
                    args,
                    fields,
                    with_ordinality,
                );
            }
        }
        if with_ordinality {
            return if expand {
                not_impl_err!("UNNEST with ordinality requires list arguments")
            } else {
                not_impl_err!("UNNEST with ordinality is not supported yet")
            };
        }
        for arg in &args {
            Self::check_unnest_arg(arg, &schema)?;
        }
        let input = LogicalPlanBuilder::empty(true).build()?;
        let exprs = args
            .into_iter()
            .map(|arg| Expr::Unnest(Unnest::new(arg)))
            .collect();
        self.try_process_unnest(input, exprs)
    }

    pub(crate) fn create_relation_subquery(
        &self,
        subquery: TableFactor,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        // At this point for a syntactically valid query the outer_from_schema is
        // guaranteed to be set, so the `.unwrap()` call will never panic. This
        // is the case because we only call this method for lateral table
        // factors, and those can never be the first factor in a FROM list. This
        // means we arrived here through the `for` loop in `plan_from_tables` or
        // the `for` loop in `plan_table_with_joins`.
        let old_from_schema = planner_context
            .set_outer_from_schema(None)
            .unwrap_or_else(|| Arc::new(DFSchema::empty()));
        // The left input is nearer than any enclosing query, even when
        // both have a column with the same name.
        planner_context.append_outer_query_schema(Arc::clone(&old_from_schema));
        let plan = self.create_relation(subquery, planner_context);
        planner_context.pop_outer_query_schema();
        planner_context.set_outer_from_schema(Some(old_from_schema));

        let plan = plan?;
        let outer_ref_columns = crate::query::outer_ref_columns(&plan)?;

        // We can omit the subquery wrapper if there are no columns
        // referencing the outer scope.
        if outer_ref_columns.is_empty() {
            return Ok(plan);
        }

        match plan {
            LogicalPlan::SubqueryAlias(SubqueryAlias { input, alias, .. }) => {
                subquery_alias(
                    LogicalPlan::Subquery(Subquery {
                        subquery: input,
                        outer_ref_columns,
                        spans: Spans::new(),
                    }),
                    alias,
                )
            }
            plan => Ok(LogicalPlan::Subquery(Subquery {
                subquery: Arc::new(plan),
                outer_ref_columns,
                spans: Spans::new(),
            })),
        }
    }
}

fn optimize_subquery_sort(
    plan: LogicalPlan,
    enable_subquery_sort_elimination: bool,
) -> Result<Transformed<LogicalPlan>> {
    if !enable_subquery_sort_elimination {
        return Ok(Transformed::no(plan));
    }

    // When initializing subqueries, we examine sort options since they might be unnecessary.
    // They are only important if the subquery result is affected by the ORDER BY statement,
    // which can happen when we have:
    // 1. DISTINCT ON / ARRAY_AGG ... => Handled by an `Aggregate` and its requirements.
    // 2. RANK / ROW_NUMBER ... => Handled by a `WindowAggr` and its requirements.
    // 3. LIMIT => Handled by a `Sort`, so we need to search for it.
    let mut has_limit = false;

    plan.transform_down(|c| {
        if let LogicalPlan::Limit(_) = c {
            has_limit = true;
            return Ok(Transformed::no(c));
        }
        match c {
            LogicalPlan::Sort(s) => {
                if !has_limit {
                    has_limit = false;
                    return Ok(Transformed::yes(Arc::unwrap_or_clone(s.input)));
                }
                Ok(Transformed::no(LogicalPlan::Sort(s)))
            }
            _ => Ok(Transformed::no(c)),
        }
    })
}
