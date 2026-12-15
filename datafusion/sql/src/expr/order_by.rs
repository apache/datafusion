// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use crate::planner::{ContextProvider, PlannerContext, SqlToRel};
use datafusion_common::{
    Column, DFSchema, Result, not_impl_err, plan_datafusion_err, plan_err,
};
use datafusion_expr::expr::Sort;
use datafusion_expr::{Expr, SortExpr};
use sqlparser::ast::{
    Expr as SQLExpr, OrderByExpr, OrderByOptions, OrderBySort, Value, ValueWithSpan,
};

impl<S: ContextProvider> SqlToRel<'_, S> {
    // An output name can disambiguate a bare sort key even if the input
    // supplies multiple candidates. A subexpression has its own visibility.
    pub(crate) fn ordering_expr(
        &self,
        expr: SQLExpr,
        output: &DFSchema,
        inputs: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        if let SQLExpr::Identifier(id) = &expr {
            let name = self.ident_normalizer.normalize(id.clone());
            if output.has_column_with_unqualified_name(&name) {
                return self.sql_expr_to_logical_expr(expr, output, planner_context);
            }
        }
        self.sql_expr_to_logical_expr(expr, inputs, planner_context)
    }

    /// Convert SQL ORDER BY expressions to sort expressions.
    /// `input_schema` supplies result names and positions. A SELECT can also
    /// supply a distinct schema for names inside an expression.
    ///
    /// If `literal_to_column` is true, treat any numeric literals (e.g. `2`) as a 1 based index into the
    /// SELECT list (e.g. `SELECT a, b FROM table ORDER BY 2`). Literals only reference the `input_schema`.
    ///
    /// If false, interpret numeric literals as constant values.
    pub(crate) fn order_by_to_sort_expr(
        &self,
        order_by_exprs: Vec<OrderByExpr>,
        input_schema: &DFSchema,
        planner_context: &mut PlannerContext,
        literal_to_column: bool,
        expression_schema: Option<&DFSchema>,
    ) -> Result<Vec<SortExpr>> {
        if order_by_exprs.is_empty() {
            return Ok(vec![]);
        }

        let order_by_schema = expression_schema.unwrap_or(input_schema);
        let mut sort_expr_vec = Vec::with_capacity(order_by_exprs.len());

        let make_sort_expr = |expr: Expr,
                              asc: Option<bool>,
                              nulls_first: Option<bool>| {
            let asc = asc.unwrap_or(true);
            let nulls_first = nulls_first
                .unwrap_or_else(|| self.options.default_null_ordering.nulls_first(asc));
            Sort::new(expr, asc, nulls_first)
        };

        for order_by_expr in order_by_exprs {
            let OrderByExpr {
                expr,
                options: OrderByOptions { sort, nulls_first },
                with_fill,
            } = order_by_expr;

            if let Some(with_fill) = with_fill {
                return not_impl_err!("ORDER BY WITH FILL is not supported: {with_fill}");
            }

            let asc = match sort {
                Some(OrderBySort::Asc) => Some(true),
                Some(OrderBySort::Desc) => Some(false),
                Some(OrderBySort::Using(op)) => {
                    return not_impl_err!("ORDER BY USING is not supported: {op}");
                }
                None => None,
            };

            let expr = match expr {
                SQLExpr::Value(ValueWithSpan {
                    value: Value::Number(v, _),
                    span: _,
                }) if literal_to_column => {
                    let field_index = v
                        .parse::<usize>()
                        .map_err(|err| plan_datafusion_err!("{}", err))?;

                    if field_index == 0 {
                        return plan_err!(
                            "Order by index starts at 1 for column indexes"
                        );
                    } else if input_schema.fields().len() < field_index {
                        return plan_err!(
                            "Order by column out of bounds, specified: {}, max: {}",
                            field_index,
                            input_schema.fields().len()
                        );
                    }

                    Expr::Column(Column::from(
                        input_schema.qualified_field(field_index - 1),
                    ))
                }
                e => {
                    let expr = self.ordering_expr(
                        e,
                        input_schema,
                        order_by_schema,
                        planner_context,
                    )?;
                    let (expr, _) = expr.infer_placeholder_types(order_by_schema)?;
                    expr
                }
            };
            sort_expr_vec.push(make_sort_expr(expr, asc, nulls_first));
        }

        Ok(sort_expr_vec)
    }
}
