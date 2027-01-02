// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Optimizer rule for type validation and coercion

use arrow::compute::can_cast_types;
use arrow::compute::kernels::cast_utils::parse_decimal;
use datafusion_expr::binary::BinaryTypeCoercer;
use itertools::Itertools as _;
use std::sync::{Arc, LazyLock};

use crate::analyzer::AnalyzerRule;
use crate::utils::{NamePreserver, merge_into_schema};

use arrow::datatypes::{
    DataType, Decimal32Type, Decimal64Type, Decimal128Type, Decimal256Type, Field,
    FieldRef, IntervalUnit, Schema, TimeUnit,
};
use arrow::temporal_conversions::SECONDS_IN_DAY;
use arrow_schema::extension::{EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY};
use datafusion_common::config::ConfigOptions;
use datafusion_common::metadata::{
    FieldMetadata, has_extension_type_metadata, merge_metadata_for_union,
};
use datafusion_common::tree_node::{
    Transformed, TreeNode, TreeNodeContainer, TreeNodeRecursion,
};
use datafusion_common::{
    Column, DFSchema, DFSchemaRef, DataFusionError, Result, ScalarValue, TableReference,
    exec_err, internal_datafusion_err, internal_err, not_impl_err, plan_datafusion_err,
    plan_err,
};
use datafusion_expr::expr::{
    self, AggregateFunctionParams, Alias, Between, BinaryExpr, Case, Exists,
    FieldMetadata, HigherOrderFunction, InList, InSubquery, Like, ScalarFunction,
    SetComparison, Sort, WindowFunction, in_subquery_tuple_values,
};
use datafusion_expr::expr_rewriter::coerce_plan_expr_for_schema;
use datafusion_expr::expr_schema::{
    case_output_field, cast_output_field, cast_subquery, cast_subquery_columns,
    cast_to_with_type, scalar_arguments_for_fields, to_unnamed_field,
    window_udf_output_field,
};
use datafusion_expr::logical_plan::Subquery;
use datafusion_expr::type_coercion::binary::{
    comparison_coercion_with_session_timezone, like_coercion, regex_coercion,
};
use datafusion_expr::type_coercion::functions::{
    UDFCoercionExt, fields_with_udf, value_fields_with_higher_order_udf_and_lambdas,
};
use datafusion_expr::type_coercion::other::{
    coerce_union_type, get_coerce_type_for_case_expression,
};
use datafusion_expr::type_coercion::{
    is_datetime, is_interval, is_signed_numeric, is_timestamp,
};
use datafusion_expr::utils::merge_schema;
use datafusion_expr::{
    AsOfJoin, AsOfMatch, Cast, DmlStatement, Expr, ExprSchemable, Join, Limit,
    LogicalPlan, MaterializedCtePlan, Operator, Projection, ReturnFieldArgs, TryCast,
    Union, ValueOrLambda, WindowFrame, WindowFrameBound, WindowFrameUnits, WriteOp,
    is_false, is_not_false, is_not_true, is_not_unknown, is_true, is_unknown, lit, not,
};

/// Performs type coercion by determining the schema
/// and performing the expression rewrites.
#[derive(Default, Debug)]
pub struct TypeCoercion {}

impl TypeCoercion {
    pub fn new() -> Self {
        Self {}
    }
}

/// Coerce output schema based upon optimizer config.
fn coerce_output(plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
    if !config.optimizer.expand_views_at_output {
        return Ok(plan);
    }

    let outer_refs = plan.expressions();
    if outer_refs.is_empty() {
        return Ok(plan);
    }

    if let Some(dfschema) = transform_schema_to_nonview(plan.schema()) {
        coerce_plan_expr_for_schema(plan, &dfschema?)
    } else {
        Ok(plan)
    }
}

impl AnalyzerRule for TypeCoercion {
    fn name(&self) -> &str {
        "type_coercion"
    }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        // Record bare row-count parameter types before coercion makes them indistinguishable
        // from explicit casts. A type inferred elsewhere takes precedence over the default.
        let parameter_fields = plan.get_parameter_fields()?;
        let plan = plan
            .transform_up_with_subqueries(|plan| {
                if !matches!(plan, LogicalPlan::Limit(_)) {
                    return Ok(Transformed::no(plan));
                }
                plan.map_expressions(|expr| match expr {
                    Expr::Placeholder(mut placeholder) if placeholder.field.is_none() => {
                        placeholder.field =
                            parameter_fields.get(&placeholder.id).cloned().flatten();
                        Ok(Transformed::yes(Expr::Placeholder(placeholder)))
                    }
                    expr => Ok(Transformed::no(expr)),
                })
            })?
            .data;

        // recurse
        let transformed_plan = coerce_plan_and_subqueries(plan, config)?;

        // finish
        coerce_output(transformed_plan, config)
    }
}

/// Coerce each node of `plan` and of its subqueries, from the leaves up.
fn coerce_plan_and_subqueries(
    plan: LogicalPlan,
    config: &ConfigOptions,
) -> Result<LogicalPlan> {
    static EMPTY_SCHEMA: LazyLock<DFSchema> = LazyLock::new(DFSchema::empty);

    plan.transform_down_up_with_subqueries(
        |plan| match plan {
            // Coercion can change the types of the body, for example the type
            // of a `NULL` column of a `UNION`. Coerce the body first, and give
            // its new schema to the scans before the continuation is coerced.
            LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(cte)) => {
                let cte =
                    cte.coerce_inputs(|plan| coerce_plan_and_subqueries(plan, config))?;
                Ok(Transformed::new(cte.into(), true, TreeNodeRecursion::Jump))
            }
            _ => Ok(Transformed::no(plan)),
        },
        |plan| {
            analyze_internal(
                &EMPTY_SCHEMA,
                plan,
                config.execution.time_zone.as_ref().map(|tz| tz.as_str()),
            )
        },
    )
    .map(|t| t.data)
}

/// use the external schema to handle the correlated subqueries case
///
/// Assumes that children have already been optimized
fn analyze_internal(
    external_schema: &DFSchema,
    plan: LogicalPlan,
    session_time_zone: Option<&str>,
) -> Result<Transformed<LogicalPlan>> {
    // get schema representing all available input fields. This is used for data type
    // resolution only, so order does not matter here
    let mut schema = merge_schema(&plan.inputs());

    if let LogicalPlan::TableScan(ts) = &plan {
        let source_schema = DFSchema::try_from_qualified_schema(
            ts.table_name.clone(),
            &ts.source.schema(),
        )?;
        schema.merge(&source_schema);
    }

    // MERGE expressions (ON / WHEN clauses) reference the target table, which
    // is not one of `plan.inputs()`. Use the operation's visible qualifier
    // when adding its target schema.
    if let Some(merge_schema) = merge_into_schema(&plan)? {
        schema = merge_schema;
    }

    // merge the outer schema for correlated subqueries
    // like case:
    // select t2.c2 from t1 where t1.c1 in (select t2.c1 from t2 where t2.c2=t1.c3)
    schema.merge(external_schema);

    // Coerce filter predicates to boolean (handles `WHERE NULL`)
    let plan = if let LogicalPlan::Filter(mut filter) = plan {
        filter.predicate = filter.predicate.cast_to(&DataType::Boolean, &schema)?;
        LogicalPlan::Filter(filter)
    } else {
        plan
    };

    let mut expr_rewrite =
        TypeCoercionRewriter::new(&schema).with_session_time_zone(session_time_zone);

    let name_preserver = NamePreserver::new(&plan);
    let mut coerce_expr = |expr: Expr| {
        let original_name = name_preserver.save(&expr);

        // A lambda variable carries the field recorded when the plan was built, which
        // need not be the one its function derives from the arguments. Resolve them
        // before coercing, so lambda bodies are coerced against the types they receive.
        let expr = if expr.exists(|e| Ok(matches!(e, Expr::HigherOrderFunction(_))))? {
            expr.resolve_lambda_variables(&schema)?.data
        } else {
            expr
        };

        expr_rewrite
            .coerce_expr_transformed(expr)
            .map(|transformed| transformed.update_data(|e| original_name.restore(e)))
    };

    // apply coercion rewrite all expressions in the plan individually
    plan.map_expressions(|expr| {
        // Preserve the names of grouping set members, not of the grouping set itself.
        // An aliased grouping set is no longer recognized as a grouping set.
        if let Expr::GroupingSet(_) = &expr {
            expr.map_children(&mut coerce_expr)
        } else {
            coerce_expr(expr)
        }
    })?
    // some plans need extra coercion after their expressions are coerced
    .map_data(|plan| expr_rewrite.coerce_plan(plan))?
    // recompute the schema after the expressions have been rewritten as the types may have changed
    .map_data(|plan| plan.recompute_schema())
}

/// Rewrite expressions to apply type coercion.
pub struct TypeCoercionRewriter<'a> {
    pub(crate) schema: &'a DFSchema,
    session_time_zone: Option<&'a str>,
}

impl<'a> TypeCoercionRewriter<'a> {
    /// Create a new [`TypeCoercionRewriter`] with a provided schema
    /// representing both the inputs and output of the [`LogicalPlan`] node.
    pub fn new(schema: &'a DFSchema) -> Self {
        Self {
            schema,
            session_time_zone: None,
        }
    }

    pub(crate) fn with_session_time_zone(
        mut self,
        session_time_zone: Option<&'a str>,
    ) -> Self {
        self.session_time_zone = session_time_zone;
        self
    }

    /// Coerce `expr` and its subexpressions against this rewriter's schema.
    ///
    /// # Example
    /// ```
    /// # use std::collections::HashMap;
    /// # use arrow::datatypes::{DataType, Field};
    /// # use datafusion_common::DFSchema;
    /// # use datafusion_expr::{cast, col, lit};
    /// # use datafusion_optimizer::analyzer::type_coercion::TypeCoercionRewriter;
    /// let schema = DFSchema::from_unqualified_fields(
    ///     vec![Field::new("a", DataType::Int64, true)].into(),
    ///     HashMap::new(),
    /// )
    /// .unwrap();
    /// let rewriter = TypeCoercionRewriter::new(&schema);
    /// let coerced = rewriter.coerce_expr(col("a").eq(lit(1_i32))).unwrap();
    /// assert_eq!(coerced, col("a").eq(cast(lit(1_i32), DataType::Int64)));
    /// ```
    pub fn coerce_expr(&self, expr: Expr) -> Result<Expr> {
        self.coerce_expr_transformed(expr).map(|t| t.data)
    }

    /// Coerce the [`LogicalPlan`].
    ///
    /// Refer to [`TypeCoercionRewriter::coerce_join`] and [`TypeCoercionRewriter::coerce_union`]
    /// for type-coercion approach.
    pub fn coerce_plan(&mut self, plan: LogicalPlan) -> Result<LogicalPlan> {
        match plan {
            LogicalPlan::Join(join) => self.coerce_join(join),
            LogicalPlan::AsOfJoin(join) => self.coerce_asof_join(join),
            LogicalPlan::Union(union) => Self::coerce_union(union),
            LogicalPlan::Limit(limit) => Self::coerce_limit(limit),
            LogicalPlan::Dml(dml) => self.coerce_dml(dml),
            _ => Ok(plan),
        }
    }

    fn coerce_dml(&self, mut dml: DmlStatement) -> Result<LogicalPlan> {
        let WriteOp::MergeInto(merge_op) = &mut dml.op else {
            return Ok(LogicalPlan::Dml(dml));
        };

        let target_schema = DFSchema::try_from_qualified_schema(
            dml.table_name.clone(),
            &dml.target.schema(),
        )?;
        merge_op.on = self
            .coerce_predicate(std::mem::take(&mut merge_op.on), "MERGE ON condition")?;
        for clause in &mut merge_op.clauses {
            clause.predicate = clause
                .predicate
                .take()
                .map(|expr| self.coerce_predicate(expr, "MERGE WHEN condition"))
                .transpose()?;

            match &mut clause.action {
                datafusion_expr::dml::MergeIntoAction::Update(assignments) => {
                    for (column, value) in assignments {
                        let field = target_schema.field_with_unqualified_name(column)?;
                        *value = std::mem::take(value)
                            .cast_to(field.data_type(), self.schema)?;
                    }
                }
                datafusion_expr::dml::MergeIntoAction::Insert { columns, values } => {
                    if columns.is_empty() {
                        for (value, field) in
                            values.iter_mut().zip(target_schema.fields())
                        {
                            *value = std::mem::take(value)
                                .cast_to(field.data_type(), self.schema)?;
                        }
                    } else {
                        for (column, value) in columns.iter().zip(values) {
                            let field =
                                target_schema.field_with_unqualified_name(column)?;
                            *value = std::mem::take(value)
                                .cast_to(field.data_type(), self.schema)?;
                        }
                    }
                }
                datafusion_expr::dml::MergeIntoAction::Delete => {}
            }
        }
        Ok(LogicalPlan::Dml(dml))
    }

    /// Coerce join equality expressions and join filter
    ///
    /// Joins must be treated specially as their equality expressions are stored
    /// as a parallel list of left and right expressions, rather than a single
    /// equality expression
    ///
    /// For example, on_exprs like `t1.a = t2.b AND t1.x = t2.y` will be stored
    /// as a list of `(t1.a, t2.b), (t1.x, t2.y)`
    pub fn coerce_join(&mut self, mut join: Join) -> Result<LogicalPlan> {
        join.on = join
            .on
            .into_iter()
            .map(|(lhs, rhs)| {
                // coerce the arguments as though they were a single binary equality
                // expression
                let left_schema = join.left.schema();
                let right_schema = join.right.schema();
                let (lhs, rhs) = self.coerce_binary_op(
                    lhs,
                    left_schema,
                    Operator::Eq,
                    rhs,
                    right_schema,
                )?;
                Ok((lhs, rhs))
            })
            .collect::<Result<Vec<_>>>()?;

        // Join filter must be boolean
        join.filter = join
            .filter
            .map(|expr| self.coerce_predicate(expr, "Join condition"))
            .transpose()?;

        Ok(LogicalPlan::Join(join))
    }

    /// Coerce ASOF equality and ordered match expressions across input schemas.
    pub fn coerce_asof_join(&mut self, mut join: AsOfJoin) -> Result<LogicalPlan> {
        join.on = join
            .on
            .into_iter()
            .map(|(left, right)| {
                self.coerce_binary_op(
                    left,
                    join.left.schema(),
                    Operator::Eq,
                    right,
                    join.right.schema(),
                )
            })
            .collect::<Result<_>>()?;
        let (left, right) = self.coerce_binary_op(
            join.match_condition.left,
            join.left.schema(),
            join.match_condition.op,
            join.match_condition.right,
            join.right.schema(),
        )?;
        join.match_condition = Box::new(AsOfMatch {
            left,
            op: join.match_condition.op,
            right,
        });
        Ok(LogicalPlan::AsOfJoin(join))
    }

    /// Coerce the union’s inputs to a common schema compatible with all inputs.
    /// This occurs after wildcard expansion and the coercion of the input expressions.
    pub fn coerce_union(union_plan: Union) -> Result<LogicalPlan> {
        let union_schema = Arc::new(coerce_union_schema_with_schema(
            &union_plan.inputs,
            &union_plan.schema,
        )?);
        let new_inputs = union_plan
            .inputs
            .into_iter()
            .map(|p| {
                let plan =
                    coerce_plan_expr_for_schema(Arc::unwrap_or_clone(p), &union_schema)?;
                match plan {
                    LogicalPlan::Projection(Projection { expr, input, .. }) => {
                        Ok(Arc::new(project_with_column_index(
                            expr,
                            input,
                            Arc::clone(&union_schema),
                        )?))
                    }
                    other_plan => {
                        let needs_rename = other_plan
                            .schema()
                            .fields()
                            .iter()
                            .zip(union_schema.fields())
                            .any(|(input, output)| input.name() != output.name());
                        if needs_rename {
                            let expr = other_plan
                                .schema()
                                .columns()
                                .into_iter()
                                .map(Expr::Column)
                                .collect();
                            Ok(Arc::new(project_with_column_index(
                                expr,
                                Arc::new(other_plan),
                                Arc::clone(&union_schema),
                            )?))
                        } else {
                            Ok(Arc::new(other_plan))
                        }
                    }
                }
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(LogicalPlan::Union(Union {
            inputs: new_inputs,
            schema: union_schema,
        }))
    }

    /// Coerce the fetch and skip expression to Int64 type.
    fn coerce_limit(limit: Limit) -> Result<LogicalPlan> {
        fn coerce_limit_expr(
            expr: Expr,
            schema: &DFSchema,
            expr_name: &str,
        ) -> Result<Expr> {
            let dt = expr.get_type(schema)?;
            if dt.is_integer() || dt.is_null() {
                cast_to_with_type(expr, &dt, &DataType::Int64)
            } else {
                plan_err!("Expected {expr_name} to be an integer or null, but got {dt}")
            }
        }

        let empty_schema = DFSchema::empty();
        let new_fetch = limit
            .fetch
            .map(|expr| coerce_limit_expr(*expr, &empty_schema, "LIMIT"))
            .transpose()?;
        let new_skip = limit
            .skip
            .map(|expr| coerce_limit_expr(*expr, &empty_schema, "OFFSET"))
            .transpose()?;
        Ok(LogicalPlan::Limit(Limit {
            input: limit.input,
            fetch: new_fetch.map(Box::new),
            skip: new_skip.map(Box::new),
        }))
    }

    fn coerce_predicate(&self, expr: Expr, description: &str) -> Result<Expr> {
        let expr_type = expr.get_type(self.schema)?;
        match expr_type {
            DataType::Boolean => Ok(expr),
            DataType::Null => cast_to_with_type(expr, &expr_type, &DataType::Boolean),
            other => {
                plan_err!("{description} must be boolean type, but got {other:?}")
            }
        }
    }

    fn coerce_binary_op_with_types(
        &self,
        left: Expr,
        left_data_type: &DataType,
        op: Operator,
        right: Expr,
        right_data_type: &DataType,
        need_type: bool,
    ) -> Result<(Expr, Expr, Option<DataType>)> {
        let (left_type, right_type) =
            BinaryTypeCoercer::new(left_data_type, &op, right_data_type)
                .with_session_time_zone(self.session_time_zone)
                .get_input_types()?;
        let left_cast_ok = can_cast_types(left_data_type, &left_type);
        let right_cast_ok = can_cast_types(right_data_type, &right_type);
        let is_comparison = matches!(
            op,
            Operator::Eq
                | Operator::NotEq
                | Operator::Lt
                | Operator::LtEq
                | Operator::Gt
                | Operator::GtEq
                | Operator::IsDistinctFrom
                | Operator::IsNotDistinctFrom
        );

        let decimal_comparison = is_comparison && left_type.is_decimal();
        let left_compared_with_float =
            decimal_comparison && has_float(&right, self.schema);
        let right_compared_with_float =
            decimal_comparison && has_float(&left, self.schema);

        // handle special cases for
        // * Date +/- int => Date
        // * Date + time => Timestamp
        let left_expr = if !left_cast_ok {
            Self::coerce_date_time_math_op(
                left,
                &op,
                left_data_type,
                &left_type,
                &right_type,
            )?
        } else if is_comparison {
            cast_comparison_operand(
                left,
                left_data_type,
                &left_type,
                left_compared_with_float,
            )?
        } else {
            cast_to_with_type(left, left_data_type, &left_type)?
        };

        let right_expr = if !right_cast_ok {
            Self::coerce_date_time_math_op(
                right,
                &op,
                right_data_type,
                &right_type,
                &left_type,
            )?
        } else if is_comparison {
            cast_comparison_operand(
                right,
                right_data_type,
                &right_type,
                right_compared_with_float,
            )?
        } else {
            cast_to_with_type(right, right_data_type, &right_type)?
        };

        let result_type = need_type
            .then(|| {
                BinaryTypeCoercer::new(&left_type, &op, &right_type).get_result_type()
            })
            .transpose()?;

        Ok((left_expr, right_expr, result_type))
    }

    fn coerce_binary_op(
        &self,
        left: Expr,
        left_schema: &DFSchema,
        op: Operator,
        right: Expr,
        right_schema: &DFSchema,
    ) -> Result<(Expr, Expr)> {
        let left_data_type = left.get_type(left_schema)?;
        let right_data_type = right.get_type(right_schema)?;
        let (left_expr, right_expr, _) = self.coerce_binary_op_with_types(
            left,
            &left_data_type,
            op,
            right,
            &right_data_type,
            false,
        )?;
        Ok((left_expr, right_expr))
    }

    fn coerce_date_time_math_op(
        expr: Expr,
        op: &Operator,
        left_current_type: &DataType,
        left_target_type: &DataType,
        right_target_type: &DataType,
    ) -> Result<Expr, DataFusionError> {
        use DataType::*;

        fn cast(expr: Expr, target_type: DataType) -> Expr {
            Expr::Cast(Cast::new(Box::new(expr), target_type))
        }

        fn time_to_nanos(
            expr: Expr,
            expr_type: &DataType,
        ) -> Result<Expr, DataFusionError> {
            let expr = match expr_type {
                Time32(TimeUnit::Second) => {
                    cast(cast(expr, Int32), Int64)
                        * lit(ScalarValue::Int64(Some(1_000_000_000)))
                }
                Time32(TimeUnit::Millisecond) => {
                    cast(cast(expr, Int32), Int64)
                        * lit(ScalarValue::Int64(Some(1_000_000)))
                }
                Time64(TimeUnit::Microsecond) => {
                    cast(expr, Int64) * lit(ScalarValue::Int64(Some(1_000)))
                }
                Time64(TimeUnit::Nanosecond) => cast(expr, Int64),
                t => return internal_err!("Unexpected time data type {t}"),
            };

            Ok(expr)
        }

        let e = match (
            &op,
            &left_current_type,
            &left_target_type,
            &right_target_type,
        ) {
            // int +/- date => date
            (
                Operator::Plus | Operator::Minus,
                Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64,
                Interval(IntervalUnit::MonthDayNano),
                Date32 | Date64,
            ) => {
                // cast to i64 first
                let expr = match *left_current_type {
                    Int64 => expr,
                    _ => cast(expr, Int64),
                };
                // next, multiply by 86400 to get seconds
                let expr = expr * lit(ScalarValue::from(SECONDS_IN_DAY));
                // cast to duration
                let expr = cast(expr, Duration(TimeUnit::Second));
                // finally cast to interval
                cast(expr, Interval(IntervalUnit::MonthDayNano))
            }
            // These might seem to be a bit convoluted, however for arrow to do date + time arithmetic
            // date must be cast to Timestamp(Nanosecond) and time cast to Duration(Nanosecond)
            // (they must be the same timeunit).
            //
            // For Time32/64 we first need to cast to an Int64, convert that to nanoseconds based
            // on the time unit, then cast that to duration.
            //
            // Time + date -> timestamp or
            (
                Operator::Plus | Operator::Minus,
                Time32(_) | Time64(_),
                Duration(TimeUnit::Nanosecond),
                Timestamp(TimeUnit::Nanosecond, None),
            ) => {
                // cast to int64, convert to nanoseconds
                let expr = time_to_nanos(expr, left_current_type)?;
                // cast to duration
                cast(expr, Duration(TimeUnit::Nanosecond))
            }
            // Similar to above, for arrow to do time - time we need to convert to an interval.
            // To do that we first need to cast to an Int64, convert that to nanoseconds based
            // on the time unit, then cast that to duration, then finally cast to an interval.
            //
            // Time - time -> timestamp
            (
                Operator::Plus | Operator::Minus,
                Time32(_) | Time64(_),
                Interval(IntervalUnit::MonthDayNano),
                Interval(IntervalUnit::MonthDayNano),
            ) => {
                // cast to int64, convert to nanoseconds
                let expr = time_to_nanos(expr, left_current_type)?;
                // cast to duration
                let expr = cast(expr, Duration(TimeUnit::Nanosecond));
                // finally cast to interval
                cast(expr, Interval(IntervalUnit::MonthDayNano))
            }
            _ => {
                return plan_err!(
                    "Cannot automatically convert {left_current_type} to {left_target_type}"
                );
            }
        };

        Ok(e)
    }

    /// Coerce the value and pattern expressions of a string pattern matching
    /// expression (`LIKE`, `ILIKE` or `SIMILAR TO`) to a common type using
    /// the provided coercion rules. `LIKE` can preserve dictionary-encoded or
    /// run-end encoded Utf8 values, while regex array kernels require both
    /// operands to have the same physical string type.
    fn coerce_like_operands(
        &self,
        expr: Expr,
        pattern: Expr,
        coercion: fn(&DataType, &DataType) -> Option<DataType>,
        op_name: &str,
        preserve_utf8_encoding: bool,
        need: CoerceNeed,
    ) -> Result<(Box<Expr>, Box<Expr>, bool)> {
        let child_need = need.at_least_type();
        let (expr, left_meta) = self.coerce_expr_inner(expr, child_need)?;
        let (pattern, right_meta) = self.coerce_expr_inner(pattern, child_need)?;
        let Some(left_meta) = left_meta else {
            return internal_err!("coerce_expr_inner returned no type");
        };
        let Some(right_meta) = right_meta else {
            return internal_err!("coerce_expr_inner returned no type");
        };
        let left_type = left_meta.data_type();
        let right_type = right_meta.data_type();
        let coerced_type = coercion(left_type, right_type).ok_or_else(|| {
            plan_datafusion_err!(
                "There isn't a common type to coerce {left_type} and {right_type} in {op_name} expression"
            )
        })?;
        let expr = match left_type {
            DataType::Dictionary(_, inner)
                if preserve_utf8_encoding && **inner == DataType::Utf8 =>
            {
                Box::new(expr.data)
            }
            DataType::RunEndEncoded(_, values)
                if preserve_utf8_encoding
                    && coerced_type == DataType::Utf8
                    && match values.data_type() {
                        DataType::Utf8 => true,
                        DataType::Dictionary(_, inner) => **inner == DataType::Utf8,
                        _ => false,
                    } =>
            {
                Box::new(expr.data)
            }
            _ => Box::new(cast_to_with_type(expr.data, left_type, &coerced_type)?),
        };
        let pattern =
            Box::new(cast_to_with_type(pattern.data, right_type, &coerced_type)?);
        let nullable = if need == CoerceNeed::Field {
            left_meta.into_field()?.is_nullable()
                || right_meta.into_field()?.is_nullable()
        } else {
            false
        };
        Ok((expr, pattern, nullable))
    }

    fn coerce_expr_transformed(&self, expr: Expr) -> Result<Transformed<Expr>> {
        self.coerce_expr_inner(expr, CoerceNeed::None)
            .map(|(t, _)| t)
    }

    fn coerce_typed(&self, expr: Expr) -> Result<(Transformed<Expr>, DataType)> {
        let (coerced, meta) = self.coerce_expr_inner(expr, CoerceNeed::Type)?;
        let Some(meta) = meta else {
            return internal_err!("coerce_expr_inner returned no type");
        };
        Ok((coerced, meta.into_data_type()))
    }

    fn coerce_field(&self, expr: Expr) -> Result<(Transformed<Expr>, FieldRef)> {
        let (coerced, meta) = self.coerce_expr_inner(expr, CoerceNeed::Field)?;
        let Some(meta) = meta else {
            return internal_err!("coerce_expr_inner returned no field");
        };
        Ok((coerced, meta.into_field()?))
    }

    fn analyze_subquery(&self, subquery: Subquery) -> Result<Subquery> {
        let plan = analyze_internal(
            self.schema,
            Arc::unwrap_or_clone(subquery.subquery),
            self.session_time_zone,
        )?
        .data;
        Ok(Subquery {
            subquery: Arc::new(plan),
            ..subquery
        })
    }

    fn coerce_bool_op_operand(
        &self,
        expr: Expr,
        need: CoerceNeed,
    ) -> Result<(Expr, bool)> {
        let child_need = need.at_least_type();
        let (expr, meta) = self.coerce_expr_inner(expr, child_need)?;
        let Some(meta) = meta else {
            return internal_err!("coerce_expr_inner returned no type");
        };
        let nullable = if need == CoerceNeed::Field {
            meta.clone().into_field()?.is_nullable()
        } else {
            false
        };
        let expr_type = meta.data_type();
        BinaryTypeCoercer::new(expr_type, &Operator::IsDistinctFrom, &DataType::Boolean)
            .get_input_types()?;
        Ok((
            cast_to_with_type(expr.data, expr_type, &DataType::Boolean)?,
            nullable,
        ))
    }

    fn coerce_filter(&self, filter: Option<Box<Expr>>) -> Result<Option<Box<Expr>>> {
        filter
            .map(|filter| {
                let (filter, dt) = self.coerce_typed(*filter)?;
                cast_to_with_type(filter.data, &dt, &DataType::Boolean).map(Box::new)
            })
            .transpose()
    }

    fn coerce_udf_args<F: UDFCoercionExt>(
        &self,
        args: Vec<Expr>,
        func: &F,
        materialize_literals: bool,
        need_fields: bool,
    ) -> Result<(Vec<Expr>, Vec<FieldRef>)> {
        let mut coerced_exprs = Vec::with_capacity(args.len());
        let mut current_fields = Vec::with_capacity(args.len());
        for arg in args {
            let (expr, field) = self.coerce_field(arg)?;
            coerced_exprs.push(expr.data);
            current_fields.push(field);
        }

        let coerced_fields = fields_with_udf(&current_fields, func)?;

        let mut new_args = Vec::with_capacity(coerced_exprs.len());
        let mut post_fields =
            Vec::with_capacity(if need_fields { coerced_exprs.len() } else { 0 });

        for (expr, (current, coerced)) in coerced_exprs
            .into_iter()
            .zip(current_fields.into_iter().zip(coerced_fields))
        {
            let new_arg = if materialize_literals {
                coerce_scalar_function_argument(
                    expr,
                    current.data_type(),
                    coerced.data_type(),
                )?
            } else {
                cast_to_with_type(expr, current.data_type(), coerced.data_type())?
            };
            if need_fields {
                let post_field = if current.data_type() != coerced.data_type()
                    && matches!(&new_arg, Expr::Cast(_))
                {
                    let target =
                        Arc::new(Field::new("", coerced.data_type().clone(), true));
                    cast_output_field(&current, &target, false)
                } else {
                    coerced
                };
                post_fields.push(post_field);
            }
            new_args.push(new_arg);
        }

        Ok((new_args, post_fields))
    }

    #[inline(never)]
    fn coerce_scalar_function(
        &self,
        ScalarFunction { func, args }: ScalarFunction,
        need: CoerceNeed,
    ) -> Result<(ScalarFunction, Option<CoercedMeta>)> {
        let (new_args, post_fields) =
            self.coerce_udf_args(args, func.as_ref(), true, need.needs_value())?;
        let new_func = ScalarFunction::new_udf(func, new_args);
        let meta = if need.needs_value() {
            let arguments = scalar_arguments_for_fields(&new_func.args, &post_fields);
            let argument_refs = arguments.iter().map(Option::as_ref).collect::<Vec<_>>();
            let return_field = new_func.func.return_field_from_args(ReturnFieldArgs {
                arg_fields: &post_fields,
                scalar_arguments: &argument_refs,
            })?;
            Some(CoercedMeta::Field(return_field))
        } else {
            None
        };
        Ok((new_func, meta))
    }

    // Coerces `expr` bottom-up and returns its post-coercion `DataType` or
    // `FieldRef` when `need` is `Type` or `Field`. Computing metadata on the
    // way up avoids repeated `get_type` / `to_field` walks over children.
    // Skipping resolution when `need` is `None` is required for nodes that
    // cannot be typed yet (e.g. ambiguous join keys or UDFs under `IS NULL`).
    //
    // Keep `BinaryExpr` in this small wrapper and dispatch all other variants
    // to `coerce_non_binary_expr` so deep binary chains use a small stack frame.
    #[cfg_attr(feature = "recursive_protection", recursive::recursive)]
    fn coerce_expr_inner(
        &self,
        expr: Expr,
        need: CoerceNeed,
    ) -> Result<(Transformed<Expr>, Option<CoercedMeta>)> {
        match expr {
            Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
                let child_need = need.at_least_type();
                let (left, left_meta) = self.coerce_expr_inner(*left, child_need)?;
                let (right, right_meta) = self.coerce_expr_inner(*right, child_need)?;
                let Some(left_meta) = left_meta else {
                    return internal_err!("coerce_expr_inner returned no type");
                };
                let Some(right_meta) = right_meta else {
                    return internal_err!("coerce_expr_inner returned no type");
                };
                let (left, right, result_type) = self.coerce_binary_op_with_types(
                    left.data,
                    left_meta.data_type(),
                    op,
                    right.data,
                    right_meta.data_type(),
                    need.needs_value(),
                )?;
                let meta = match (need, result_type) {
                    (CoerceNeed::None, _) => None,
                    (CoerceNeed::Type, Some(dt)) => Some(CoercedMeta::Type(dt)),
                    (CoerceNeed::Field, Some(dt)) => {
                        let nullable = match op {
                            Operator::IsDistinctFrom | Operator::IsNotDistinctFrom => {
                                false
                            }
                            _ => {
                                left_meta.into_field()?.is_nullable()
                                    || right_meta.into_field()?.is_nullable()
                            }
                        };
                        Some(CoercedMeta::Field(Arc::new(Field::new("", dt, nullable))))
                    }
                    (_, None) => {
                        return internal_err!(
                            "coerce_binary_op_with_types returned no type"
                        );
                    }
                };
                Ok((
                    Transformed::yes(Expr::BinaryExpr(BinaryExpr::new(
                        Box::new(left),
                        op,
                        Box::new(right),
                    ))),
                    meta,
                ))
            }
            Expr::ScalarFunction(func) => {
                let (func, meta) = self.coerce_scalar_function(func, need)?;
                Ok((Transformed::yes(Expr::ScalarFunction(func)), meta))
            }
            other => self.coerce_non_binary_expr(other, need),
        }
    }

    #[inline(never)]
    fn coerce_non_binary_expr(
        &self,
        expr: Expr,
        need: CoerceNeed,
    ) -> Result<(Transformed<Expr>, Option<CoercedMeta>)> {
        let boolean = |expr, nullable: bool| {
            let meta = match need {
                CoerceNeed::None => None,
                CoerceNeed::Type => Some(CoercedMeta::Type(DataType::Boolean)),
                CoerceNeed::Field => Some(CoercedMeta::Field(Arc::new(Field::new(
                    "",
                    DataType::Boolean,
                    nullable,
                )))),
            };
            (Transformed::yes(expr), meta)
        };
        let resolve_fallback = |expr: Expr| -> Result<_> {
            let meta = match need {
                CoerceNeed::None => None,
                CoerceNeed::Type => Some(CoercedMeta::Type(expr.get_type(self.schema)?)),
                CoerceNeed::Field => {
                    Some(CoercedMeta::Field(to_unnamed_field(&expr, self.schema)?))
                }
            };
            Ok((Transformed::yes(expr), meta))
        };
        match expr {
            Expr::Unnest(_) => not_impl_err!(
                "Unnest should be rewritten to LogicalPlan::Unnest before type coercion"
            ),
            Expr::ScalarSubquery(subquery) => {
                resolve_fallback(Expr::ScalarSubquery(self.analyze_subquery(subquery)?))
            }
            Expr::Exists(Exists { subquery, negated }) => Ok(boolean(
                Expr::Exists(Exists {
                    subquery: self.analyze_subquery(subquery)?,
                    negated,
                }),
                false,
            )),
            Expr::InSubquery(InSubquery {
                expr,
                subquery,
                negated,
            }) => {
                let subquery = self.analyze_subquery(subquery)?;
                let is_tuple =
                    in_subquery_tuple_values(&expr, &subquery.subquery)?.is_some();
                match *expr {
                    // Multi-column `(a, b) IN (SELECT x, y ...)`: the tuple is
                    // planned as a `struct` call whose arguments are compared
                    // pairwise with the subquery columns, so coerce each pair.
                    Expr::ScalarFunction(func) if is_tuple => {
                        let (func, _) =
                            self.coerce_scalar_function(func, CoerceNeed::None)?;
                        let (expr, subquery) = coerce_multi_column_in_subquery(
                            func,
                            subquery,
                            self.schema,
                            self.session_time_zone,
                        )?;
                        let new_expr = Expr::InSubquery(InSubquery::new(
                            Box::new(expr),
                            subquery,
                            negated,
                        ));
                        resolve_fallback(new_expr)
                    }
                    expr => {
                        let (expr, expr_meta) =
                            self.coerce_expr_inner(expr, need.at_least_type())?;
                        let Some(expr_meta) = expr_meta else {
                            return internal_err!("coerce_expr_inner returned no type");
                        };
                        let subquery_field = subquery.subquery.schema().field(0);
                        let subquery_type = subquery_field.data_type();
                        let expr_type = expr_meta.data_type();
                        let common_type = comparison_coercion_with_session_timezone(
                            expr_type,
                            subquery_type,
                            self.session_time_zone,
                        )
                        .ok_or(plan_datafusion_err!(
                            "expr type {expr_type} can't cast to {subquery_type} in InSubquery"
                        ))?;
                        Ok(boolean(Expr::InSubquery(InSubquery::new(
                            Box::new(cast_comparison_operand(
                                expr.data,
                                &expr_type,
                                &common_type,
                                false,
                            )?),
                            cast_subquery(subquery, &common_type)?,
                            negated,
                        ))))
                    }
                }
            }
            Expr::SetComparison(SetComparison {
                expr,
                subquery,
                op,
                quantifier,
            }) => {
                let (expr, expr_type) = self.coerce_typed(*expr)?;
                let subquery = self.analyze_subquery(subquery)?;
                let subquery_type = subquery.subquery.schema().field(0).data_type();
                if (expr_type.is_numeric() && subquery_type.is_string())
                    || (subquery_type.is_numeric() && expr_type.is_string())
                {
                    return plan_err!(
                        "expr type {expr_type} can't cast to {subquery_type} in SetComparison"
                    );
                }
                let common_type = comparison_coercion_with_session_timezone(
                    &expr_type,
                    subquery_type,
                    self.session_time_zone,
                )
                .ok_or(plan_datafusion_err!(
                    "expr type {expr_type} can't cast to {subquery_type} in SetComparison"
                ))?;
                Ok(boolean(Expr::SetComparison(SetComparison::new(
                    Box::new(cast_comparison_operand(
                        expr.data,
                        &expr_type,
                        &common_type,
                        false,
                    )?),
                    cast_subquery(subquery, &common_type)?,
                    op,
                    quantifier,
                ))))
            }
            Expr::IsTrue(expr) => {
                let (expr, _) = self.coerce_bool_op_operand(*expr, CoerceNeed::Type)?;
                Ok(boolean(is_true(expr), false))
            }
            Expr::IsNotTrue(expr) => {
                let (expr, _) = self.coerce_bool_op_operand(*expr, CoerceNeed::Type)?;
                Ok(boolean(is_not_true(expr), false))
            }
            Expr::IsFalse(expr) => {
                let (expr, _) = self.coerce_bool_op_operand(*expr, CoerceNeed::Type)?;
                Ok(boolean(is_false(expr), false))
            }
            Expr::IsNotFalse(expr) => {
                let (expr, _) = self.coerce_bool_op_operand(*expr, CoerceNeed::Type)?;
                Ok(boolean(is_not_false(expr), false))
            }
            Expr::IsUnknown(expr) => {
                let (expr, _) = self.coerce_bool_op_operand(*expr, CoerceNeed::Type)?;
                Ok(boolean(is_unknown(expr), false))
            }
            Expr::IsNotUnknown(expr) => {
                let (expr, _) = self.coerce_bool_op_operand(*expr, CoerceNeed::Type)?;
                Ok(boolean(is_not_unknown(expr), false))
            }
            Expr::Negative(expr) => {
                let (expr, meta) = self.coerce_expr_inner(*expr, need.at_least_type())?;
                let Some(meta) = meta else {
                    return internal_err!("coerce_expr_inner returned no type");
                };
                let data_type = meta.data_type();
                if data_type.is_null()
                    || is_signed_numeric(data_type)
                    || is_interval(data_type)
                    || is_timestamp(data_type)
                {
                    Ok((
                        expr.update_data(|e| Expr::Negative(Box::new(e))),
                        need.needs_value().then_some(meta),
                    ))
                } else {
                    plan_err!(
                        "Negation only supports numeric, interval and timestamp types"
                    )
                }
            }
            Expr::Like(Like {
                negated,
                expr,
                pattern,
                escape_char,
                case_insensitive,
            }) => {
                let op_name = if case_insensitive { "ILIKE" } else { "LIKE" };
                let (expr, pattern, nullable) = self.coerce_like_operands(
                    *expr,
                    *pattern,
                    like_coercion,
                    op_name,
                    true,
                    need,
                )?;
                Ok(boolean(
                    Expr::Like(Like::new(
                        negated,
                        expr,
                        pattern,
                        escape_char,
                        case_insensitive,
                    )),
                    nullable,
                ))
            }
            Expr::SimilarTo(Like {
                negated,
                expr,
                pattern,
                escape_char,
                case_insensitive,
            }) => {
                // `SIMILAR TO` is planned as a regex operator, so its operands
                // must be coerced to a common string type using the same
                // coercion rules as the physical regex operators. Otherwise
                // mismatched operand types panic during execution.
                let (expr, pattern, nullable) = self.coerce_like_operands(
                    *expr,
                    *pattern,
                    regex_coercion,
                    "SIMILAR TO",
                    false,
                    need,
                )?;
                Ok(boolean(
                    Expr::SimilarTo(Like::new(
                        negated,
                        expr,
                        pattern,
                        escape_char,
                        case_insensitive,
                    )),
                    nullable,
                ))
            }
            Expr::BinaryExpr(_) => {
                internal_err!("BinaryExpr is coerced in coerce_expr_inner")
            }
            Expr::Between(Between {
                expr,
                negated,
                low,
                high,
            }) => {
                let child_need = need.at_least_type();
                let (expr, expr_meta) = self.coerce_expr_inner(*expr, child_need)?;
                let (low, low_meta) = self.coerce_expr_inner(*low, child_need)?;
                let (Some(expr_meta), Some(low_meta)) = (expr_meta, low_meta) else {
                    return internal_err!("coerce_expr_inner returned no type");
                };
                let expr_type = expr_meta.data_type();
                let low_type = low_meta.data_type();
                let low_coerced_type = comparison_coercion_with_session_timezone(
                    expr_type,
                    low_type,
                    self.session_time_zone,
                )
                .ok_or_else(|| {
                    internal_datafusion_err!(
                        "Failed to coerce types {expr_type} and {low_type} in BETWEEN expression"
                    )
                })?;
                let (high, high_meta) = self.coerce_expr_inner(*high, child_need)?;
                let Some(high_meta) = high_meta else {
                    return internal_err!("coerce_expr_inner returned no type");
                };
                let high_type = high_meta.data_type();
                let coercion_type = comparison_coercion_with_session_timezone(
                    &low_coerced_type,
                    high_type,
                    self.session_time_zone,
                )
                .ok_or_else(|| {
                    internal_datafusion_err!(
                        "Failed to coerce types {expr_type}, {low_type} and {high_type} in BETWEEN expression"
                    )
                })?;
                let compared_with_float = [&expr.data, &low.data, &high.data]
                    .into_iter()
                    .any(|operand| has_float(operand, self.schema));
                let cast = |operand, operand_type| {
                    cast_comparison_operand(
                        operand,
                        operand_type,
                        &coercion_type,
                        compared_with_float,
                    )
                };
                Ok(boolean(Expr::Between(Between::new(
                    Box::new(cast(expr.data, &expr_type)?),
                    negated,
                    Box::new(cast(low.data, &low_type)?),
                    Box::new(cast(high.data, &high_type)?),
                ))))
            }
            Expr::InList(InList {
                expr,
                list,
                negated,
            }) => {
                let child_need = need.at_least_type();
                let (expr, expr_meta) = self.coerce_expr_inner(*expr, child_need)?;
                let Some(expr_meta) = expr_meta else {
                    return internal_err!("coerce_expr_inner returned no type");
                };
                let mut coerced_list = Vec::with_capacity(list.len());
                let mut list_data_types = Vec::with_capacity(list.len());
                let mut compared_with_float = has_float(&expr.data, self.schema);
                for list_expr in list {
                    let (list_expr, list_dt) = self.coerce_typed(list_expr)?;
                    compared_with_float =
                        compared_with_float || has_float(&list_expr.data, self.schema);
                    coerced_list.push(list_expr.data);
                    list_metas.push(list_meta);
                }
                let expr_data_type = expr_meta.data_type();
                let result_type = list_metas.iter().try_fold(
                    expr_data_type.clone(),
                    |coerced_type, list_meta| {
                        comparison_coercion_with_session_timezone(
                            &coerced_type,
                            list_meta.data_type(),
                            self.session_time_zone,
                        )
                    },
                );
                match result_type {
                    None => plan_err!(
                        "Can not find compatible types to compare {expr_data_type} with [{}]",
                        list_metas.iter().map(|m| m.data_type()).join(", ")
                    ),
                    Some(coerced_type) => {
                        let cast_expr = cast_comparison_operand(
                            expr.data,
                            &expr_data_type,
                            &coerced_type,
                            compared_with_float,
                        )?;
                        let cast_list_expr = coerced_list
                            .into_iter()
                            .zip(list_data_types.iter())
                            .map(|(list_expr, list_dt)| {
                                cast_comparison_operand(
                                    list_expr,
                                    list_dt,
                                    &coerced_type,
                                    compared_with_float,
                                )
                            })
                            .collect::<Result<Vec<_>>>()?;
                        let nullable = if need == CoerceNeed::Field {
                            const MAX_INSPECT_LIMIT: usize = 6;
                            let mut any_nullable = false;
                            for meta in std::iter::once(&expr_meta)
                                .chain(&list_metas)
                                .take(MAX_INSPECT_LIMIT)
                            {
                                if meta.clone().into_field()?.is_nullable() {
                                    any_nullable = true;
                                    break;
                                }
                            }
                            any_nullable || list_metas.len() + 1 > MAX_INSPECT_LIMIT
                        } else {
                            false
                        };
                        Ok(boolean(
                            Expr::InList(InList::new(
                                Box::new(cast_expr),
                                cast_list_expr,
                                negated,
                            )),
                            nullable,
                        ))
                    }
                }
            }
            Expr::Case(case) => {
                let (case, meta) = coerce_case(case, self, need)?;
                Ok((Transformed::yes(Expr::Case(case)), meta))
            }
            Expr::ScalarFunction(_) => {
                internal_err!("ScalarFunction is coerced in coerce_expr_inner")
            }
            Expr::AggregateFunction(expr::AggregateFunction {
                func,
                params:
                    AggregateFunctionParams {
                        args,
                        distinct,
                        filter,
                        order_by,
                        null_treatment,
                    },
            }) => {
                let (new_args, post_fields) =
                    self.coerce_udf_args(args, func.as_ref(), false, need.needs_value())?;
                let filter = self.coerce_filter(filter)?;
                let order_by = order_by
                    .map_elements(|c| self.coerce_expr_transformed(c))?
                    .data;

                let new_expr = Expr::AggregateFunction(expr::AggregateFunction::new_udf(
                    func,
                    new_args,
                    distinct,
                    filter,
                    order_by,
                    null_treatment,
                ));
                let meta = if need.needs_value() {
                    let Expr::AggregateFunction(ref agg) = new_expr else {
                        unreachable!()
                    };
                    Some(CoercedMeta::Field(agg.func.return_field(&post_fields)?))
                } else {
                    None
                };
                Ok((Transformed::yes(new_expr), meta))
            }
            Expr::WindowFunction(window_fun) => {
                let WindowFunction {
                    fun,
                    params:
                        expr::WindowFunctionParams {
                            args,
                            partition_by,
                            order_by,
                            window_frame,
                            filter,
                            null_treatment,
                            distinct,
                        },
                } = *window_fun;
                let (args, post_fields) = match &fun {
                    expr::WindowFunctionDefinition::AggregateUDF(udf) => self
                        .coerce_udf_args(args, udf.as_ref(), false, need.needs_value())?,
                    expr::WindowFunctionDefinition::WindowUDF(udf) => self
                        .coerce_udf_args(args, udf.as_ref(), false, need.needs_value())?,
                };
                let partition_by = partition_by
                    .map_elements(|c| self.coerce_expr_transformed(c))?
                    .data;
                let order_by = order_by
                    .map_elements(|c| self.coerce_expr_transformed(c))?
                    .data;
                let filter = self.coerce_filter(filter)?;

                let window_frame =
                    coerce_window_frame(window_frame, self.schema, &order_by)?;

                let new_expr = Expr::from(WindowFunction {
                    fun,
                    params: expr::WindowFunctionParams {
                        args,
                        partition_by,
                        order_by,
                        window_frame,
                        filter,
                        null_treatment,
                        distinct,
                    },
                });
                let meta = if need.needs_value() {
                    let Expr::WindowFunction(ref wf) = new_expr else {
                        unreachable!()
                    };
                    let field = match &wf.fun {
                        expr::WindowFunctionDefinition::AggregateUDF(udaf) => {
                            udaf.return_field(&post_fields)?
                        }
                        expr::WindowFunctionDefinition::WindowUDF(udwf) => {
                            let (_, schema_name) = new_expr.qualified_name();
                            window_udf_output_field(udwf, &post_fields, &schema_name)?
                        }
                    };
                    Some(CoercedMeta::Field(field))
                } else {
                    None
                };
                Ok((Transformed::yes(new_expr), meta))
            }
            Expr::HigherOrderFunction(HigherOrderFunction { func, args }) => {
                let mut coerced_args = Vec::with_capacity(args.len());
                let mut current_fields = Vec::with_capacity(args.len());
                for arg in args {
                    match arg {
                        Expr::Lambda(lambda) => {
                            let body = self.coerce_expr_transformed(*lambda.body)?.data;
                            let coerced_lambda = Expr::Lambda(expr::Lambda {
                                params: lambda.params,
                                body: Box::new(body),
                            });
                            let body_field = match &coerced_lambda {
                                Expr::Lambda(l) => {
                                    to_unnamed_field(&l.body, self.schema)?
                                        .renamed(&coerced_lambda.qualified_name().1)
                                }
                                _ => unreachable!(),
                            };
                            current_fields.push(ValueOrLambda::Lambda(body_field));
                            coerced_args.push(coerced_lambda);
                        }
                        other => {
                            let (expr, field) = self.coerce_field(other)?;
                            current_fields.push(ValueOrLambda::Value(field));
                            coerced_args.push(expr.data);
                        }
                    }
                }

                let new_fields = value_fields_with_higher_order_udf_and_lambdas(
                    &current_fields,
                    func.as_ref(),
                )?;

                let new_args = coerced_args
                    .into_iter()
                    .zip(current_fields)
                    .zip(new_fields)
                    .map(
                        |((arg, current_field), new_field)| match (
                            current_field,
                            new_field,
                        ) {
                            (ValueOrLambda::Lambda(_), ValueOrLambda::Lambda(_)) => {
                                Ok(arg)
                            }
                            (
                                ValueOrLambda::Value(current),
                                ValueOrLambda::Value(new),
                            ) => cast_to_with_type(
                                arg,
                                current.data_type(),
                                new.data_type(),
                            ),
                            (ValueOrLambda::Lambda(_), ValueOrLambda::Value(_)) => {
                                internal_err!(
                                    "value_fields_with_higher_order_udf returned a value for a lambda argument"
                                )
                            }
                            (ValueOrLambda::Value(_), ValueOrLambda::Lambda(_)) => {
                                internal_err!(
                                    "value_fields_with_higher_order_udf returned a lambda for a value argument"
                                )
                            }
                        },
                    )
                    .collect::<Result<_>>()?;

                resolve_fallback(Expr::HigherOrderFunction(HigherOrderFunction::new(
                    func, new_args,
                )))
            }

            Expr::Alias(Alias {
                expr,
                relation,
                name,
                metadata,
            }) => {
                let (child, child_meta) = self.coerce_expr_inner(*expr, need)?;
                let meta = match (need, child_meta, metadata.as_ref()) {
                    (CoerceNeed::None, _, _) => None,
                    (CoerceNeed::Field, Some(m), Some(alias_meta)) => {
                        let field = m.into_field()?;
                        let mut combined = FieldMetadata::from(field.metadata());
                        combined.extend(alias_meta.clone());
                        Some(CoercedMeta::Field(field.with_field_metadata(&combined)))
                    }
                    (_, m, _) => m,
                };
                let alias = child.update_data(|expr| {
                    Expr::Alias(Alias {
                        expr: Box::new(expr),
                        relation,
                        name,
                        metadata,
                    })
                });
                Ok((alias, meta))
            }
            Expr::Cast(Cast { expr, field }) => {
                let (child, child_meta) = self.coerce_expr_inner(*expr, need)?;
                let meta = match (need, child_meta) {
                    (CoerceNeed::None, _) => None,
                    (CoerceNeed::Type, _) => {
                        Some(CoercedMeta::Type(field.data_type().clone()))
                    }
                    (CoerceNeed::Field, Some(m)) => Some(CoercedMeta::Field(
                        cast_output_field(&m.into_field()?, &field, false),
                    )),
                    (CoerceNeed::Field, None) => {
                        return internal_err!("coerce_expr_inner returned no field");
                    }
                };
                let cast = child.update_data(|expr| {
                    Expr::Cast(Cast {
                        expr: Box::new(expr),
                        field,
                    })
                });
                Ok((cast, meta))
            }
            Expr::TryCast(TryCast { expr, field }) => {
                let (child, child_meta) = self.coerce_expr_inner(*expr, need)?;
                let meta = match (need, child_meta) {
                    (CoerceNeed::None, _) => None,
                    (CoerceNeed::Type, _) => {
                        Some(CoercedMeta::Type(field.data_type().clone()))
                    }
                    (CoerceNeed::Field, Some(m)) => Some(CoercedMeta::Field(
                        cast_output_field(&m.into_field()?, &field, true),
                    )),
                    (CoerceNeed::Field, None) => {
                        return internal_err!("coerce_expr_inner returned no field");
                    }
                };
                let cast = child.update_data(|expr| {
                    Expr::TryCast(TryCast {
                        expr: Box::new(expr),
                        field,
                    })
                });
                Ok((cast, meta))
            }
            Expr::IsNull(expr) => {
                let child = self.coerce_expr_transformed(*expr)?;
                Ok(boolean(Expr::IsNull(Box::new(child.data)), false))
            }
            Expr::IsNotNull(expr) => {
                let child = self.coerce_expr_transformed(*expr)?;
                Ok(boolean(Expr::IsNotNull(Box::new(child.data)), false))
            }
            // Computing the type or field of these leaf/simple variants is O(1).
            Expr::Column(_)
            | Expr::ScalarVariable(_, _)
            | Expr::Literal(_, _)
            | Expr::GroupingSet(_)
            | Expr::Placeholder(_)
            | Expr::OuterReferenceColumn(_, _)
            | Expr::Lambda(_)
            | Expr::LambdaVariable(_) => {
                let coerced = expr.map_children(|c| self.coerce_expr_transformed(c))?;
                resolve_fallback(coerced.data)
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CoerceNeed {
    None,
    Type,
    Field,
}

impl CoerceNeed {
    fn needs_value(self) -> bool {
        self != Self::None
    }

    fn at_least_type(self) -> Self {
        match self {
            Self::Field => Self::Field,
            Self::None | Self::Type => Self::Type,
        }
    }
}

#[derive(Debug, Clone)]
enum CoercedMeta {
    Type(DataType),
    Field(FieldRef),
}

impl CoercedMeta {
    fn data_type(&self) -> &DataType {
        match self {
            Self::Type(dt) => dt,
            Self::Field(field) => field.data_type(),
        }
    }

    fn into_data_type(self) -> DataType {
        match self {
            Self::Type(dt) => dt,
            Self::Field(field) => field.data_type().clone(),
        }
    }

    fn into_field(self) -> Result<FieldRef> {
        match self {
            Self::Type(_) => internal_err!("coerce_expr_inner returned no field"),
            Self::Field(field) => Ok(field),
        }
    }
}

/// Transform a schema to use non-view types for Utf8View and BinaryView
fn transform_schema_to_nonview(dfschema: &DFSchemaRef) -> Option<Result<DFSchema>> {
    let metadata = dfschema.as_arrow().metadata.clone();
    let mut transformed = false;

    let (qualifiers, transformed_fields): (Vec<Option<TableReference>>, Vec<Arc<Field>>) =
        dfschema
            .iter()
            .map(|(qualifier, field)| match field.data_type() {
                DataType::Utf8View => {
                    transformed = true;
                    (
                        qualifier.cloned() as Option<TableReference>,
                        Arc::new(Field::new(
                            field.name(),
                            DataType::LargeUtf8,
                            field.is_nullable(),
                        )),
                    )
                }
                DataType::BinaryView => {
                    transformed = true;
                    (
                        qualifier.cloned() as Option<TableReference>,
                        Arc::new(Field::new(
                            field.name(),
                            DataType::LargeBinary,
                            field.is_nullable(),
                        )),
                    )
                }
                _ => (
                    qualifier.cloned() as Option<TableReference>,
                    Arc::clone(field),
                ),
            })
            .unzip();

    if !transformed {
        return None;
    }

    let schema = Schema::new_with_metadata(transformed_fields, metadata);
    Some(DFSchema::from_field_specific_qualified_schema(
        qualifiers,
        &Arc::new(schema),
    ))
}

/// Casts the given `value` to `target_type`. Note that this function
/// only considers `Null` or `Utf8` values.
fn coerce_scalar(target_type: &DataType, value: &ScalarValue) -> Result<ScalarValue> {
    match value {
        // Coerce Utf8 values:
        ScalarValue::Utf8(Some(val)) => {
            ScalarValue::try_from_string(val.clone(), target_type)
        }
        s => {
            if s.is_null() {
                // Coerce `Null` values:
                ScalarValue::try_from(target_type)
            } else {
                // Values except `Utf8`/`Null` variants already have the right type
                // (casted before) since we convert `sqlparser` outputs to `Utf8`
                // for all possible cases. Therefore, we return a clone here.
                Ok(s.clone())
            }
        }
    }
}

/// This function coerces `value` to `target_type` in a range-aware fashion.
/// If the coercion is successful, we return an `Ok` value with the result.
/// If the coercion fails because `target_type` is not wide enough (i.e. we
/// can not coerce to `target_type`, but we can to a wider type in the same
/// family), we return a `Null` value of this type to signal this situation.
/// Downstream code uses this signal to treat these values as *unbounded*.
fn coerce_scalar_range_aware(
    target_type: &DataType,
    value: &ScalarValue,
) -> Result<ScalarValue> {
    coerce_scalar(target_type, value).or_else(|err| {
        // If type coercion fails, check if the largest type in family works:
        if let Some(largest_type) = get_widest_type_in_family(target_type) {
            coerce_scalar(largest_type, value).map_or_else(
                |_| exec_err!("Cannot cast {value} to {target_type}"),
                |_| ScalarValue::try_from(target_type),
            )
        } else {
            Err(err)
        }
    })
}

/// This function returns the widest type in the family of `given_type`.
/// If the given type is already the widest type, it returns `None`.
/// For example, if `given_type` is `Int8`, it returns `Int64`.
fn get_widest_type_in_family(given_type: &DataType) -> Option<&DataType> {
    match given_type {
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 => Some(&DataType::UInt64),
        DataType::Int8 | DataType::Int16 | DataType::Int32 => Some(&DataType::Int64),
        DataType::Float16 | DataType::Float32 => Some(&DataType::Float64),
        _ => None,
    }
}

/// Coerces the given (window frame) `bound` to `target_type`.
fn coerce_frame_bound(
    target_type: &DataType,
    bound: WindowFrameBound,
) -> Result<WindowFrameBound> {
    match bound {
        WindowFrameBound::Preceding(v) => {
            coerce_scalar_range_aware(target_type, &v).map(WindowFrameBound::Preceding)
        }
        WindowFrameBound::CurrentRow => Ok(WindowFrameBound::CurrentRow),
        WindowFrameBound::Following(v) => {
            coerce_scalar_range_aware(target_type, &v).map(WindowFrameBound::Following)
        }
    }
}

/// The type that RANGE frame offsets are coerced to for an ORDER BY column of
/// `col_type`, or `None` if there is no offset type to coerce to (the column
/// type has no arithmetic). `None` does not mean the type is unusable in a
/// RANGE frame: a free frame has no offsets, see `supports_free_range_frame`.
fn extract_window_frame_target_type(col_type: &DataType) -> Option<DataType> {
    if col_type.is_numeric()
        || col_type.is_string()
        || col_type.is_binary()
        || col_type.is_null()
        || matches!(
            col_type,
            DataType::List(_)
                | DataType::LargeList(_)
                | DataType::FixedSizeList(_, _)
                | DataType::Boolean
                | DataType::Time32(_)
                | DataType::Time64(_)
        )
    {
        Some(col_type.clone())
    } else if is_datetime(col_type) {
        Some(DataType::Interval(IntervalUnit::MonthDayNano))
    } else if let DataType::Dictionary(_, value_type) = col_type {
        extract_window_frame_target_type(value_type)
    } else if let DataType::RunEndEncoded(_, value_type) = col_type {
        extract_window_frame_target_type(value_type.data_type())
    } else {
        None
    }
}

/// Whether a free RANGE frame (all bounds `UNBOUNDED` or `CURRENT ROW`) can
/// run over an ORDER BY column of `col_type` even though the type has no
/// arithmetic for finite offsets.
///
/// This fallback admits durations and intervals, including encoded values.
/// Admission remains conservative: Arrow peer comparison also supports nested
/// types, but admitting structs and maps requires separate validation.
fn supports_free_range_frame(col_type: &DataType) -> bool {
    match col_type {
        DataType::Duration(_) | DataType::Interval(_) => true,
        DataType::Dictionary(_, value_type) => supports_free_range_frame(value_type),
        DataType::RunEndEncoded(_, value_type) => {
            supports_free_range_frame(value_type.data_type())
        }
        _ => false,
    }
}

/// Whether `col_type` is a list, possibly behind dictionary or run-end
/// encoding. Free-range fallback still excludes lists conservatively, although
/// Arrow can now find peers for supported list keys.
fn is_list_type(col_type: &DataType) -> bool {
    match col_type {
        DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(_, _) => {
            true
        }
        DataType::Dictionary(_, value_type) => is_list_type(value_type),
        DataType::RunEndEncoded(_, value_type) => is_list_type(value_type.data_type()),
        _ => false,
    }
}

/// Errors if any ORDER BY expression has a type not supported in a free RANGE
/// frame: a type with neither an offset target nor support in the free-range
/// fallback, or a list (see `is_list_type`). These conservative admission rules
/// can be relaxed separately from the nested peer-comparison fix.
fn check_free_range_order_by_types(
    expressions: &[Sort],
    schema: &DFSchema,
) -> Result<()> {
    for sort in expressions {
        let t = sort.expr.get_type(schema)?;
        let supported = supports_free_range_frame(&t)
            || (extract_window_frame_target_type(&t).is_some() && !is_list_type(&t));
        if !supported {
            return plan_err!(
                "RANGE window frames are not supported for ORDER BY type {t}"
            );
        }
    }
    Ok(())
}

// Coerces the given `window_frame` to use appropriate natural types.
// For example, ROWS and GROUPS frames use `UInt64` during calculations.
fn coerce_window_frame(
    window_frame: WindowFrame,
    schema: &DFSchema,
    expressions: &[Sort],
) -> Result<WindowFrame> {
    let mut window_frame = window_frame;
    let target_type = match window_frame.units {
        WindowFrameUnits::Range => {
            let current_types = expressions
                .first()
                .map(|s| s.expr.get_type(schema))
                .transpose()?;
            if let Some(col_type) = current_types {
                let target_type = match extract_window_frame_target_type(&col_type) {
                    Some(target_type) => {
                        if window_frame.free_range() {
                            // The first key established the target type above, but
                            // every later key also participates in peer comparison.
                            check_free_range_order_by_types(&expressions[1..], schema)?;
                        }
                        target_type
                    }
                    // A free range frame has no offsets to coerce. Check whether
                    // its ORDER BY types are supported by the free-range fallback.
                    None if window_frame.free_range() => {
                        check_free_range_order_by_types(expressions, schema)?;
                        return Ok(window_frame);
                    }
                    None => {
                        return plan_err!(
                            "RANGE window frames are not supported for ORDER BY type {col_type}"
                        );
                    }
                };
                // A finite offset bound (e.g. `5 PRECEDING`) is computed as
                // `current_value ± offset`, so it is only meaningful for target
                // types that support arithmetic. Other orderable target types can
                // still use free range frames, whose bounds require comparison only.
                // REE arrays are not supported by arrow's numeric kernesl.
                // Tracked at https://github.com/apache/arrow-rs/issues/10891).
                let supports_offset_arithmetic =
                    !matches!(col_type, DataType::RunEndEncoded(_, _))
                        && (target_type.is_numeric() || is_interval(&target_type));
                if !supports_offset_arithmetic && !window_frame.free_range() {
                    return plan_err!(
                        "RANGE with offset PRECEDING/FOLLOWING is not supported for ORDER BY type {target_type}"
                    );
                }
                target_type
            } else {
                return internal_err!("ORDER BY column cannot be empty");
            }
        }
        WindowFrameUnits::Rows | WindowFrameUnits::Groups => DataType::UInt64,
    };
    window_frame.start_bound =
        coerce_frame_bound(&target_type, window_frame.start_bound)?;
    window_frame.end_bound = coerce_frame_bound(&target_type, window_frame.end_bound)?;
    Ok(window_frame)
}

/// Returns `expressions` coerced to types compatible with
/// `signature`, if possible.
///
/// See the module level documentation for more detail on coercion.
fn coerce_arguments_for_signature<F: UDFCoercionExt>(
    expressions: Vec<Expr>,
    schema: &DFSchema,
    func: &F,
) -> Result<Vec<Expr>> {
    let fields = coerced_argument_fields(&expressions, schema, func)?;

    expressions
        .into_iter()
        .zip(fields)
        .map(|(expr, (current, coerced))| {
            cast_to_with_type(expr, current.data_type(), coerced.data_type())
        })
        .collect()
}

/// Coerces scalar function arguments while materializing successful implicit
/// casts of literals. This preserves the literal for subsequent calls to
/// `return_field_from_args` without treating user-written `Cast` or `TryCast`
/// expressions as scalar arguments.
fn coerce_scalar_function_arguments_for_signature<F: UDFCoercionExt>(
    expressions: Vec<Expr>,
    schema: &DFSchema,
    func: &F,
) -> Result<Vec<Expr>> {
    let fields = coerced_argument_fields(&expressions, schema, func)?;

    expressions
        .into_iter()
        .zip(fields)
        .map(|(expr, (current, coerced))| {
            coerce_scalar_function_argument(expr, &current, &coerced)
        })
        .collect()
}

/// Returns each argument's current field paired with the field that `func`'s
/// signature coerces it to.
fn coerced_argument_fields<F: UDFCoercionExt>(
    expressions: &[Expr],
    schema: &DFSchema,
    func: &F,
) -> Result<Vec<(FieldRef, FieldRef)>> {
    let current_fields = expressions
        .iter()
        .map(|e| e.to_field(schema).map(|(_, f)| f))
        .collect::<Result<Vec<_>>>()?;

    let coerced_fields = fields_with_udf(&current_fields, func)?;
    Ok(current_fields.into_iter().zip(coerced_fields).collect())
}

/// Casts an operand of a comparison to `target_type`.
///
/// A `CAST` of a `Float64` literal to a decimal scales the binary value of the
/// float: at scale 15, `1234567.89` becomes `1234567.889999999795200`, which
/// does not equal a decimal column value `1234567.89`. So a `Float64` literal
/// compared with a decimal becomes instead the decimal written by its shortest
/// round-trip representation: `1234567.89` becomes `1234567.890000000000000`.
///
/// The literal keeps the `CAST`:
/// - if its shortest representation has more than 15 significant digits. A
///   number written with at most 15 significant digits is its own shortest
///   representation (`DBL_DIG`), but from 16 digits the two can differ:
///   `999999999999999.875` is written `999999999999999.9`
/// - if the decimal does not fit `target_type`, for example
///   `0.1234567890123456`, with 16 fractional digits, at scale 15
/// - if `compared_with_float`, that is if another operand of the comparison has
///   a float inside (see [`has_float`])
fn cast_comparison_operand(
    expr: Expr,
    this_type: &DataType,
    target_type: &DataType,
    compared_with_float: bool,
) -> Result<Expr> {
    if !compared_with_float
        && let Expr::Literal(value, metadata) = &expr
        && let Some(decimal) = float_to_exact_decimal(value, target_type)
    {
        // The `CAST` this replaces drops the extension type of the float
        let metadata = metadata.clone().map(|metadata| {
            let mut metadata = metadata.into_inner();
            metadata.remove(EXTENSION_TYPE_NAME_KEY);
            metadata.remove(EXTENSION_TYPE_METADATA_KEY);
            FieldMetadata::from(metadata)
        });
        return Ok(Expr::Literal(decimal, metadata));
    }
    cast_to_with_type(expr, this_type, target_type)
}

/// Returns true if `expr` has a float inside, other than a `Float64` literal on
/// its own.
///
/// A float compared with a decimal is cast from its binary value: with a
/// `DOUBLE` column `f` holding `1234567.89` and a decimal column `d`, both
/// `f IN (1234567.89, d)` and `CASE WHEN f > 0 THEN f ELSE d END = 1234567.89`
/// cast `f` to `1234567.889999999795200`. A literal compared with it must keep
/// its `CAST` to stay equal to it. This also keeps the `CAST` when the float is
/// rounded first, as in `CAST(f AS DECIMAL(10, 2)) = 1234567.89`.
fn has_float(expr: &Expr, schema: &DFSchema) -> bool {
    if matches!(expr, Expr::Literal(ScalarValue::Float64(_), _)) {
        return false;
    }
    expr.exists(|e| {
        Ok(e.get_type(schema).map_or(true, |data_type| {
            let value_type = match &data_type {
                DataType::Dictionary(_, value_type) => value_type,
                DataType::RunEndEncoded(_, values) => values.data_type(),
                data_type => data_type,
            };
            value_type.is_floating()
        }))
    })
    .unwrap_or(true)
}

fn float_to_exact_decimal(
    value: &ScalarValue,
    target_type: &DataType,
) -> Option<ScalarValue> {
    let (DataType::Decimal32(_, scale)
    | DataType::Decimal64(_, scale)
    | DataType::Decimal128(_, scale)
    | DataType::Decimal256(_, scale)) = target_type
    else {
        return None;
    };
    let ScalarValue::Float64(Some(v)) = value else {
        return None;
    };
    if !v.is_finite() {
        return None;
    }
    // `Display` writes the shortest representation that parses back to the
    // same float, without an exponent
    let text = v.to_string();
    let significant_digits = text.replace(['-', '.'], "").trim_matches('0').len();
    let fraction_digits = text.split_once('.').map_or(0, |(_, digits)| digits.len());
    if significant_digits > 15 || fraction_digits > usize::try_from(*scale).ok()? {
        return None;
    }
    // `parse_decimal` fails if the integer digits exceed the precision
    match *target_type {
        DataType::Decimal32(precision, scale) => {
            parse_decimal::<Decimal32Type>(&text, precision, scale)
                .ok()
                .map(|value| ScalarValue::Decimal32(Some(value), precision, scale))
        }
        DataType::Decimal64(precision, scale) => {
            parse_decimal::<Decimal64Type>(&text, precision, scale)
                .ok()
                .map(|value| ScalarValue::Decimal64(Some(value), precision, scale))
        }
        DataType::Decimal128(precision, scale) => {
            parse_decimal::<Decimal128Type>(&text, precision, scale)
                .ok()
                .map(|value| ScalarValue::Decimal128(Some(value), precision, scale))
        }
        DataType::Decimal256(precision, scale) => {
            parse_decimal::<Decimal256Type>(&text, precision, scale)
                .ok()
                .map(|value| ScalarValue::Decimal256(Some(value), precision, scale))
        }
        _ => None,
    }
}

fn coerce_scalar_function_argument(
    expr: Expr,
    current_field: &FieldRef,
    target_field: &FieldRef,
) -> Result<Expr> {
    let data_type = target_field.data_type();
    if current_field.data_type() == data_type {
        return Ok(expr);
    }

    let expr = match expr {
        Expr::Literal(value, metadata) => {
            if let Ok(value) = value.cast_to(data_type) {
                let metadata = if current_field.data_type().is_null() {
                    None
                } else {
                    metadata.map(|_| FieldMetadata::new_from_field(target_field))
                };
                return Ok(Expr::Literal(value, metadata));
            }
            // A failed value cast remains an expression cast so execution produces the
            // same error as before. Since it is no longer a literal at the coerced type,
            // it is reported as `None` in `ReturnFieldArgs::scalar_arguments`.
            cast_to_with_type(
                Expr::Literal(value, metadata),
                current_field.data_type(),
                data_type,
            )?
        }
        expr => cast_to_with_type(expr, current_field.data_type(), data_type)?,
    };

    let untyped_null_with_metadata =
        current_field.data_type().is_null() && !current_field.metadata().is_empty();
    if !has_extension_type_metadata(target_field.metadata())
        && !untyped_null_with_metadata
    {
        return Ok(expr);
    }

    let cast_field =
        if target_field.name().is_empty() && target_field.metadata().is_empty() {
            // Prevent `Cast` output field derivation from misclassifying an explicit
            // empty-metadata target on an untyped NULL source as a type-only cast.
            Arc::new(target_field.as_ref().clone().with_name("null"))
        } else {
            Arc::clone(target_field)
        };

    Ok(match expr {
        Expr::Cast(cast) => Expr::Cast(Cast::new_from_field(cast.expr, cast_field)),
        // `cast_to_with_type` rewrites a scalar subquery's inner projection with a type-only
        // cast rather than returning `Expr::Cast`, which strips its extension keys.
        expr @ Expr::ScalarSubquery(_) => {
            Expr::Cast(Cast::new_from_field(Box::new(expr), cast_field))
        }
        expr => expr,
    })
}

fn coerce_case(
    case: Case,
    rewriter: &TypeCoercionRewriter,
    need: CoerceNeed,
) -> Result<(Case, Option<CoercedMeta>)> {
    // Given expressions like:
    //
    // CASE a1
    //   WHEN a2 THEN b1
    //   WHEN a3 THEN b2
    //   ELSE b3
    // END
    //
    // or:
    //
    // CASE
    //   WHEN x1 THEN b1
    //   WHEN x2 THEN b2
    //   ELSE b3
    // END
    //
    // Then all aN (a1, a2, a3) must be converted to a common data type in the first example
    // (case-when expression coercion)
    //
    // All xN (x1, x2) must be converted to a boolean data type in the second example
    // (when-boolean expression coercion)
    //
    // And all bN (b1, b2, b3) must be converted to a common data type in both examples
    // (then-else expression coercion)
    //
    // If any fail to find and cast to a common/specific data type, will return error
    //
    // Note that case-when and when-boolean expression coercions are mutually exclusive
    // Only one or the other can occur for a case expression, whilst then-else expression coercion will always occur

    let coerce_optional = |expr: Option<Box<Expr>>| {
        expr.map(|expr| rewriter.coerce_typed(*expr).map(|(e, dt)| (e.data, dt)))
            .transpose()
            .map(Option::unzip)
    };

    let (case_expr, case_type) = coerce_optional(case.expr)?;
    let mut compared_with_float = case_expr
        .as_ref()
        .is_some_and(|case_expr| has_float(case_expr, rewriter.schema));

    let branch_need = need.at_least_type();
    let mut when_then_exprs = Vec::with_capacity(case.when_then_expr.len());
    let mut when_types = Vec::with_capacity(case.when_then_expr.len());
    let mut then_metas = Vec::with_capacity(case.when_then_expr.len());
    for (when, then) in case.when_then_expr {
        let (when, when_dt) = rewriter.coerce_typed(*when)?;
        let (then, then_dt) = rewriter.coerce_typed(*then)?;
        compared_with_float =
            compared_with_float || has_float(&when.data, rewriter.schema);
        when_then_exprs.push((when.data, then.data));
        when_types.push(when_dt);
        then_metas.push(then_meta);
    }

    let (else_expr, else_meta) = case
        .else_expr
        .map(|expr| {
            let (e, meta) = rewriter.coerce_expr_inner(*expr, branch_need)?;
            let Some(meta) = meta else {
                return internal_err!("coerce_expr_inner returned no type");
            };
            Ok((e.data, meta))
        })
        .transpose()?
        .unzip();

    let then_types: Vec<DataType> =
        then_metas.iter().map(|m| m.data_type().clone()).collect();
    let else_type = else_meta.as_ref().map(|m| m.data_type());

    // find common coercible types
    let case_when_coerce_type = case_type
        .as_ref()
        .map(|case_type| {
            let coerced_type = when_types.iter().try_fold(
                case_type.clone(),
                |coerced_type, when_type| {
                    comparison_coercion_with_session_timezone(
                        &coerced_type,
                        when_type,
                        rewriter.session_time_zone,
                    )
                },
            );
            coerced_type.ok_or_else(|| {
                plan_datafusion_err!(
                    "Failed to coerce case ({case_type}) and when ({}) \
                     to common types in CASE WHEN expression",
                    when_types.iter().join(", ")
                )
            })
        })
        .transpose()?;
    let then_else_coerce_type =
        get_coerce_type_for_case_expression(&then_types, else_type).ok_or_else(|| {
            if let Some(else_type) = else_type {
                plan_datafusion_err!(
                    "Failed to coerce then ({}) and else ({else_type}) \
                     to common types in CASE WHEN expression",
                    then_types.iter().join(", ")
                )
            } else {
                plan_datafusion_err!(
                    "Failed to coerce then ({}) and else (None) \
                     to common types in CASE WHEN expression",
                    then_types.iter().join(", ")
                )
            }
        })?;

    // do cast if found common coercible types
    let case_expr = case_expr
        .zip(case_when_coerce_type.as_ref())
        .zip(case_type.as_ref())
        .map(|((case_expr, coercible_type), orig_type)| {
            cast_comparison_operand(
                case_expr,
                orig_type,
                coercible_type,
                compared_with_float,
            )
        })
        .transpose()?
        .map(Box::new);
    let mut branch_fields = Vec::with_capacity(if need == CoerceNeed::Field {
        then_metas.len() + usize::from(else_meta.is_some())
    } else {
        0
    });
    let cast_branch_field = |meta: CoercedMeta, casted: &Expr| -> Result<FieldRef> {
        let field = meta.into_field()?;
        if field.data_type() != &then_else_coerce_type && matches!(casted, Expr::Cast(_))
        {
            let target = Arc::new(Field::new("", then_else_coerce_type.clone(), true));
            Ok(cast_output_field(&field, &target, false))
        } else if field.data_type() != &then_else_coerce_type {
            Ok(Arc::new(
                field
                    .as_ref()
                    .clone()
                    .with_data_type(then_else_coerce_type.clone()),
            ))
        } else {
            Ok(field)
        }
    };
    let when_then = when_then_exprs
        .into_iter()
        .zip(when_types.iter().zip(then_metas))
        .map(|((when, then), (orig_when_type, then_meta))| {
            let when_type = case_when_coerce_type.as_ref().unwrap_or(&DataType::Boolean);
            let when = cast_comparison_operand(
                when,
                orig_when_type,
                when_type,
                compared_with_float,
            )
            .map_err(|e| {
                DataFusionError::Context(
                    format!(
                        "WHEN expressions in CASE couldn't be \
                         converted to common type ({when_type})"
                    ),
                    Box::new(e),
                )
            })?;
            let then = cast_to_with_type(then, orig_then_type, &then_else_coerce_type)?;
            Ok((Box::new(when), Box::new(then)))
        })
        .collect::<Result<Vec<_>>>()?;
    let else_expr = else_expr
        .zip(else_meta)
        .map(|(expr, else_meta)| {
            let casted =
                cast_to_with_type(expr, else_meta.data_type(), &then_else_coerce_type)?;
            if need == CoerceNeed::Field {
                branch_fields.push(cast_branch_field(else_meta, &casted)?);
            }
            Ok::<_, DataFusionError>(Box::new(casted))
        })
        .transpose()?;

    let new_case = Case::new(case_expr, when_then, else_expr);
    let meta = match need {
        CoerceNeed::None => None,
        CoerceNeed::Type => Some(CoercedMeta::Type(then_else_coerce_type)),
        CoerceNeed::Field => Some(CoercedMeta::Field(case_output_field(
            &new_case,
            rewriter.schema,
            then_else_coerce_type,
            &branch_fields,
        )?)),
    };

    Ok((new_case, meta))
}

/// Get a common schema that is compatible with all inputs of UNION.
///
/// This method presumes that the wildcard expansion is unneeded, or has already
/// been applied.
///
/// ## Schema and Field Handling in Union Coercion
///
/// **Processing order**: The function starts with the base schema (first input) and then
/// processes remaining inputs sequentially, with later inputs taking precedence in merging.
///
/// **Schema-level metadata merging**: Later schemas take precedence for duplicate keys.
///
/// **Field-level metadata merging**: Later fields take precedence for duplicate metadata keys,
/// except the extension type keys (`ARROW:extension:name` and `ARROW:extension:metadata`):
/// those come only from inputs whose type already equals the coerced type, because
/// coercion casts the other inputs and the cast drops their extension type.
///
/// **Type coercion precedence**: The coerced type is determined by iteratively applying
/// `type_union_coercion()` between the accumulated type and each new input's type. The
/// result follows the input order, which can matter for dictionary and nested types.
///
/// **Nullability merging**: Nullability is accumulated using logical OR (`||`).
/// Once any input field is nullable, the result field becomes nullable permanently.
/// Later inputs can make a field nullable but cannot make it non-nullable.
///
/// **Field precedence**: Field names come from the first (base) schema, but the field properties
/// (nullability and field-level metadata) have later schemas taking precedence.
///
/// **Example**:
/// ```sql
/// SELECT a, b FROM table1  -- a: Int32, metadata {"source": "t1"}, nullable=false
/// UNION
/// SELECT a, b FROM table2  -- a: Int64, metadata {"source": "t2"}, nullable=true
/// UNION
/// SELECT a, b FROM table3  -- a: Int32, metadata {"encoding": "utf8"}, nullable=false
/// -- Result:
/// -- a: Int64 (from type coercion), nullable=true (from table2),
/// -- metadata: {"source": "t2", "encoding": "utf8"} (later inputs take precedence)
/// ```
///
/// **Precedence Summary**:
/// - **Datatypes**: Folded in input order using `type_union_coercion()`
/// - **Nullability**: Later inputs can add nullability but cannot remove it (logical OR)
/// - **Metadata**: Later inputs take precedence for same keys (HashMap::extend semantics),
///   except extension type keys, which come only from inputs already of the coerced type
pub fn coerce_union_schema(inputs: &[Arc<LogicalPlan>]) -> Result<DFSchema> {
    let Some(first) = inputs.first() else {
        return plan_err!("UNION requires at least one input");
    };
    coerce_union_schema_with_schema(inputs, first.schema())
}

fn coerce_union_schema_with_schema(
    inputs: &[Arc<LogicalPlan>],
    base_schema: &DFSchemaRef,
) -> Result<DFSchema> {
    for (i, plan) in inputs.iter().enumerate() {
        if plan.schema().fields().len() != base_schema.fields().len() {
            return plan_err!(
                "Union schemas have different number of fields: \
                query 1 has {} fields whereas query {} has {} fields",
                base_schema.fields().len(),
                i + 1,
                plan.schema().fields().len()
            );
        }
    }

    let all_schemas = std::iter::once(base_schema)
        .chain(inputs.iter().map(|p| p.schema()))
        .collect::<Vec<_>>();

    let union_qualified_fields = base_schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, field)| {
            // The stored schema may already contain an inferred common type. Feeding
            // it back into coercion can change the result, notably for dictionaries.
            let input_fields: Vec<&Field> = inputs
                .iter()
                .map(|plan| plan.schema().field(i).as_ref())
                .collect();

            let datatype = coerce_union_type(input_fields.iter().copied())?;
            let nullable = field.is_nullable()
                || inputs
                    .iter()
                    .any(|plan| plan.schema().field(i).is_nullable());
            let mut metadata = merge_metadata_for_union(
                all_schemas.iter().map(|schema| schema.field(i).metadata()),
            );
            // Coercion casts each input not stored as `datatype`, and the cast
            // drops its extension type, so only the other inputs can supply it.
            // Anything else differs from the physical union's schema (#26915).
            for key in [EXTENSION_TYPE_NAME_KEY, EXTENSION_TYPE_METADATA_KEY] {
                metadata.remove(key);
                if let Some(value) = input_fields
                    .iter()
                    .rev()
                    .filter(|f| f.data_type() == &datatype)
                    .find_map(|f| f.metadata().get(key))
                {
                    metadata.insert(key, value.clone());
                }
            }
            let mut field = Field::new(field.name().clone(), datatype, nullable);
            field.set_metadata(metadata);
            Ok((None, field.into()))
        })
        .collect::<Result<Vec<_>>>()?;

    let metadata =
        merge_metadata_for_union(all_schemas.iter().map(|schema| schema.metadata()));
    DFSchema::new_with_metadata(union_qualified_fields, metadata)
}

/// See `<https://github.com/apache/datafusion/pull/2108>`
fn project_with_column_index(
    expr: Vec<Expr>,
    input: Arc<LogicalPlan>,
    schema: DFSchemaRef,
) -> Result<LogicalPlan> {
    let alias_expr = expr
        .into_iter()
        .enumerate()
        .map(|(i, e)| match e {
            Expr::Alias(Alias { ref name, .. }) if name != schema.field(i).name() => {
                Ok(e.unalias().alias(schema.field(i).name()))
            }
            Expr::Column(Column {
                relation: _,
                ref name,
                spans: _,
            }) if name != schema.field(i).name() => Ok(e.alias(schema.field(i).name())),
            Expr::Alias { .. } | Expr::Column { .. } => Ok(e),
            _ => Ok(e.alias(schema.field(i).name())),
        })
        .collect::<Result<Vec<_>>>()?;

    Projection::try_new_with_schema(alias_expr, input, schema)
        .map(LogicalPlan::Projection)
}

/// Coerces a multi-column `(a, b, ...) IN (SELECT x, y, ...)`.
///
/// Each tuple element and the subquery column at the same position are cast
/// to their common comparison type, like the single-column form does for its
/// one pair.
fn coerce_multi_column_in_subquery(
    func: ScalarFunction,
    subquery: Subquery,
    schema: &DFSchema,
    session_time_zone: Option<&str>,
) -> Result<(Expr, Subquery)> {
    let subquery_schema = Arc::clone(subquery.subquery.schema());
    let mut common_types = Vec::with_capacity(func.args.len());
    let mut args = Vec::with_capacity(func.args.len());
    for (arg, field) in func.args.into_iter().zip(subquery_schema.fields()) {
        let expr_type = arg.get_type(schema)?;
        let subquery_type = field.data_type();
        let common_type = comparison_coercion_with_session_timezone(
            &expr_type,
            subquery_type,
            session_time_zone,
        )
        .ok_or(plan_datafusion_err!(
            "expr type {expr_type} can't cast to {subquery_type} in InSubquery"
        ))?;
        args.push(cast_comparison_operand(
            arg,
            &expr_type,
            &common_type,
            false,
        )?);
        common_types.push(common_type);
    }
    Ok((
        Expr::ScalarFunction(ScalarFunction::new_udf(func.func, args)),
        cast_subquery_columns(subquery, &common_types)?,
    ))
}

#[cfg(test)]
mod test {

    use std::sync::Arc;

    use arrow::datatypes::DataType::Utf8;
    use arrow::datatypes::{DataType, Field, Metadata, Schema, SchemaBuilder, TimeUnit};
    use insta::assert_snapshot;

    use crate::analyzer::type_coercion::{TypeCoercion, TypeCoercionRewriter};
    use crate::analyzer::{Analyzer, AnalyzerRule};
    use crate::assert_analyzed_plan_with_config_eq_snapshot;
    use datafusion_common::config::ConfigOptions;
    use datafusion_common::metadata::FieldMetadata;
    use datafusion_common::{
        DFSchema, DFSchemaRef, Result, ScalarValue, Spans, TableReference,
    };
    use datafusion_expr::expr::{
        self, InSubquery, Like, ScalarFunction, SetComparison, SetQuantifier,
    };
    use datafusion_expr::logical_plan::{EmptyRelation, Projection, Sort, table_scan};
    use datafusion_expr::test::function_stub::avg_udaf;
    use datafusion_expr::{
        AccumulatorFactoryFunction, AggregateUDF, BinaryExpr, Case, ColumnarValue, Expr,
        ExprSchemable, Filter, Limit, LogicalPlan, Operator, ScalarFunctionArgs,
        ScalarUDF, ScalarUDFImpl, Signature, SimpleAggregateUDF, Subquery, Union,
        Volatility, cast, col, create_udaf, grouping_set, is_true, lit,
        lit_with_metadata, placeholder,
    };
    use datafusion_functions_aggregate::average::AvgAccumulator;

    fn coerce_case_expression(
        case: Case,
        schema: &DFSchema,
        session_time_zone: Option<&str>,
    ) -> Result<Case> {
        let rewriter =
            TypeCoercionRewriter::new(schema).with_session_time_zone(session_time_zone);
        let (coerced, _) = super::coerce_case(case, &rewriter, super::CoerceNeed::None)?;
        Ok(coerced)
    }

    fn empty() -> Arc<LogicalPlan> {
        Arc::new(LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(DFSchema::empty()),
        }))
    }

    fn empty_with_type(data_type: DataType) -> Arc<LogicalPlan> {
        Arc::new(LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(
                DFSchema::from_unqualified_fields(
                    vec![Field::new("a", data_type, true)].into(),
                    std::collections::HashMap::new(),
                )
                .unwrap(),
            ),
        }))
    }

    macro_rules! assert_analyzed_plan_eq {
        (
            $plan: expr,
            @ $expected: literal $(,)?
        ) => {{
            let options = ConfigOptions::default();
            let rule = Arc::new(TypeCoercion::new());
            assert_analyzed_plan_with_config_eq_snapshot!(
                options,
                rule,
                $plan,
                @ $expected,
            )
            }};
    }

    macro_rules! coerce_on_output_if_viewtype {
        (
            $is_viewtype: expr,
            $plan: expr,
            @ $expected: literal $(,)?
        ) => {{
            let mut options = ConfigOptions::default();
            // coerce on output
            if $is_viewtype {options.optimizer.expand_views_at_output = true;}
            let rule = Arc::new(TypeCoercion::new());

            assert_analyzed_plan_with_config_eq_snapshot!(
                options,
                rule,
                $plan,
                @ $expected,
            )
        }};
    }

    fn assert_type_coercion_error(
        plan: LogicalPlan,
        expected_substr: &str,
    ) -> Result<()> {
        let options = ConfigOptions::default();
        let analyzer = Analyzer::with_rules(vec![Arc::new(TypeCoercion::new())]);

        match analyzer.execute_and_check(plan, &options, |_, _| {}) {
            Ok(succeeded_plan) => {
                panic!(
                    "Expected a type coercion error, but analysis succeeded: \n{succeeded_plan:#?}"
                );
            }
            Err(e) => {
                let msg = e.to_string();
                assert!(
                    msg.contains(expected_substr),
                    "Error did not contain expected substring.\n  expected to find: `{expected_substr}`\n  actual error: `{msg}`"
                );
            }
        }

        Ok(())
    }

    #[test]
    fn untyped_limit_parameter_remains_inferable_after_coercion() -> Result<()> {
        let plan = LogicalPlan::Limit(Limit {
            input: empty(),
            fetch: Some(Box::new(placeholder("$1"))),
            skip: None,
        });
        let analyzed = TypeCoercion::new().analyze(plan, &ConfigOptions::default())?;

        assert_eq!(analyzed.get_parameter_types()?["$1"], Some(DataType::Int64));
        Ok(())
    }

    #[test]
    fn simple_case() -> Result<()> {
        let expr = col("a").lt(lit(2_u32));
        let empty = empty_with_type(DataType::Float64);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: a < CAST(UInt32(2) AS Float64)
          EmptyRelation: rows=0
        "
        )
    }

    #[test]
    fn negative_expr_wrapped_by_is_null_errors() -> Result<()> {
        let predicate = Expr::IsNull(Box::new(Expr::Negative(Box::new(lit("a")))));
        let plan = LogicalPlan::Filter(Filter::try_new(predicate, empty())?);

        assert_type_coercion_error(
            plan,
            "Negation only supports numeric, interval and timestamp types",
        )
    }

    #[test]
    fn union_schema_validates_input_shapes() -> Result<()> {
        use super::coerce_union_schema;
        assert!(coerce_union_schema(&[]).is_err());
        let input = empty_with_type(DataType::Int32);
        let schema = coerce_union_schema(&[Arc::clone(&input)])?;
        assert_eq!(schema.field(0).data_type(), &DataType::Int32);
        let incompatible_width = empty();
        assert!(coerce_union_schema(&[input, incompatible_width]).is_err());
        Ok(())
    }

    #[test]
    fn test_coerce_union() -> Result<()> {
        let left_plan = Arc::new(LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(
                DFSchema::try_from_qualified_schema(
                    TableReference::full("datafusion", "test", "foo"),
                    &Schema::new(vec![Field::new("a", DataType::Int32, false)]),
                )
                .unwrap(),
            ),
        }));
        let right_plan = Arc::new(LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(
                DFSchema::try_from_qualified_schema(
                    TableReference::full("datafusion", "test", "foo"),
                    &Schema::new(vec![Field::new("a", DataType::Int64, false)]),
                )
                .unwrap(),
            ),
        }));
        let union = LogicalPlan::Union(Union::try_new_with_loose_types(vec![
            left_plan, right_plan,
        ])?);
        let analyzed_union = Analyzer::with_rules(vec![Arc::new(TypeCoercion::new())])
            .execute_and_check(union, &ConfigOptions::default(), |_, _| {})?;
        let top_level_plan = LogicalPlan::Projection(Projection::try_new(
            vec![col("a")],
            Arc::new(analyzed_union),
        )?);

        assert_analyzed_plan_eq!(
            top_level_plan,
            @r"
        Projection: a
          Union
            Projection: CAST(datafusion.test.foo.a AS Int64) AS a
              EmptyRelation: rows=0
            EmptyRelation: rows=0
        "
        )
    }

    #[test]
    fn coerce_union_schema_extension_type() -> Result<()> {
        use super::coerce_union_schema;
        use arrow_schema::extension::EXTENSION_TYPE_NAME_KEY;
        let input = |data_type: DataType, extension: Option<&str>| {
            let mut field = Field::new("c", data_type, true);
            if let Some(extension) = extension {
                field = field.with_metadata(std::collections::HashMap::from([(
                    EXTENSION_TYPE_NAME_KEY.to_string(),
                    extension.to_string(),
                )]));
            }
            DFSchema::from_unqualified_fields(
                vec![field].into(),
                std::collections::HashMap::new(),
            )
            .map(|schema| {
                Arc::new(LogicalPlan::EmptyRelation(EmptyRelation {
                    produce_one_row: false,
                    schema: Arc::new(schema),
                }))
            })
        };

        // No input stores arrow.uuid as Binary, so the result drops it
        let schema = coerce_union_schema(&[
            input(DataType::FixedSizeBinary(16), Some("arrow.uuid"))?,
            input(DataType::Binary, None)?,
        ])?;
        assert_eq!(schema.field(0).data_type(), &DataType::Binary);
        assert_eq!(schema.field(0).extension_type_name(), None);

        // Inputs already stored as the coerced type keep their extension type
        let schema = coerce_union_schema(&[
            input(DataType::FixedSizeBinary(16), Some("arrow.uuid"))?,
            input(DataType::FixedSizeBinary(16), Some("arrow.uuid"))?,
        ])?;
        assert_eq!(schema.field(0).extension_type_name(), Some("arrow.uuid"));
        Ok(())
    }

    #[test]
    fn merge_into_resolves_and_coerces_target_and_source_columns() -> Result<()> {
        use datafusion_expr::dml::{
            MergeIntoAction, MergeIntoClause, MergeIntoClauseKind, MergeIntoOp,
        };
        use datafusion_expr::logical_plan::table_scan;
        use datafusion_expr::{DmlStatement, WriteOp};

        // Target table `target(id: UInt32)`.
        let target_table_name = TableReference::bare("target");
        let target_arrow_schema =
            Schema::new(vec![Field::new("id", DataType::UInt32, false)]);
        let target_plan =
            table_scan(Some(target_table_name.clone()), &target_arrow_schema, None)?
                .build()?;
        let target_source = match &target_plan {
            LogicalPlan::TableScan(ts) => Arc::clone(&ts.source),
            _ => unreachable!("table_scan() always builds a TableScan"),
        };

        // Source plan `source(id: Int64)` — deliberately a different numeric
        // type than `target.id` so the `ON` comparison needs a CAST.
        let source_arrow_schema =
            Schema::new(vec![Field::new("id", DataType::Int64, false)]);
        let source_plan =
            table_scan(Some("source"), &source_arrow_schema, None)?.build()?;

        // `ON target.id = source.id`. Resolving `target.id` requires the
        // target schema to be visible to the analyzer, which only sees
        // `plan.inputs()` (the source plan) by default.
        let on = col("target.id").eq(col("source.id"));
        let merge_op = MergeIntoOp::new(
            "target",
            on,
            vec![
                MergeIntoClause {
                    kind: MergeIntoClauseKind::Matched,
                    predicate: None,
                    action: MergeIntoAction::Update(vec![(
                        "id".to_string(),
                        col("source.id"),
                    )]),
                },
                MergeIntoClause {
                    kind: MergeIntoClauseKind::NotMatched,
                    predicate: None,
                    action: MergeIntoAction::Insert {
                        columns: vec!["id".to_string()],
                        values: vec![col("source.id")],
                    },
                },
            ],
        );
        let plan = LogicalPlan::Dml(DmlStatement::new(
            target_table_name,
            target_source,
            WriteOp::MergeInto(Box::new(merge_op)),
            Arc::new(source_plan),
        ));

        let analyzed = Analyzer::with_rules(vec![Arc::new(TypeCoercion::new())])
            .execute_and_check(plan, &ConfigOptions::default(), |_, _| {})?;
        let LogicalPlan::Dml(dml) = analyzed else {
            panic!("expected Dml");
        };
        let WriteOp::MergeInto(merge_op) = dml.op else {
            panic!("expected MergeInto");
        };
        assert_eq!(
            merge_op.on.to_string(),
            "CAST(target.id AS Int64) = source.id"
        );
        let MergeIntoAction::Update(assignments) = &merge_op.clauses[0].action else {
            panic!("expected UPDATE");
        };
        assert_eq!(assignments[0].1.to_string(), "CAST(source.id AS UInt32)");
        let MergeIntoAction::Insert { values, .. } = &merge_op.clauses[1].action else {
            panic!("expected INSERT");
        };
        assert_eq!(values[0].to_string(), "CAST(source.id AS UInt32)");
        Ok(())
    }

    #[test]
    fn coerce_utf8view_output() -> Result<()> {
        // Plan A
        // scenario: outermost utf8view projection
        let expr = col("a");
        let empty = empty_with_type(DataType::Utf8View);
        let plan = LogicalPlan::Projection(Projection::try_new(
            vec![expr.clone()],
            Arc::clone(&empty),
        )?);

        // Plan A: no coerce
        coerce_on_output_if_viewtype!(
            false,
            plan.clone(),
            @r"
        Projection: a
          EmptyRelation: rows=0
        "
        )?;

        // Plan A: coerce requested: Utf8View => LargeUtf8
        coerce_on_output_if_viewtype!(
            true,
            plan.clone(),
            @r"
        Projection: CAST(a AS LargeUtf8) AS a
          EmptyRelation: rows=0
        "
        )?;

        // Plan B
        // scenario: outermost bool projection
        let bool_expr = col("a").lt(lit("foo"));
        let bool_plan = LogicalPlan::Projection(Projection::try_new(
            vec![bool_expr],
            Arc::clone(&empty),
        )?);
        // Plan B: no coerce
        coerce_on_output_if_viewtype!(
            false,
            bool_plan.clone(),
            @r#"
        Projection: a < CAST(Utf8("foo") AS Utf8View)
          EmptyRelation: rows=0
        "#
        )?;

        // Plan B: coerce requested: no coercion applied
        coerce_on_output_if_viewtype!(
            true,
            bool_plan,
            @r#"
        Projection: a < CAST(Utf8("foo") AS Utf8View)
          EmptyRelation: rows=0
        "#
        )?;

        // Plan C
        // scenario: with a non-projection root logical plan node
        let sort_expr = expr.sort(true, true);
        let sort_plan = LogicalPlan::Sort(Sort {
            expr: vec![sort_expr],
            input: Arc::new(plan),
            fetch: None,
        });

        // Plan C: no coerce
        coerce_on_output_if_viewtype!(
            false,
            sort_plan.clone(),
            @r"
        Sort: a ASC NULLS FIRST
          Projection: a
            EmptyRelation: rows=0
        "
        )?;

        // Plan C: coerce requested: Utf8View => LargeUtf8
        coerce_on_output_if_viewtype!(
            true,
            sort_plan.clone(),
            @r"
        Projection: CAST(a AS LargeUtf8) AS a
          Sort: a ASC NULLS FIRST
            Projection: a
              EmptyRelation: rows=0
        "
        )?;

        // Plan D
        // scenario: two layers of projections with view types
        let plan = LogicalPlan::Projection(Projection::try_new(
            vec![col("a")],
            Arc::new(sort_plan),
        )?);
        // Plan D: no coerce
        coerce_on_output_if_viewtype!(
            false,
            plan.clone(),
            @r"
        Projection: a
          Sort: a ASC NULLS FIRST
            Projection: a
              EmptyRelation: rows=0
        "
        )?;
        // Plan B: coerce requested: Utf8View => LargeUtf8 only on outermost
        coerce_on_output_if_viewtype!(
            true,
            plan.clone(),
            @r"
        Projection: CAST(a AS LargeUtf8) AS a
          Sort: a ASC NULLS FIRST
            Projection: a
              EmptyRelation: rows=0
        "
        )?;

        Ok(())
    }

    #[test]
    fn coerce_binaryview_output() -> Result<()> {
        // Plan A
        // scenario: outermost binaryview projection
        let expr = col("a");
        let empty = empty_with_type(DataType::BinaryView);
        let plan = LogicalPlan::Projection(Projection::try_new(
            vec![expr.clone()],
            Arc::clone(&empty),
        )?);

        // Plan A: no coerce
        coerce_on_output_if_viewtype!(
            false,
            plan.clone(),
            @r"
        Projection: a
          EmptyRelation: rows=0
        "
        )?;

        // Plan A: coerce requested: BinaryView => LargeBinary
        coerce_on_output_if_viewtype!(
            true,
            plan.clone(),
            @r"
        Projection: CAST(a AS LargeBinary) AS a
          EmptyRelation: rows=0
        "
        )?;

        // Plan B
        // scenario: outermost bool projection
        let bool_expr = col("a").lt(lit(vec![8, 1, 8, 1]));
        let bool_plan = LogicalPlan::Projection(Projection::try_new(
            vec![bool_expr],
            Arc::clone(&empty),
        )?);

        // Plan B: no coerce
        coerce_on_output_if_viewtype!(
            false,
            bool_plan.clone(),
            @r#"
        Projection: a < CAST(Binary("8,1,8,1") AS BinaryView)
          EmptyRelation: rows=0
        "#
        )?;

        // Plan B: coerce requested: no coercion applied
        coerce_on_output_if_viewtype!(
            true,
            bool_plan.clone(),
            @r#"
        Projection: a < CAST(Binary("8,1,8,1") AS BinaryView)
          EmptyRelation: rows=0
        "#
        )?;

        // Plan C
        // scenario: with a non-projection root logical plan node
        let sort_expr = expr.sort(true, true);
        let sort_plan = LogicalPlan::Sort(Sort {
            expr: vec![sort_expr],
            input: Arc::new(plan),
            fetch: None,
        });

        // Plan C: no coerce
        coerce_on_output_if_viewtype!(
            false,
            sort_plan.clone(),
            @r"
        Sort: a ASC NULLS FIRST
          Projection: a
            EmptyRelation: rows=0
        "
        )?;
        // Plan C: coerce requested: BinaryView => LargeBinary
        coerce_on_output_if_viewtype!(
            true,
            sort_plan.clone(),
            @r"
        Projection: CAST(a AS LargeBinary) AS a
          Sort: a ASC NULLS FIRST
            Projection: a
              EmptyRelation: rows=0
        "
        )?;

        // Plan D
        // scenario: two layers of projections with view types
        let plan = LogicalPlan::Projection(Projection::try_new(
            vec![col("a")],
            Arc::new(sort_plan),
        )?);

        // Plan D: no coerce
        coerce_on_output_if_viewtype!(
            false,
            plan.clone(),
            @r"
        Projection: a
          Sort: a ASC NULLS FIRST
            Projection: a
              EmptyRelation: rows=0
        "
        )?;

        // Plan B: coerce requested: BinaryView => LargeBinary only on outermost
        coerce_on_output_if_viewtype!(
            true,
            plan.clone(),
            @r"
        Projection: CAST(a AS LargeBinary) AS a
          Sort: a ASC NULLS FIRST
            Projection: a
              EmptyRelation: rows=0
        "
        )?;

        Ok(())
    }

    #[test]
    fn nested_case() -> Result<()> {
        let expr = col("a").lt(lit(2_u32));
        let empty = empty_with_type(DataType::Float64);

        let plan = LogicalPlan::Projection(Projection::try_new(
            vec![expr.clone().or(expr)],
            empty,
        )?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: a < CAST(UInt32(2) AS Float64) OR a < CAST(UInt32(2) AS Float64)
          EmptyRelation: rows=0
        "
        )
    }

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct TestScalarUDF {
        signature: Signature,
    }

    impl ScalarUDFImpl for TestScalarUDF {
        fn name(&self) -> &str {
            "TestScalarUDF"
        }

        fn signature(&self) -> &Signature {
            &self.signature
        }

        fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
            Ok(Utf8)
        }

        fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
            Ok(ColumnarValue::Scalar(ScalarValue::from("a")))
        }
    }

    #[derive(Debug, Hash, PartialEq, Eq)]
    struct TestArrayElementUDF;

    impl ScalarUDFImpl for TestArrayElementUDF {
        fn name(&self) -> &str {
            "TestArrayElementUDF"
        }

        fn signature(&self) -> &Signature {
            static SIGNATURE: std::sync::LazyLock<Signature> =
                std::sync::LazyLock::new(|| {
                    Signature::array_and_index(Volatility::Immutable)
                });
            &SIGNATURE
        }

        fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
            Ok(Utf8)
        }

        fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
            Ok(ColumnarValue::Scalar(ScalarValue::from("a")))
        }
    }

    #[test]
    fn scalar_udf() -> Result<()> {
        let empty = empty();

        let udf = ScalarUDF::from(TestScalarUDF {
            signature: Signature::uniform(1, vec![DataType::Float32], Volatility::Stable),
        })
        .call(vec![lit(123_i32)]);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![udf], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: TestScalarUDF(Float32(123)) AS TestScalarUDF(Int32(123))
          EmptyRelation: rows=0
        "
        )
    }

    #[test]
    fn scalar_udf_in_grouping_set() -> Result<()> {
        let udf = ScalarUDF::from(TestScalarUDF {
            signature: Signature::uniform(1, vec![DataType::Float32], Volatility::Stable),
        })
        .call(vec![lit(123_i32)]);
        let schema = Schema::new(vec![Field::new("a", Utf8, false)]);
        let plan = table_scan(Some("t"), &schema, None)?
            .aggregate(
                vec![grouping_set(vec![
                    vec![col("t.a"), udf.clone()],
                    vec![udf],
                    vec![],
                ])],
                Vec::<Expr>::new(),
            )?
            .build()?;

        // Each renamed member is aliased to its original name, not the grouping set
        let analyzed = TypeCoercion::new().analyze(plan, &ConfigOptions::default())?;
        assert_snapshot!(
            analyzed,
            @r#"
        Aggregate: groupBy=[[GROUPING SETS ((t.a, TestScalarUDF(Float32(123)) AS TestScalarUDF(Int32(123))), (TestScalarUDF(Float32(123)) AS TestScalarUDF(Int32(123))), ())]], aggr=[[]]
          TableScan: t
        "#
        );

        // A second pass leaves the plan unchanged
        let reanalyzed =
            TypeCoercion::new().analyze(analyzed.clone(), &ConfigOptions::default())?;
        assert_eq!(analyzed, reanalyzed);
        Ok(())
    }

    #[test]
    fn scalar_udf_invalid_input() -> Result<()> {
        let empty = empty();
        let udf = ScalarUDF::from(TestScalarUDF {
            signature: Signature::uniform(1, vec![DataType::Float32], Volatility::Stable),
        })
        .call(vec![lit("Apple")]);
        Projection::try_new(vec![udf], empty)
            .expect_err("Expected an error due to incorrect function input");

        Ok(())
    }

    #[test]
    fn scalar_function() -> Result<()> {
        // test that automatic argument type coercion for scalar functions work
        let empty = empty();
        let lit_expr = lit(10i64);
        let fun = ScalarUDF::new_from_impl(TestScalarUDF {
            signature: Signature::uniform(1, vec![DataType::Float32], Volatility::Stable),
        });
        let scalar_function_expr =
            Expr::ScalarFunction(ScalarFunction::new_udf(Arc::new(fun), vec![lit_expr]));
        let plan = LogicalPlan::Projection(Projection::try_new(
            vec![scalar_function_expr],
            empty,
        )?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: TestScalarUDF(Float32(10)) AS TestScalarUDF(Int64(10))
          EmptyRelation: rows=0
        "
        )
    }

    #[test]
    fn agg_udaf() -> Result<()> {
        let empty = empty();
        let my_avg = create_udaf(
            "MY_AVG",
            vec![DataType::Float64],
            Arc::new(DataType::Float64),
            Volatility::Immutable,
            Arc::new(|_| Ok(Box::<AvgAccumulator>::default())),
            Arc::new(vec![DataType::UInt64, DataType::Float64]),
        );
        let udaf = Expr::AggregateFunction(expr::AggregateFunction::new_udf(
            Arc::new(my_avg),
            vec![lit(10i64)],
            false,
            None,
            vec![],
            None,
        ));
        let plan = LogicalPlan::Projection(Projection::try_new(vec![udaf], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: MY_AVG(CAST(Int64(10) AS Float64))
          EmptyRelation: rows=0
        "
        )
    }

    #[test]
    fn agg_udaf_invalid_input() -> Result<()> {
        let empty = empty();
        let return_type = DataType::Float64;
        let accumulator: AccumulatorFactoryFunction =
            Arc::new(|_| Ok(Box::<AvgAccumulator>::default()));
        let my_avg = AggregateUDF::from(SimpleAggregateUDF::new_with_signature(
            "MY_AVG",
            Signature::uniform(1, vec![DataType::Float64], Volatility::Immutable),
            return_type,
            accumulator,
            vec![
                Field::new("count", DataType::UInt64, true).into(),
                Field::new("avg", DataType::Float64, true).into(),
            ],
        ));
        let udaf = Expr::AggregateFunction(expr::AggregateFunction::new_udf(
            Arc::new(my_avg),
            vec![lit("10")],
            false,
            None,
            vec![],
            None,
        ));

        let err = Projection::try_new(vec![udaf], empty).err().unwrap();
        assert!(
            err.strip_backtrace().starts_with("Error during planning: Failed to coerce arguments to satisfy a call to 'MY_AVG' function: coercion from Utf8 to the signature Uniform(1, [Float64]) failed")
        );
        Ok(())
    }

    #[test]
    fn agg_function_case() -> Result<()> {
        let empty = empty();
        let agg_expr = Expr::AggregateFunction(expr::AggregateFunction::new_udf(
            avg_udaf(),
            vec![lit(12f64)],
            false,
            None,
            vec![],
            None,
        ));
        let plan = LogicalPlan::Projection(Projection::try_new(vec![agg_expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: avg(Float64(12))
          EmptyRelation: rows=0
        "
        )?;

        let empty = empty_with_type(DataType::Int32);
        let agg_expr = Expr::AggregateFunction(expr::AggregateFunction::new_udf(
            avg_udaf(),
            vec![cast(col("a"), DataType::Float64)],
            false,
            None,
            vec![],
            None,
        ));
        let plan = LogicalPlan::Projection(Projection::try_new(vec![agg_expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: avg(CAST(a AS Float64))
          EmptyRelation: rows=0
        "
        )
    }

    #[test]
    fn agg_function_invalid_input_avg() -> Result<()> {
        let empty = empty();
        let agg_expr = Expr::AggregateFunction(expr::AggregateFunction::new_udf(
            avg_udaf(),
            vec![lit("1")],
            false,
            None,
            vec![],
            None,
        ));
        let err = Projection::try_new(vec![agg_expr], empty)
            .err()
            .unwrap()
            .strip_backtrace();
        assert!(
            err.contains("Function 'avg' failed to match any signature"),
            "Err: {err:?}"
        );
        Ok(())
    }

    #[test]
    fn binary_op_date32_op_interval() -> Result<()> {
        // CAST(Utf8("1998-03-18") AS Date32) + IntervalDayTime("...")
        let expr = cast(lit("1998-03-18"), DataType::Date32)
            + lit(ScalarValue::new_interval_dt(123, 456));
        let empty = empty();
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r#"
        Projection: CAST(Utf8("1998-03-18") AS Date32) + IntervalDayTime("IntervalDayTime { days: 123, milliseconds: 456 }")
          EmptyRelation: rows=0
        "#
        )
    }

    #[test]
    fn inlist_case() -> Result<()> {
        // a in (1,4,8), a is int64
        let expr = col("a").in_list(vec![lit(1_i32), lit(4_i8), lit(8_i64)], false);
        let empty = empty_with_type(DataType::Int64);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr], empty)?);
        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: a IN ([CAST(Int32(1) AS Int64), CAST(Int8(4) AS Int64), Int64(8)])
          EmptyRelation: rows=0
        ")?;

        // a in (1,4,8), a is decimal
        let expr = col("a").in_list(vec![lit(1_i32), lit(4_i8), lit(8_i64)], false);
        let empty = Arc::new(LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(DFSchema::from_unqualified_fields(
                vec![Field::new("a", DataType::Decimal128(12, 4), true)].into(),
                std::collections::HashMap::new(),
            )?),
        }));
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr], empty)?);
        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: CAST(a AS Decimal128(24, 4)) IN ([CAST(Int32(1) AS Decimal128(24, 4)), CAST(Int8(4) AS Decimal128(24, 4)), CAST(Int64(8) AS Decimal128(24, 4))])
          EmptyRelation: rows=0
        ")
    }

    #[test]
    fn float32_literal_compared_with_decimal_keeps_cast() -> Result<()> {
        // The shortest text of a `Float32` is not always its value:
        // `1234567.9_f32` is `1234567.875`
        let expr = col("a").eq(lit(1234567.9_f32));
        let empty = empty_with_type(DataType::Decimal128(10, 3));
        let plan = LogicalPlan::Filter(Filter::try_new(expr, empty)?);
        assert_analyzed_plan_eq!(
            plan,
            @r"
        Filter: CAST(a AS Decimal128(14, 7)) = CAST(Float32(1234567.9) AS Decimal128(14, 7))
          EmptyRelation: rows=0
        ")
    }

    #[test]
    fn float32_literal_subject_keeps_float64_literal_cast() -> Result<()> {
        // `1234567.9_f32` is `1234567.875`. Both literals are cast from their
        // binary value, so they stay equal
        let expr =
            lit(1234567.9_f32).in_list(vec![lit(1234567.875_f64), col("a")], false);
        let empty = empty_with_type(DataType::Decimal128(10, 3));
        let plan = LogicalPlan::Filter(Filter::try_new(expr, empty)?);
        assert_analyzed_plan_eq!(
            plan,
            @r"
        Filter: CAST(Float32(1234567.9) AS Decimal128(30, 15)) IN ([CAST(Float64(1234567.875) AS Decimal128(30, 15)), CAST(a AS Decimal128(30, 15))])
          EmptyRelation: rows=0
        ")
    }

    #[test]
    fn float_literal_converted_to_decimal_drops_extension_type() -> Result<()> {
        let metadata = FieldMetadata::from(std::collections::HashMap::from([
            (
                "ARROW:extension:name".to_string(),
                "arrow.opaque".to_string(),
            ),
            ("key".to_string(), "value".to_string()),
        ]));
        let expr = col("a").eq(lit_with_metadata(1234567.89_f64, Some(metadata)));
        let empty = empty_with_type(DataType::Decimal128(10, 2));
        let plan = LogicalPlan::Filter(Filter::try_new(expr, empty)?);
        let plan = TypeCoercion::new().analyze(plan, &ConfigOptions::default())?;
        let LogicalPlan::Filter(Filter { predicate, .. }) = plan else {
            panic!("expected a filter");
        };
        let Expr::BinaryExpr(BinaryExpr { right, .. }) = predicate else {
            panic!("expected a comparison");
        };
        let Expr::Literal(ScalarValue::Decimal128(..), Some(metadata)) = *right else {
            panic!("expected a decimal literal with metadata, got {right}");
        };
        assert_eq!(
            metadata.inner(),
            &Metadata::from([("key".to_string(), "value".to_string())])
        );
        Ok(())
    }

    #[test]
    fn between_case() -> Result<()> {
        let expr = col("a").between(
            lit("2002-05-08"),
            // (cast('2002-05-08' as date) + interval '1 months')
            cast(lit("2002-05-08"), DataType::Date32)
                + lit(ScalarValue::new_interval_ym(0, 1)),
        );
        let empty = empty_with_type(Utf8);
        let plan = LogicalPlan::Filter(Filter::try_new(expr, empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r#"
        Filter: CAST(a AS Date32) BETWEEN CAST(Utf8("2002-05-08") AS Date32) AND CAST(Utf8("2002-05-08") AS Date32) + IntervalYearMonth("1")
          EmptyRelation: rows=0
        "#
        )
    }

    #[test]
    fn between_infer_cheap_type() -> Result<()> {
        let expr = col("a").between(
            // (cast('2002-05-08' as date) + interval '1 months')
            cast(lit("2002-05-08"), DataType::Date32)
                + lit(ScalarValue::new_interval_ym(0, 1)),
            lit("2002-12-08"),
        );
        let empty = empty_with_type(Utf8);
        let plan = LogicalPlan::Filter(Filter::try_new(expr, empty)?);

        // TODO: we should cast col(a).
        assert_analyzed_plan_eq!(
            plan,
            @r#"
        Filter: CAST(a AS Date32) BETWEEN CAST(Utf8("2002-05-08") AS Date32) + IntervalYearMonth("1") AND CAST(Utf8("2002-12-08") AS Date32)
          EmptyRelation: rows=0
        "#
        )
    }

    #[test]
    fn between_null() -> Result<()> {
        let expr = lit(ScalarValue::Null).between(lit(ScalarValue::Null), lit(2i64));
        let empty = empty();
        let plan = LogicalPlan::Filter(Filter::try_new(expr, empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Filter: CAST(NULL AS Int64) BETWEEN CAST(NULL AS Int64) AND Int64(2)
          EmptyRelation: rows=0
        "
        )
    }

    #[test]
    fn is_bool_for_type_coercion() -> Result<()> {
        // is true
        let expr = col("a").is_true();
        let empty = empty_with_type(DataType::Boolean);
        let plan =
            LogicalPlan::Projection(Projection::try_new(vec![expr.clone()], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: a IS TRUE
          EmptyRelation: rows=0
        "
        )?;

        let empty = empty_with_type(DataType::Int64);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr], empty)?);
        assert_type_coercion_error(
            plan,
            "Cannot infer common argument type for comparison operation Int64 IS DISTINCT FROM Boolean",
        )?;

        // is not true
        let expr = col("a").is_not_true();
        let empty = empty_with_type(DataType::Boolean);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: a IS NOT TRUE
          EmptyRelation: rows=0
        "
        )?;

        // is false
        let expr = col("a").is_false();
        let empty = empty_with_type(DataType::Boolean);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: a IS FALSE
          EmptyRelation: rows=0
        "
        )?;

        // is not false
        let expr = col("a").is_not_false();
        let empty = empty_with_type(DataType::Boolean);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: a IS NOT FALSE
          EmptyRelation: rows=0
        "
        )
    }

    #[test]
    fn like_for_type_coercion() -> Result<()> {
        // like : utf8 like "abc"
        let expr = Box::new(col("a"));
        let pattern = Box::new(lit(ScalarValue::new_utf8("abc")));
        let like_expr = Expr::Like(Like::new(false, expr, pattern, None, false));
        let empty = empty_with_type(Utf8);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![like_expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r#"
        Projection: a LIKE Utf8("abc")
          EmptyRelation: rows=0
        "#
        )?;

        let expr = Box::new(col("a"));
        let pattern = Box::new(lit(ScalarValue::Null));
        let like_expr = Expr::Like(Like::new(false, expr, pattern, None, false));
        let empty = empty_with_type(Utf8);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![like_expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: a LIKE CAST(NULL AS Utf8)
          EmptyRelation: rows=0
        "
        )?;

        let expr = Box::new(col("a"));
        let pattern = Box::new(lit(ScalarValue::new_utf8("abc")));
        let like_expr = Expr::Like(Like::new(false, expr, pattern, None, false));
        let empty = empty_with_type(DataType::Int64);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![like_expr], empty)?);
        assert_type_coercion_error(
            plan,
            "There isn't a common type to coerce Int64 and Utf8 in LIKE expression",
        )?;

        // ilike
        let expr = Box::new(col("a"));
        let pattern = Box::new(lit(ScalarValue::new_utf8("abc")));
        let ilike_expr = Expr::Like(Like::new(false, expr, pattern, None, true));
        let empty = empty_with_type(Utf8);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![ilike_expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r#"
        Projection: a ILIKE Utf8("abc")
          EmptyRelation: rows=0
        "#
        )?;

        let expr = Box::new(col("a"));
        let pattern = Box::new(lit(ScalarValue::Null));
        let ilike_expr = Expr::Like(Like::new(false, expr, pattern, None, true));
        let empty = empty_with_type(Utf8);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![ilike_expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: a ILIKE CAST(NULL AS Utf8)
          EmptyRelation: rows=0
        "
        )?;

        let expr = Box::new(col("a"));
        let pattern = Box::new(lit(ScalarValue::new_utf8("abc")));
        let ilike_expr = Expr::Like(Like::new(false, expr, pattern, None, true));
        let empty = empty_with_type(DataType::Int64);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![ilike_expr], empty)?);
        assert_type_coercion_error(
            plan,
            "There isn't a common type to coerce Int64 and Utf8 in ILIKE expression",
        )?;

        Ok(())
    }

    #[test]
    fn similar_to_for_type_coercion() -> Result<()> {
        // similar to : utf8 similar to "abc"
        let expr = Box::new(col("a"));
        let pattern = Box::new(lit(ScalarValue::new_utf8("abc")));
        let similar_to_expr =
            Expr::SimilarTo(Like::new(false, expr, pattern, None, false));
        let empty = empty_with_type(Utf8);
        let plan =
            LogicalPlan::Projection(Projection::try_new(vec![similar_to_expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r#"
        Projection: a SIMILAR TO Utf8("abc")
          EmptyRelation: rows=0
        "#
        )?;

        // NULL pattern is coerced to a typed NULL instead of panicking
        // (https://github.com/apache/datafusion/issues/22886)
        let expr = Box::new(col("a"));
        let pattern = Box::new(lit(ScalarValue::Null));
        let similar_to_expr =
            Expr::SimilarTo(Like::new(false, expr, pattern, None, false));
        let empty = empty_with_type(Utf8);
        let plan =
            LogicalPlan::Projection(Projection::try_new(vec![similar_to_expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: a SIMILAR TO CAST(NULL AS Utf8)
          EmptyRelation: rows=0
        "
        )?;

        // Utf8View value and Utf8 pattern are coerced to Utf8View
        let expr = Box::new(col("a"));
        let pattern = Box::new(lit(ScalarValue::new_utf8("abc")));
        let similar_to_expr =
            Expr::SimilarTo(Like::new(false, expr, pattern, None, false));
        let empty = empty_with_type(DataType::Utf8View);
        let plan =
            LogicalPlan::Projection(Projection::try_new(vec![similar_to_expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r#"
        Projection: a SIMILAR TO CAST(Utf8("abc") AS Utf8View)
          EmptyRelation: rows=0
        "#
        )?;

        // Utf8 value and Utf8View pattern are coerced to Utf8View
        let expr = Box::new(col("a"));
        let pattern = Box::new(lit(ScalarValue::Utf8View(Some("abc".to_string()))));
        let similar_to_expr =
            Expr::SimilarTo(Like::new(false, expr, pattern, None, false));
        let empty = empty_with_type(Utf8);
        let plan =
            LogicalPlan::Projection(Projection::try_new(vec![similar_to_expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r#"
        Projection: CAST(a AS Utf8View) SIMILAR TO Utf8View("abc")
          EmptyRelation: rows=0
        "#
        )?;

        // Dictionary values are coerced to the common regex operand type
        let expr = Box::new(col("a"));
        let pattern = Box::new(lit(ScalarValue::new_utf8("abc")));
        let similar_to_expr =
            Expr::SimilarTo(Like::new(false, expr, pattern, None, false));
        let empty = empty_with_type(DataType::Dictionary(
            Box::new(DataType::Int32),
            Box::new(Utf8),
        ));
        let plan =
            LogicalPlan::Projection(Projection::try_new(vec![similar_to_expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r#"
        Projection: CAST(a AS Utf8) SIMILAR TO Utf8("abc")
          EmptyRelation: rows=0
        "#
        )?;

        // incompatible types are a planning error, not a panic
        let expr = Box::new(col("a"));
        let pattern = Box::new(lit(ScalarValue::new_utf8("abc")));
        let similar_to_expr =
            Expr::SimilarTo(Like::new(false, expr, pattern, None, false));
        let empty = empty_with_type(DataType::Int64);
        let plan =
            LogicalPlan::Projection(Projection::try_new(vec![similar_to_expr], empty)?);
        assert_type_coercion_error(
            plan,
            "There isn't a common type to coerce Int64 and Utf8 in SIMILAR TO expression",
        )?;

        Ok(())
    }

    #[test]
    fn unknown_for_type_coercion() -> Result<()> {
        // unknown
        let expr = col("a").is_unknown();
        let empty = empty_with_type(DataType::Boolean);
        let plan =
            LogicalPlan::Projection(Projection::try_new(vec![expr.clone()], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: a IS UNKNOWN
          EmptyRelation: rows=0
        "
        )?;

        let empty = empty_with_type(Utf8);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr], empty)?);
        assert_type_coercion_error(
            plan,
            "Cannot infer common argument type for comparison operation Utf8 IS DISTINCT FROM Boolean",
        )?;

        // is not unknown
        let expr = col("a").is_not_unknown();
        let empty = empty_with_type(DataType::Boolean);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: a IS NOT UNKNOWN
          EmptyRelation: rows=0
        "
        )
    }

    #[test]
    fn concat_for_type_coercion() -> Result<()> {
        let empty = empty_with_type(Utf8);
        let args = [col("a"), lit("b"), lit(true), lit(false), lit(13)];

        // concat-type signature
        let expr = ScalarUDF::new_from_impl(TestScalarUDF {
            signature: Signature::variadic(vec![Utf8], Volatility::Immutable),
        })
        .call(args.to_vec());
        let plan =
            LogicalPlan::Projection(Projection::try_new(vec![expr], Arc::clone(&empty))?);
        assert_analyzed_plan_eq!(
            plan,
            @r#"
        Projection: TestScalarUDF(a, Utf8("b"), Utf8("true"), Utf8("false"), Utf8("13")) AS TestScalarUDF(a,Utf8("b"),Boolean(true),Boolean(false),Int32(13))
          EmptyRelation: rows=0
        "#
        )
    }

    #[test]
    fn test_type_coercion_rewrite() -> Result<()> {
        // gt
        let schema = Arc::new(DFSchema::from_unqualified_fields(
            vec![Field::new("a", DataType::Int64, true)].into(),
            std::collections::HashMap::new(),
        )?);
        let rewriter = TypeCoercionRewriter::new(&schema);
        let expr = is_true(lit(12i32).gt(lit(13i64)));
        let expected = is_true(cast(lit(12i32), DataType::Int64).gt(lit(13i64)));
        let result = rewriter.coerce_expr(expr)?;
        assert_eq!(expected, result);

        // eq
        let schema = Arc::new(DFSchema::from_unqualified_fields(
            vec![Field::new("a", DataType::Int64, true)].into(),
            std::collections::HashMap::new(),
        )?);
        let rewriter = TypeCoercionRewriter::new(&schema);
        let expr = is_true(lit(12i32).eq(lit(13i64)));
        let expected = is_true(cast(lit(12i32), DataType::Int64).eq(lit(13i64)));
        let result = rewriter.coerce_expr(expr)?;
        assert_eq!(expected, result);

        // lt
        let schema = Arc::new(DFSchema::from_unqualified_fields(
            vec![Field::new("a", DataType::Int64, true)].into(),
            std::collections::HashMap::new(),
        )?);
        let rewriter = TypeCoercionRewriter::new(&schema);
        let expr = is_true(lit(12i32).lt(lit(13i64)));
        let expected = is_true(cast(lit(12i32), DataType::Int64).lt(lit(13i64)));
        let result = rewriter.coerce_expr(expr)?;
        assert_eq!(expected, result);

        Ok(())
    }

    #[test]
    fn binary_op_date32_eq_ts() -> Result<()> {
        let expr = cast(
            lit("1998-03-18"),
            DataType::Timestamp(TimeUnit::Nanosecond, None),
        )
        .eq(cast(lit("1998-03-18"), DataType::Date32));
        let empty = empty();
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r#"
        Projection: CAST(Utf8("1998-03-18") AS Timestamp(ns)) = CAST(CAST(Utf8("1998-03-18") AS Date32) AS Timestamp(ns))
          EmptyRelation: rows=0
        "#
        )
    }

    #[expect(
        clippy::unnecessary_box_returns,
        reason = "`Case` stores boxed expressions, so returning the box reuses the allocation"
    )]
    fn cast_if_not_same_type(
        expr: Box<Expr>,
        data_type: &DataType,
        schema: &DFSchemaRef,
    ) -> Box<Expr> {
        if &expr.get_type(schema).unwrap() != data_type {
            Box::new(cast(*expr, data_type.clone()))
        } else {
            expr
        }
    }

    fn cast_helper(
        case: Case,
        case_when_type: &DataType,
        then_else_type: &DataType,
        schema: &DFSchemaRef,
    ) -> Case {
        let expr = case
            .expr
            .map(|e| cast_if_not_same_type(e, case_when_type, schema));
        let when_then_expr = case
            .when_then_expr
            .into_iter()
            .map(|(when, then)| {
                (
                    cast_if_not_same_type(when, case_when_type, schema),
                    cast_if_not_same_type(then, then_else_type, schema),
                )
            })
            .collect::<Vec<_>>();
        let else_expr = case
            .else_expr
            .map(|e| cast_if_not_same_type(e, then_else_type, schema));

        Case {
            expr,
            when_then_expr,
            else_expr,
        }
    }

    #[test]
    fn test_case_expression_coercion() -> Result<()> {
        let schema = Arc::new(DFSchema::from_unqualified_fields(
            vec![
                Field::new("boolean", DataType::Boolean, true),
                Field::new("integer", DataType::Int32, true),
                Field::new("float", DataType::Float32, true),
                Field::new(
                    "timestamp",
                    DataType::Timestamp(TimeUnit::Nanosecond, None),
                    true,
                ),
                Field::new("date", DataType::Date32, true),
                Field::new(
                    "interval",
                    DataType::Interval(arrow::datatypes::IntervalUnit::MonthDayNano),
                    true,
                ),
                Field::new("binary", DataType::Binary, true),
                Field::new("string", Utf8, true),
                Field::new("decimal", DataType::Decimal128(10, 10), true),
            ]
            .into(),
            std::collections::HashMap::new(),
        )?);

        let case = Case {
            expr: None,
            when_then_expr: vec![
                (Box::new(col("boolean")), Box::new(col("integer"))),
                (Box::new(col("integer")), Box::new(col("float"))),
                (Box::new(col("string")), Box::new(col("string"))),
            ],
            else_expr: None,
        };
        let case_when_common_type = DataType::Boolean;
        let then_else_common_type = Utf8;
        let expected = cast_helper(
            case.clone(),
            &case_when_common_type,
            &then_else_common_type,
            &schema,
        );
        let actual = coerce_case_expression(case, &schema, None)?;
        assert_eq!(expected, actual);

        // CASE string WHEN float/integer/string: comparison coercion
        // prefers numeric, so the common type for the CASE expr and
        // WHEN values is Float32.
        let case = Case {
            expr: Some(Box::new(col("string"))),
            when_then_expr: vec![
                (Box::new(col("float")), Box::new(col("integer"))),
                (Box::new(col("integer")), Box::new(col("float"))),
                (Box::new(col("string")), Box::new(col("string"))),
            ],
            else_expr: Some(Box::new(col("string"))),
        };
        let case_when_common_type = DataType::Float32;
        let then_else_common_type = Utf8;
        let expected = cast_helper(
            case.clone(),
            &case_when_common_type,
            &then_else_common_type,
            &schema,
        );
        let actual = coerce_case_expression(case, &schema, None)?;
        assert_eq!(expected, actual);

        let case = Case {
            expr: Some(Box::new(col("interval"))),
            when_then_expr: vec![
                (Box::new(col("float")), Box::new(col("integer"))),
                (Box::new(col("binary")), Box::new(col("float"))),
                (Box::new(col("string")), Box::new(col("string"))),
            ],
            else_expr: Some(Box::new(col("string"))),
        };
        let err = coerce_case_expression(case, &schema, None).unwrap_err();
        assert_snapshot!(
            err.strip_backtrace(),
            @"Error during planning: Failed to coerce case (Interval(MonthDayNano)) and when (Float32, Binary, Utf8) to common types in CASE WHEN expression"
        );

        let case = Case {
            expr: Some(Box::new(col("string"))),
            when_then_expr: vec![
                (Box::new(col("float")), Box::new(col("date"))),
                (Box::new(col("string")), Box::new(col("float"))),
                (Box::new(col("string")), Box::new(col("binary"))),
            ],
            else_expr: Some(Box::new(col("timestamp"))),
        };
        let err = coerce_case_expression(case, &schema, None).unwrap_err();
        assert_snapshot!(
            err.strip_backtrace(),
            @"Error during planning: Failed to coerce then (Date32, Float32, Binary) and else (Timestamp(ns)) to common types in CASE WHEN expression"
        );

        Ok(())
    }

    macro_rules! test_case_expression {
        ($expr:expr, $when_then:expr, $case_when_type:expr, $then_else_type:expr, $schema:expr) => {
            let case = Case {
                expr: $expr.map(|e| Box::new(col(e))),
                when_then_expr: $when_then,
                else_expr: None,
            };

            let expected =
                cast_helper(case.clone(), &$case_when_type, &$then_else_type, &$schema);

            let actual = coerce_case_expression(case, &$schema, None)?;
            assert_eq!(expected, actual);
        };
    }

    #[test]
    fn tes_case_when_list() -> Result<()> {
        let inner_field = Arc::new(Field::new_list_field(DataType::Int64, true));
        let schema = Arc::new(DFSchema::from_unqualified_fields(
            vec![
                Field::new(
                    "large_list",
                    DataType::LargeList(Arc::clone(&inner_field)),
                    true,
                ),
                Field::new(
                    "fixed_list",
                    DataType::FixedSizeList(Arc::clone(&inner_field), 3),
                    true,
                ),
                Field::new("list", DataType::List(inner_field), true),
            ]
            .into(),
            std::collections::HashMap::new(),
        )?);

        test_case_expression!(
            Some("list"),
            vec![(Box::new(col("large_list")), Box::new(lit("1")))],
            DataType::LargeList(Arc::new(Field::new_list_field(DataType::Int64, true))),
            Utf8,
            schema
        );

        test_case_expression!(
            Some("large_list"),
            vec![(Box::new(col("list")), Box::new(lit("1")))],
            DataType::LargeList(Arc::new(Field::new_list_field(DataType::Int64, true))),
            Utf8,
            schema
        );

        test_case_expression!(
            Some("list"),
            vec![(Box::new(col("fixed_list")), Box::new(lit("1")))],
            DataType::List(Arc::new(Field::new_list_field(DataType::Int64, true))),
            Utf8,
            schema
        );

        test_case_expression!(
            Some("fixed_list"),
            vec![(Box::new(col("list")), Box::new(lit("1")))],
            DataType::List(Arc::new(Field::new_list_field(DataType::Int64, true))),
            Utf8,
            schema
        );

        test_case_expression!(
            Some("fixed_list"),
            vec![(Box::new(col("large_list")), Box::new(lit("1")))],
            DataType::LargeList(Arc::new(Field::new_list_field(DataType::Int64, true))),
            Utf8,
            schema
        );

        test_case_expression!(
            Some("large_list"),
            vec![(Box::new(col("fixed_list")), Box::new(lit("1")))],
            DataType::LargeList(Arc::new(Field::new_list_field(DataType::Int64, true))),
            Utf8,
            schema
        );
        Ok(())
    }

    #[test]
    fn test_then_else_list() -> Result<()> {
        let inner_field = Arc::new(Field::new_list_field(DataType::Int64, true));
        let schema = Arc::new(DFSchema::from_unqualified_fields(
            vec![
                Field::new("boolean", DataType::Boolean, true),
                Field::new(
                    "large_list",
                    DataType::LargeList(Arc::clone(&inner_field)),
                    true,
                ),
                Field::new(
                    "fixed_list",
                    DataType::FixedSizeList(Arc::clone(&inner_field), 3),
                    true,
                ),
                Field::new("list", DataType::List(inner_field), true),
            ]
            .into(),
            std::collections::HashMap::new(),
        )?);

        // large list and list
        test_case_expression!(
            None::<String>,
            vec![
                (Box::new(col("boolean")), Box::new(col("large_list"))),
                (Box::new(col("boolean")), Box::new(col("list")))
            ],
            DataType::Boolean,
            DataType::LargeList(Arc::new(Field::new_list_field(DataType::Int64, true))),
            schema
        );

        test_case_expression!(
            None::<String>,
            vec![
                (Box::new(col("boolean")), Box::new(col("list"))),
                (Box::new(col("boolean")), Box::new(col("large_list")))
            ],
            DataType::Boolean,
            DataType::LargeList(Arc::new(Field::new_list_field(DataType::Int64, true))),
            schema
        );

        // fixed list and list
        test_case_expression!(
            None::<String>,
            vec![
                (Box::new(col("boolean")), Box::new(col("fixed_list"))),
                (Box::new(col("boolean")), Box::new(col("list")))
            ],
            DataType::Boolean,
            DataType::List(Arc::new(Field::new_list_field(DataType::Int64, true))),
            schema
        );

        test_case_expression!(
            None::<String>,
            vec![
                (Box::new(col("boolean")), Box::new(col("list"))),
                (Box::new(col("boolean")), Box::new(col("fixed_list")))
            ],
            DataType::Boolean,
            DataType::List(Arc::new(Field::new_list_field(DataType::Int64, true))),
            schema
        );

        // fixed list and large list
        test_case_expression!(
            None::<String>,
            vec![
                (Box::new(col("boolean")), Box::new(col("fixed_list"))),
                (Box::new(col("boolean")), Box::new(col("large_list")))
            ],
            DataType::Boolean,
            DataType::LargeList(Arc::new(Field::new_list_field(DataType::Int64, true))),
            schema
        );

        test_case_expression!(
            None::<String>,
            vec![
                (Box::new(col("boolean")), Box::new(col("large_list"))),
                (Box::new(col("boolean")), Box::new(col("fixed_list")))
            ],
            DataType::Boolean,
            DataType::LargeList(Arc::new(Field::new_list_field(DataType::Int64, true))),
            schema
        );
        Ok(())
    }

    #[test]
    fn test_map_with_diff_name() -> Result<()> {
        let mut builder = SchemaBuilder::new();
        builder.push(Field::new("key", Utf8, false));
        builder.push(Field::new("value", DataType::Float64, true));
        let struct_fields = builder.finish().fields;

        let fields =
            Field::new("entries", DataType::Struct(struct_fields.clone()), false);
        let map_type_entries = DataType::Map(Arc::new(fields), false);

        let fields = Field::new("key_value", DataType::Struct(struct_fields), false);
        let may_type_custom = DataType::Map(Arc::new(fields), false);

        let expr = col("a").eq(cast(col("a"), may_type_custom));
        let empty = empty_with_type(map_type_entries);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r#"
        Projection: a = CAST(CAST(a AS Map("key_value": non-null Struct("key": non-null Utf8, "value": Float64), unsorted)) AS Map("entries": non-null Struct("key": non-null Utf8, "value": Float64), unsorted))
          EmptyRelation: rows=0
        "#
        )
    }

    #[test]
    fn array_element_preserves_parquet_list_field_name() -> Result<()> {
        let list_type = DataType::List(Arc::new(Field::new(
            "element",
            DataType::Struct(
                vec![
                    Field::new("id", Utf8, true),
                    Field::new("prim", DataType::Boolean, true),
                ]
                .into(),
            ),
            true,
        )));

        let expr = ScalarUDF::from(TestArrayElementUDF).call(vec![col("a"), lit(1_i64)]);
        let empty = empty_with_type(list_type);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r#"
        Projection: TestArrayElementUDF(a, Int64(1))
          EmptyRelation: rows=0
        "#
        )
    }

    #[test]
    fn interval_plus_timestamp() -> Result<()> {
        // SELECT INTERVAL '1' YEAR + '2000-01-01T00:00:00'::timestamp;
        let expr = Expr::BinaryExpr(BinaryExpr::new(
            Box::new(lit(ScalarValue::IntervalYearMonth(Some(12)))),
            Operator::Plus,
            Box::new(cast(
                lit("2000-01-01T00:00:00"),
                DataType::Timestamp(TimeUnit::Nanosecond, None),
            )),
        ));
        let empty = empty();
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r#"
        Projection: IntervalYearMonth("12") + CAST(Utf8("2000-01-01T00:00:00") AS Timestamp(ns))
          EmptyRelation: rows=0
        "#
        )
    }

    #[test]
    fn timestamp_subtract_timestamp() -> Result<()> {
        let expr = Expr::BinaryExpr(BinaryExpr::new(
            Box::new(cast(
                lit("1998-03-18"),
                DataType::Timestamp(TimeUnit::Nanosecond, None),
            )),
            Operator::Minus,
            Box::new(cast(
                lit("1998-03-18"),
                DataType::Timestamp(TimeUnit::Nanosecond, None),
            )),
        ));
        let empty = empty();
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r#"
        Projection: CAST(Utf8("1998-03-18") AS Timestamp(ns)) - CAST(Utf8("1998-03-18") AS Timestamp(ns))
          EmptyRelation: rows=0
        "#
        )
    }

    #[test]
    fn timestamp_subtraction_uses_session_timezone() -> Result<()> {
        let schema = DFSchema::from_unqualified_fields(
            vec![
                Field::new(
                    "tstz",
                    DataType::Timestamp(
                        TimeUnit::Second,
                        Some("America/New_York".into()),
                    ),
                    true,
                ),
                Field::new("ts", DataType::Timestamp(TimeUnit::Nanosecond, None), true),
            ]
            .into(),
            std::collections::HashMap::new(),
        )?;
        let input = Arc::new(LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(schema),
        }));
        let subtract = |left, right| {
            Expr::BinaryExpr(BinaryExpr::new(
                Box::new(col(left)),
                Operator::Minus,
                Box::new(col(right)),
            ))
        };
        let plan = LogicalPlan::Projection(Projection::try_new(
            vec![subtract("tstz", "ts"), subtract("ts", "tstz")],
            input,
        )?);

        let mut options = ConfigOptions::default();
        options.execution.time_zone = Some("+08:00".parse()?);
        let rule = Arc::new(TypeCoercion::new());
        assert_analyzed_plan_with_config_eq_snapshot!(
            options,
            rule,
            plan,
            @r#"
        Projection: CAST(tstz AS Timestamp(ns, "+08:00")) - CAST(ts AS Timestamp(ns, "+08:00")), CAST(ts AS Timestamp(ns, "+08:00")) - CAST(tstz AS Timestamp(ns, "+08:00"))
          EmptyRelation: rows=0
        "#,
        )
    }

    #[test]
    fn in_subquery_cast_subquery() -> Result<()> {
        let empty_int32 = empty_with_type(DataType::Int32);
        let empty_int64 = empty_with_type(DataType::Int64);

        let in_subquery_expr = Expr::InSubquery(InSubquery::new(
            Box::new(col("a")),
            Subquery {
                subquery: empty_int32,
                outer_ref_columns: vec![],
                spans: Spans::new(),
            },
            false,
        ));
        let plan = LogicalPlan::Filter(Filter::try_new(in_subquery_expr, empty_int64)?);
        // add cast for subquery

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Filter: a IN (<subquery>)
          Subquery:
            Projection: CAST(a AS Int64)
              EmptyRelation: rows=0
          EmptyRelation: rows=0
        "
        )
    }

    #[test]
    fn in_subquery_cast_expr() -> Result<()> {
        let empty_int32 = empty_with_type(DataType::Int32);
        let empty_int64 = empty_with_type(DataType::Int64);

        let in_subquery_expr = Expr::InSubquery(InSubquery::new(
            Box::new(col("a")),
            Subquery {
                subquery: empty_int64,
                outer_ref_columns: vec![],
                spans: Spans::new(),
            },
            false,
        ));
        let plan = LogicalPlan::Filter(Filter::try_new(in_subquery_expr, empty_int32)?);

        // add cast for subquery
        assert_analyzed_plan_eq!(
            plan,
            @r"
        Filter: CAST(a AS Int64) IN (<subquery>)
          Subquery:
            EmptyRelation: rows=0
          EmptyRelation: rows=0
        "
        )
    }

    #[test]
    fn in_subquery_cast_all() -> Result<()> {
        let empty_inside = empty_with_type(DataType::Decimal128(10, 5));
        let empty_outside = empty_with_type(DataType::Decimal128(8, 8));

        let in_subquery_expr = Expr::InSubquery(InSubquery::new(
            Box::new(col("a")),
            Subquery {
                subquery: empty_inside,
                outer_ref_columns: vec![],
                spans: Spans::new(),
            },
            false,
        ));
        let plan = LogicalPlan::Filter(Filter::try_new(in_subquery_expr, empty_outside)?);

        // add cast for subquery
        assert_analyzed_plan_eq!(
            plan,
            @r"
        Filter: CAST(a AS Decimal128(13, 8)) IN (<subquery>)
          Subquery:
            Projection: CAST(a AS Decimal128(13, 8))
              EmptyRelation: rows=0
          EmptyRelation: rows=0
        "
        )
    }

    #[test]
    fn in_subquery_struct_literal_tuple() -> Result<()> {
        use arrow::array::{ArrayRef, Int32Array, StructArray};
        use arrow::datatypes::Fields;
        use datafusion_expr::in_subquery;

        let tuple = StructArray::new(
            Fields::from(vec![
                Field::new("c0", DataType::Int32, true),
                Field::new("c1", DataType::Int32, true),
            ]),
            vec![
                Arc::new(Int32Array::from(vec![1])) as ArrayRef,
                Arc::new(Int32Array::from(vec![2])) as ArrayRef,
            ],
            None,
        );
        let subquery = table_scan(
            Some("s"),
            &Schema::new(vec![
                Field::new("x", DataType::Int64, true),
                Field::new("y", DataType::Int64, true),
            ]),
            None,
        )?
        .build()?;
        let plan = LogicalPlan::Filter(Filter::try_new(
            in_subquery(
                lit(ScalarValue::Struct(Arc::new(tuple))),
                Arc::new(subquery),
            ),
            empty_with_type(DataType::Int64),
        )?);
        // Pairwise coercion for struct literals is tracked in #28250; until
        // then `InSubquery` falls through to the single-column comparison arm.
        assert_type_coercion_error(plan, "can't cast to Int64 in InSubquery")
    }

    #[test]
    fn timestamp_set_comparison_uses_session_timezone() -> Result<()> {
        let outer = empty_with_type(DataType::Timestamp(
            TimeUnit::Second,
            Some("America/New_York".into()),
        ));
        let subquery = empty_with_type(DataType::Timestamp(TimeUnit::Nanosecond, None));
        let set_comparison = Expr::SetComparison(SetComparison::new(
            Box::new(col("a")),
            Subquery {
                subquery,
                outer_ref_columns: vec![],
                spans: Spans::new(),
            },
            Operator::Eq,
            SetQuantifier::Any,
        ));
        let plan = LogicalPlan::Filter(Filter::try_new(set_comparison, outer)?);

        let mut options = ConfigOptions::default();
        options.execution.time_zone = Some("+08:00".parse()?);
        let rule = Arc::new(TypeCoercion::new());
        assert_analyzed_plan_with_config_eq_snapshot!(
            options,
            rule,
            plan,
            @r#"
        Filter: CAST(a AS Timestamp(ns, "+08:00")) = ANY (<subquery>)
          Subquery:
            Projection: CAST(a AS Timestamp(ns, "+08:00"))
              EmptyRelation: rows=0
          EmptyRelation: rows=0
        "#,
        )
    }

    #[test]
    fn literal_coercion_preserves_metadata_presence() -> Result<()> {
        let extension = Metadata::new()
            .with("ARROW:extension:name", "example.id")
            .with("ARROW:extension:metadata", "{}");
        let int64_udf = ScalarUDF::from(TestScalarUDF {
            signature: Signature::exact(vec![DataType::Int64], Volatility::Immutable),
        });
        for (metadata, expected) in [
            (None, None),
            (
                Some(FieldMetadata::new_empty()),
                Some(FieldMetadata::new_empty()),
            ),
            (
                Some(FieldMetadata::from(extension.clone())),
                Some(FieldMetadata::new_empty()),
            ),
            (
                Some(FieldMetadata::from(extension.clone().with("origin", "lit"))),
                Some(FieldMetadata::from(Metadata::new().with("origin", "lit"))),
            ),
        ] {
            let mut coerced = super::coerce_scalar_function_arguments_for_signature(
                vec![Expr::Literal(ScalarValue::Int32(Some(1)), metadata)],
                &DFSchema::empty(),
                &int64_udf,
            )?;
            assert_eq!(
                coerced.pop().unwrap(),
                Expr::Literal(ScalarValue::Int64(Some(1)), expected),
            );
        }

        Ok(())
    }

    #[test]
    fn join_with_unqualified_ambiguous_keys_coerces_per_side() -> Result<()> {
        use datafusion_expr::{JoinConstraint, JoinType};

        let left = table_scan(
            Some("t1"),
            &Schema::new(vec![Field::new("a", DataType::Int32, false)]),
            None,
        )?
        .build()?;
        let right = table_scan(
            Some("t2"),
            &Schema::new(vec![Field::new("a", DataType::Int64, false)]),
            None,
        )?
        .build()?;
        let join = datafusion_expr::Join::try_new(
            Arc::new(left),
            Arc::new(right),
            vec![(col("a"), col("a"))],
            None,
            JoinType::Inner,
            JoinConstraint::On,
            datafusion_common::NullEquality::NullEqualsNothing,
            false,
        )?;

        let analyzed = TypeCoercion::new()
            .analyze(LogicalPlan::Join(join), &ConfigOptions::default())?;
        let LogicalPlan::Join(join) = analyzed else {
            panic!("expected Join");
        };
        assert_eq!(join.on[0].0, cast(col("a"), DataType::Int64));
        assert_eq!(join.on[0].1, col("a"));
        Ok(())
    }

    #[test]
    fn nested_scalar_udf_coercion_is_linear_and_preserves_metadata() -> Result<()> {
        use arrow::datatypes::FieldRef;
        use std::collections::HashMap;
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[derive(Debug)]
        struct CountingUdf {
            signature: Signature,
            return_field_calls: Arc<AtomicUsize>,
            nullable: bool,
            metadata: HashMap<String, String>,
        }

        impl PartialEq for CountingUdf {
            fn eq(&self, other: &Self) -> bool {
                self.signature == other.signature && self.nullable == other.nullable
            }
        }
        impl Eq for CountingUdf {}

        impl std::hash::Hash for CountingUdf {
            fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
                self.signature.hash(state);
                self.nullable.hash(state);
            }
        }

        impl ScalarUDFImpl for CountingUdf {
            fn name(&self) -> &str {
                "counting_id"
            }

            fn signature(&self) -> &Signature {
                &self.signature
            }

            fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
                Ok(DataType::Float64)
            }

            fn return_field_from_args(
                &self,
                args: datafusion_expr::ReturnFieldArgs,
            ) -> Result<FieldRef> {
                self.return_field_calls.fetch_add(1, Ordering::Relaxed);
                let mut meta = args.arg_fields[0].metadata().clone();
                meta.extend(self.metadata.clone());
                Ok(Arc::new(
                    Field::new(self.name(), DataType::Float64, self.nullable)
                        .with_metadata(meta),
                ))
            }

            fn invoke_with_args(
                &self,
                _args: ScalarFunctionArgs,
            ) -> Result<ColumnarValue> {
                Ok(ColumnarValue::Scalar(ScalarValue::Float64(None)))
            }
        }

        let calls = Arc::new(AtomicUsize::new(0));
        let mut custom_meta = HashMap::new();
        custom_meta.insert("udf_key".to_string(), "udf_val".to_string());
        let udf = ScalarUDF::from(CountingUdf {
            signature: Signature::uniform(
                1,
                vec![DataType::Float64],
                Volatility::Immutable,
            ),
            return_field_calls: Arc::clone(&calls),
            nullable: false,
            metadata: custom_meta,
        });

        let schema = DFSchema::from_unqualified_fields(
            vec![Field::new("a", DataType::Int32, false)].into(),
            HashMap::new(),
        )?;

        const DEPTH: usize = 64;
        let mut expr = col("a");
        for _ in 0..DEPTH {
            expr = udf.call(vec![expr]);
        }

        // 1. Standalone nested UDF coercion: root skips computing its own
        //    return field, so return_field_from_args is called DEPTH - 1 times.
        calls.store(0, Ordering::Relaxed);
        let coerced = TypeCoercionRewriter::new(&schema).coerce_expr(expr.clone())?;
        assert_eq!(calls.load(Ordering::Relaxed), DEPTH - 1);

        // 2. to_field on the coerced tree walks each node once (DEPTH calls).
        calls.store(0, Ordering::Relaxed);
        let (_, field) = coerced.to_field(&schema)?;
        assert_eq!(calls.load(Ordering::Relaxed), DEPTH);
        assert!(!field.is_nullable());
        assert_eq!(
            field.metadata().get("udf_key"),
            Some(&"udf_val".to_string())
        );

        // 3. Nested UDF under a typed parent (`+ 1_i64`) and intermediate
        //    wrappers (`Cast`, `Alias`, `Negative`) stays linear.
        let wrapped = udf.call(vec![cast(
            udf.call(vec![expr]).alias("inner"),
            DataType::Float64,
        )]) + lit(1_i64);
        calls.store(0, Ordering::Relaxed);
        let coerced_wrapped = TypeCoercionRewriter::new(&schema).coerce_expr(wrapped)?;
        assert_eq!(calls.load(Ordering::Relaxed), DEPTH + 2);
        let (_, wrapped_field) = coerced_wrapped.to_field(&schema)?;
        assert_eq!(wrapped_field.data_type(), &DataType::Float64);

        // 4. UDF directly under IS NULL remains lazily un-typed during coercion.
        let is_null_expr = udf.call(vec![col("a")]).is_null();
        calls.store(0, Ordering::Relaxed);
        TypeCoercionRewriter::new(&schema).coerce_expr(is_null_expr)?;
        assert_eq!(calls.load(Ordering::Relaxed), 0);

        Ok(())
    }
}
