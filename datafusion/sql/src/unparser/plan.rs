// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use super::{
    Unparser,
    ast::{
        BuilderError, DerivedRelationBuilder, QueryBuilder, RelationBuilder,
        SelectBuilder, TableRelationBuilder, TableWithJoinsBuilder,
    },
    rewrite::{
        TableAliasRewriter, inject_column_aliases_into_subquery, normalize_for_sql,
        restore_dependent_scalars, subquery_alias_inner_query_and_columns,
    },
    utils::{
        find_agg_node_within_select, find_unnest_node_within_select,
        find_window_nodes_within_select, try_transform_to_simple_table_scan_with_filters,
        unproject_sort_expr, unproject_unnest_expr,
        unproject_unnest_expr_as_flatten_value, unproject_window_exprs,
    },
};
use crate::unparser::utils::{find_unnest_node_until_relation, unproject_agg_exprs};
use crate::unparser::{
    ast::FlattenRelationBuilder, ast::UnnestRelationBuilder, rewrite::rewrite_qualify,
};
use crate::unparser::{
    extension_unparser::{UnparseToStatementResult, UnparseWithinStatementResult},
    scope::{InputFields, SelectInputs, has_multiple_qualifiers},
};
use crate::utils::UNNEST_PLACEHOLDER;
use datafusion_common::arrow::datatypes::DataType;
use datafusion_common::{
    Column, DFSchema, DFSchemaRef, DataFusionError, NullEquality, Result, ScalarValue,
    TableReference, assert_or_internal_err, internal_datafusion_err, internal_err,
    not_impl_datafusion_err, not_impl_err,
    tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion},
    utils::combine_limit,
};
use datafusion_expr::dependent_scalar::ScalarCapture;
use datafusion_expr::expr::{
    OUTER_REFERENCE_COLUMN_PREFIX, SqlAggregateBinding, SqlOuterReference,
    UNNEST_COLUMN_PREFIX,
};
use datafusion_expr::set_operation::{SetOperation, SetOperationKind};
use datafusion_expr::table_function_expansion::{
    TableFunctionExpansion, TableFunctionKind,
};
use datafusion_expr::{
    Aggregate, AsOfJoin, BinaryExpr, Distinct, Expr, FetchType, Filter, Join,
    JoinConstraint, JoinType, LogicalPlan, LogicalPlanBuilder, MaterializedCtePlan,
    Operator, Projection, SkipType, Sort, SortExpr, TableScan, Unnest,
    UserDefinedLogicalNode, Window, expr::Alias,
};
use sqlparser::ast::{self, Ident, OrderByKind, SetExpr, TableAliasColumnDef};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    vec,
};

/// Convert a DataFusion [`LogicalPlan`] to [`ast::Statement`]
///
/// This function is the opposite of [`SqlToRel::sql_statement_to_plan`] and can
/// be used to, among other things, to convert `LogicalPlan`s to SQL strings.
///
/// DataFusion requires its PostgreSQL parser dialect to read `AS MATERIALIZED`.
/// Enable top-down decorrelation when a definition refers to a lateral input.
///
/// # Errors
///
/// This function returns an error if the plan cannot be converted to SQL.
///
/// # See Also
///
/// * [`expr_to_sql`] for converting [`Expr`], a single expression to SQL
///
/// # Example
/// ```
/// use arrow::datatypes::{DataType, Field, Schema};
/// use datafusion_expr::{col, logical_plan::table_scan};
/// use datafusion_sql::unparser::plan_to_sql;
/// let schema = Schema::new(vec![
///     Field::new("id", DataType::Utf8, false),
///     Field::new("value", DataType::Utf8, false),
/// ]);
/// // Scan 'table' and select columns 'id' and 'value'
/// let plan = table_scan(Some("table"), &schema, None)
///     .unwrap()
///     .project(vec![col("id"), col("value")])
///     .unwrap()
///     .build()
///     .unwrap();
/// // convert to AST
/// let sql = plan_to_sql(&plan).unwrap();
/// // use the Display impl to convert to SQL text
/// assert_eq!(
///     sql.to_string(),
///     "SELECT \"table\".id, \"table\".\"value\" FROM \"table\""
/// )
/// ```
///
/// [`SqlToRel::sql_statement_to_plan`]: crate::planner::SqlToRel::sql_statement_to_plan
/// [`expr_to_sql`]: crate::unparser::expr_to_sql
pub fn plan_to_sql(plan: &LogicalPlan) -> Result<ast::Statement> {
    let unparser = Unparser::default();
    unparser.plan_to_sql(plan)
}

/// Aggregate-expression scope for one rendered SELECT block.
///
/// When an aggregate's input is itself emitted as a derived subquery (a
/// projection sits between the aggregate and its relation), the input columns
/// are only reachable by that derived table's output names. Base-table
/// qualifiers like `t.col` name a relation that is out of scope above the
/// boundary, so emitting them produces SQL a strict engine rejects.
///
/// Every clause that renders an aggregate expression (SELECT / GROUP BY /
/// HAVING / QUALIFY / ORDER BY) has to apply the same rule. Detect the
/// boundary once here and reuse it, so the clauses can't drift apart (which is
/// how earlier fixes left some clauses correct and others not).
struct UnparserAggScope<'a> {
    agg: &'a Aggregate,
    /// `agg.input` renders as a derived projection, so out-of-scope qualifiers
    /// must be stripped from expressions in this scope.
    input_is_derived_projection: bool,
}

impl<'a> UnparserAggScope<'a> {
    fn new(agg: &'a Aggregate) -> Self {
        Self {
            agg,
            input_is_derived_projection: Unparser::contains_projection_before_relation(
                agg.input.as_ref(),
            ),
        }
    }

    /// Prepare a projected column or predicate that still references the
    /// aggregate by its output columns: unproject it back onto the aggregate
    /// (and `windows`) expressions, then normalize it for this scope.
    fn prepare(&self, expr: Expr, windows: Option<&[&Window]>) -> Result<Expr> {
        self.normalize(unproject_agg_exprs(expr, self.agg, windows)?)
    }

    /// Normalize an expression that is already in aggregate form (group / aggr
    /// exprs, or an unprojected sort expr): strip the qualifiers that fall out
    /// of scope once the input is a derived projection. No-op otherwise.
    fn normalize(&self, expr: Expr) -> Result<Expr> {
        if self.input_is_derived_projection {
            Unparser::strip_column_qualifiers_for_schema(
                expr,
                self.agg.input.schema().as_ref(),
            )
        } else {
            Ok(expr)
        }
    }

    /// Unproject a sort expression onto this aggregate, then normalize it so
    /// ORDER BY uses the same scope as the other clauses.
    fn prepare_sort_expr(
        &self,
        sort_expr: SortExpr,
        input: &LogicalPlan,
    ) -> Result<SortExpr> {
        let mut sort_expr = unproject_sort_expr(sort_expr, Some(self.agg), input)?;
        sort_expr.expr = self.normalize(sort_expr.expr)?;
        Ok(sort_expr)
    }
}

#[cfg_attr(feature = "recursive_protection", recursive::recursive)]
fn check_outer_references(
    plan: &LogicalPlan,
    scopes: &mut Vec<Arc<DFSchema>>,
    annotations: &HashMap<usize, SqlOuterReference>,
) -> Result<()> {
    plan.apply(|node| {
        let inputs = node.inputs();
        let input_schema = match node {
            LogicalPlan::Join(_) | LogicalPlan::AsOfJoin(_) => node.schema(),
            _ => inputs.first().map_or_else(|| node.schema(), |input| input.schema()),
        };
        node.apply_expressions(|expr| {
            expr.apply(|expr| {
                let Expr::OuterReferenceColumn(field, column) = expr else {
                    return Ok(TreeNodeRecursion::Continue);
                };
                if input_schema.maybe_index_of_column(column).is_some() {
                    return not_impl_err!(
                        "SQL cannot represent outer reference '{column}' shadowed by a local field"
                    );
                }
                let mut matches = scopes.iter().rev().enumerate().filter_map(|(index, scope)| {
                    let slot = scope.maybe_index_of_column(column)?;
                    Some((index + 1, scope.qualified_field(slot).1))
                });
                let Some((nearest, source)) = matches.next() else {
                    return Ok(TreeNodeRecursion::Continue);
                };
                if matches.next().is_some() {
                    let matches_binding = annotations.get(&Arc::as_ptr(field).addr())
                        .map_or_else(
                            || Arc::ptr_eq(field, source),
                            |binding| nearest == binding.levels_out && Arc::ptr_eq(&binding.source, source),
                        );
                    if !matches_binding {
                        return not_impl_err!(
                            "SQL cannot represent outer reference '{column}' shadowed by an enclosing field"
                        );
                    }
                }
                Ok(TreeNodeRecursion::Continue)
            })
        })?;
        scopes.push(Arc::clone(input_schema));
        let result = node.apply_subqueries(|query| {
            check_outer_references(query, scopes, annotations)?;
            Ok(TreeNodeRecursion::Continue)
        });
        scopes.pop();
        result?;
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(())
}

#[cfg_attr(feature = "recursive_protection", recursive::recursive)]
fn uses_outer_aggregate(
    plan: &LogicalPlan,
    schema: &DFSchema,
    aggregates: &HashMap<usize, SqlAggregateBinding>,
    depth: usize,
) -> Result<TreeNodeRecursion> {
    let depth = if let LogicalPlan::Subquery(subquery) = plan {
        let depth = depth + 1;
        if subquery.outer_ref_columns.iter().any(|expr| {
            matches!(expr, Expr::OuterReferenceColumn(field, column)
                if schema.maybe_index_of_column(column).is_some()
                   && aggregates.get(&Arc::as_ptr(field).addr())
                       .is_some_and(|binding| binding.levels_out == depth))
        }) {
            return Ok(TreeNodeRecursion::Stop);
        }
        depth
    } else {
        depth
    };
    let in_subquery = plan.apply_subqueries(|subquery| {
        uses_outer_aggregate(subquery, schema, aggregates, depth)
    })?;
    if matches!(in_subquery, TreeNodeRecursion::Stop) {
        return Ok(in_subquery);
    }
    for input in plan.inputs() {
        if matches!(
            uses_outer_aggregate(input, schema, aggregates, depth)?,
            TreeNodeRecursion::Stop
        ) {
            return Ok(TreeNodeRecursion::Stop);
        }
    }
    Ok(TreeNodeRecursion::Continue)
}

fn unsupported_extension(node: &dyn UserDefinedLogicalNode) -> DataFusionError {
    if node.as_any().is::<ScalarCapture>() {
        not_impl_datafusion_err!("SQL cannot render a captured scalar as a relation")
    } else {
        not_impl_datafusion_err!("Unsupported extension node: {node:?}")
    }
}

impl Unparser<'_> {
    pub fn plan_to_sql(&self, plan: &LogicalPlan) -> Result<ast::Statement> {
        self.query_to_sql(plan, false)
    }

    pub(super) fn query_to_sql(
        &self,
        plan: &LogicalPlan,
        positional_output: bool,
    ) -> Result<ast::Statement> {
        let mut scalar_occurrences = HashSet::new();
        let mut outer_annotations = HashMap::new();
        let mut outer_aggregates = HashMap::new();
        plan.apply_with_subqueries(|node| {
            if let LogicalPlan::Projection(projection) = node
                && let Some(bindings) = projection.sql_bindings()
            {
                for binding in &bindings.references {
                    outer_annotations
                        .insert(Arc::as_ptr(&binding.reference).addr(), binding.clone());
                }
                if self.outer_aggregates.is_none() {
                    outer_aggregates.extend(bindings.aggregates.iter().filter_map(
                        |binding| {
                            let field = binding.capture.as_ref()?;
                            Some((Arc::as_ptr(field).addr(), binding.clone()))
                        },
                    ));
                }
            }
            if let LogicalPlan::SubqueryAlias(alias) = node
                && let Some(id) = alias.scalar_occurrence()
                && !scalar_occurrences.insert(id)
            {
                return not_impl_err!("SQL cannot represent a reused scalar occurrence");
            }
            if let LogicalPlan::Extension(extension) = node
                && extension.node.as_any().is::<TableFunctionExpansion>()
                && !self.dialect.supports_lateral_table_functions()
            {
                return not_impl_err!(
                    "This dialect does not support lateral table functions"
                );
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        let mut normalized = normalize_for_sql(plan)?;
        if !self.dialect.supports_qualify() {
            normalized = rewrite_qualify(normalized)?;
        }
        let mut scoped = self.same_query();
        scoped.positional_output = positional_output;
        if scoped.names.is_none() {
            scoped.names = Some(Arc::new(super::scope::PlanNames::new(
                &normalized,
                self.dialect,
            )?));
        }
        if !scalar_occurrences.is_empty() {
            normalized = restore_dependent_scalars(normalized, &mut scoped)?;
        }
        let plan = &normalized;
        check_outer_references(plan, &mut Vec::new(), &outer_annotations)?;
        if !outer_aggregates.is_empty() {
            // The capture belongs to the logical aggregate. Emitting the
            // original expression lets the binder recover its owner.
            scoped.outer_aggregates = Some(Arc::new(outer_aggregates));
        }
        scoped.bind_input_columns(plan)?;
        // VALUES and empty relations build their AST before the recursive
        // SELECT visitor can check the stack of a nested query.
        crate::stack::maybe_grow(|| scoped.render_plan(plan))
    }

    fn render_plan(&self, plan: &LogicalPlan) -> Result<ast::Statement> {
        match plan {
            LogicalPlan::Projection(_)
            | LogicalPlan::Filter(_)
            | LogicalPlan::Window(_)
            | LogicalPlan::Aggregate(_)
            | LogicalPlan::Sort(_)
            | LogicalPlan::Join(_)
            | LogicalPlan::AsOfJoin(_)
            | LogicalPlan::Repartition(_)
            | LogicalPlan::Union(_)
            | LogicalPlan::TableScan(_)
            | LogicalPlan::EmptyRelation(_)
            | LogicalPlan::Subquery(_)
            | LogicalPlan::SubqueryAlias(_)
            | LogicalPlan::Limit(_)
            | LogicalPlan::Statement(_)
            | LogicalPlan::Values(_)
            | LogicalPlan::RecursiveQuery(_)
            | LogicalPlan::MaterializedCte(_)
            | LogicalPlan::Distinct(_) => self.select_to_sql_statement(plan),
            LogicalPlan::Dml(_) => self.dml_to_sql(plan),
            LogicalPlan::Extension(extension) => {
                if extension.node.as_any().is::<SetOperation>()
                    || extension.node.as_any().is::<TableFunctionExpansion>()
                {
                    self.select_to_sql_statement(plan)
                } else {
                    self.extension_to_statement(extension.node.as_ref())
                }
            }
            LogicalPlan::Explain(_)
            | LogicalPlan::Analyze(_)
            | LogicalPlan::Ddl(_)
            | LogicalPlan::Copy(_)
            | LogicalPlan::Show(_)
            | LogicalPlan::Unnest(_) => not_impl_err!("Unsupported plan: {plan:?}"),
        }
    }

    /// Try to unparse a [UserDefinedLogicalNode] to a SQL statement.
    /// If multiple unparsers are registered for the same [UserDefinedLogicalNode],
    /// the first unparsing result will be returned.
    fn extension_to_statement(
        &self,
        node: &dyn UserDefinedLogicalNode,
    ) -> Result<ast::Statement> {
        for unparser in &self.extension_unparsers {
            match unparser.unparse_to_statement(node, self)? {
                UnparseToStatementResult::Modified(stmt) => return Ok(stmt),
                UnparseToStatementResult::Unmodified => {}
            }
        }
        Err(unsupported_extension(node))
    }

    /// Try to unparse a [UserDefinedLogicalNode] to a SQL statement.
    /// If multiple unparsers are registered for the same [UserDefinedLogicalNode],
    /// the first unparser supporting the node will be used.
    fn extension_to_sql(
        &self,
        node: &dyn UserDefinedLogicalNode,
        query: &mut Option<&mut QueryBuilder>,
        select: &mut Option<&mut SelectBuilder>,
        relation: &mut Option<&mut RelationBuilder>,
    ) -> Result<()> {
        for unparser in &self.extension_unparsers {
            match unparser.unparse(node, self, query, select, relation)? {
                UnparseWithinStatementResult::Modified => return Ok(()),
                UnparseWithinStatementResult::Unmodified => {}
            }
        }
        Err(unsupported_extension(node))
    }

    fn select_to_sql_statement(&self, plan: &LogicalPlan) -> Result<ast::Statement> {
        let mut query_builder = Some(QueryBuilder::default());

        let body = self.select_to_sql_expr(plan, &mut query_builder)?;

        let mut query = query_builder.unwrap();
        query.body(Box::new(body));

        Ok(ast::Statement::Query(Box::new(query.into_query()?)))
    }

    fn check_select_output(
        &self,
        select: &SelectBuilder,
        plan: &LogicalPlan,
    ) -> Result<()> {
        let fields = plan.schema().fields();
        let Some(width) = select.projected_width() else {
            return internal_err!(
                "Missing SELECT output mapping at position 1 for {}: expected {} fields",
                plan.display(),
                fields.len()
            );
        };
        // Some dialects require a literal to carry each zero-column row.
        if fields.is_empty()
            && !self.dialect.supports_empty_select_list()
            && select.carries_empty_projection()
        {
            return Ok(());
        }
        Self::check_output_width(plan, "SELECT output", width)
    }

    pub(super) fn check_output_width(
        plan: &LogicalPlan,
        boundary: &str,
        width: usize,
    ) -> Result<()> {
        let fields = plan.schema().fields();
        if fields.len() != width {
            let index = fields.len().min(width);
            let expected = fields
                .get(index)
                .map_or("end of output", |field| field.name());
            return internal_err!(
                "{boundary} for {} differs at position {}: expected {expected} ({} fields), got {width} fields",
                plan.display(),
                index + 1,
                fields.len()
            );
        }
        Ok(())
    }

    fn select_to_sql_expr(
        &self,
        plan: &LogicalPlan,
        query: &mut Option<QueryBuilder>,
    ) -> Result<SetExpr> {
        if let LogicalPlan::EmptyRelation(empty) = plan
            && !empty.produce_one_row
        {
            let mut select = SelectBuilder::default();
            let mut items = vec![];
            let mut names = HashSet::new();
            let duplicate = empty
                .schema
                .fields()
                .iter()
                .any(|f| !names.insert(f.name()));
            // An alias on a single SELECT list erases the qualifier. For
            // repeated names, build each source separately and project its
            // fields in the logical order, even when the order interleaves.
            let mut sources: Vec<(TableReference, Vec<ast::SelectItem>)> = vec![];
            for (qualifier, field) in empty.schema.iter() {
                let item = ast::SelectItem::ExprWithAlias {
                    expr: self.empty_relation_value(field)?,
                    alias: self.column_alias_to_sql(field.name())?,
                };
                if duplicate && let Some(table) = qualifier {
                    let index = sources
                        .iter()
                        .position(|(name, _)| name == table)
                        .unwrap_or_else(|| {
                            sources.push((table.clone(), vec![]));
                            sources.len() - 1
                        });
                    sources[index].1.push(item);
                    items.push(ast::SelectItem::UnnamedExpr(
                        self.sql_column(&Column::new(Some(table.clone()), field.name()))?,
                    ));
                } else {
                    items.push(item);
                }
            }
            if items.is_empty() {
                let one = self.select_item_to_sql(&datafusion_expr::lit(1_i64))?;
                if self.dialect.supports_empty_select_list() {
                    // The parser needs FROM to recognize an empty SELECT list.
                    // Keep the literal in the source so no column escapes.
                    let name = self.same_query().next_input_name("__empty")?;
                    sources.push((TableReference::bare(name), vec![one]));
                } else {
                    items.push(one);
                }
            }
            for (table, columns) in sources {
                let mut source = SelectBuilder::default();
                source.projection(columns);
                let mut subquery = QueryBuilder::default();
                subquery.body(Box::new(SetExpr::Select(Box::new(source.into_select()?))));
                let mut derived = DerivedRelationBuilder::default();
                derived
                    .lateral(false)
                    .subquery(Box::new(subquery.into_query()?))
                    .alias(Some(self.new_table_alias(table.table().to_owned(), vec![])));
                let mut relation = RelationBuilder::default();
                relation.derived(derived);
                let mut from = TableWithJoinsBuilder::default();
                from.relation(relation);
                select.push_from(from);
            }
            select.projection(items);
            self.check_select_output(&select, plan)?;
            // LIMIT 0 eliminates the entire projection before decorrelation
            // checks whether its expressions are safe to evaluate per request.
            let Some(query) = query.as_mut() else {
                return internal_err!("An empty relation requires a query");
            };
            query.limit(Some(ast::Expr::value(ast::Value::Number(
                "0".into(),
                false,
            ))));
            return Ok(SetExpr::Select(Box::new(select.into_select()?)));
        }
        if let LogicalPlan::Values(values) = plan {
            let rows = values
                .values
                .iter()
                .map(|row| {
                    row.iter()
                        .zip(values.schema.fields())
                        .map(|(expr, field)| {
                            // Folding a cast can leave the literal under its
                            // original display name. VALUES assigns names by position.
                            let mut expr = expr;
                            while let Expr::Alias(alias) = expr {
                                expr = &alias.expr;
                            }
                            if let Expr::Literal(value, _) = expr
                                && !matches!(field.data_type(), DataType::Null)
                                && !matches!(value, ScalarValue::Struct(_))
                                && (value.is_null()
                                    || !matches!(
                                        field.data_type(),
                                        DataType::Boolean | DataType::Int64
                                    ))
                            {
                                self.cast_to_sql(expr, field)
                            } else {
                                self.expr_to_sql(expr)
                            }
                        })
                        .collect::<Result<Vec<_>>>()
                        .map(ast::Parens::with_empty_span)
                })
                .collect::<Result<Vec<_>>>()?;
            return Ok(SetExpr::Values(ast::Values {
                explicit_row: false,
                value_keyword: false,
                rows,
            }));
        }
        if let LogicalPlan::Join(join) = plan
            && let LogicalPlan::Distinct(Distinct::All(left)) = join.left.as_ref()
            && matches!(join.join_type, JoinType::LeftSemi | JoinType::LeftAnti)
            && join.filter.is_none()
            && !join.null_aware
            && join.null_equality == NullEquality::NullEqualsNull
            && join.on.len() == left.schema().fields().len()
            && join.on.len() == join.right.schema().fields().len()
            && join
                .on
                .iter()
                .zip(
                    left.schema()
                        .columns()
                        .into_iter()
                        .zip(join.right.schema().columns()),
                )
                .all(|((l, r), (lc, rc))| {
                    *l == Expr::Column(lc) && *r == Expr::Column(rc)
                })
        {
            // All columns participate positionally in DISTINCT membership.
            // Restoring the set operator avoids adding an EXISTS scope
            // between either operand and its enclosing lateral query.
            let op = if join.join_type == JoinType::LeftAnti {
                ast::SetOperator::Except
            } else {
                ast::SetOperator::Intersect
            };
            return self.set_operation_sql(
                left,
                &join.right,
                op,
                ast::SetQuantifier::None,
            );
        }
        let mut select_builder = SelectBuilder::default();
        select_builder.push_from(TableWithJoinsBuilder::default());
        let mut relation_builder = RelationBuilder::default();
        self.select_to_sql_recursively(
            plan,
            query,
            &mut select_builder,
            &mut relation_builder,
        )?;

        // If we were able to construct a full body (i.e. UNION ALL), return it
        if let Some(body) = query.as_mut().and_then(|q| q.take_body()) {
            return Ok(*body);
        }

        self.check_select_output(&select_builder, plan)?;

        let mut twj = select_builder.pop_from().unwrap();
        twj.relation(relation_builder);
        select_builder.push_from(twj);

        // The recursive guard has returned by the time we assemble a derived
        // table. The enclosing SELECT can still be deep in a chain of readers.
        let select = crate::stack::maybe_grow(|| select_builder.into_select())?;
        Ok(SetExpr::Select(Box::new(select)))
    }

    fn set_operation_sql(
        &self,
        left: &LogicalPlan,
        right: &LogicalPlan,
        op: ast::SetOperator,
        set_quantifier: ast::SetQuantifier,
    ) -> Result<SetExpr> {
        let render_input = |input| {
            let ast::Statement::Query(query) = self.plan_to_sql(input)? else {
                return internal_err!("Expected a query as a set-operation input");
            };
            Ok(Box::new(SetExpr::Query(query)))
        };
        Ok(SetExpr::SetOperation {
            op,
            set_quantifier,
            left: render_input(left)?,
            right: render_input(right)?,
        })
    }

    /// Reconstructs a SELECT SQL statement from a logical plan by
    /// unprojecting column expressions found in a [Projection] node. This
    /// requires scanning the plan tree for relevant Aggregate and Window
    /// nodes and matching column expressions to the appropriate agg or
    /// window expressions.
    ///
    /// `fully_absorbed` reports whether the Projection arm was able to
    /// absorb every `Sort`/`Limit` node between this Projection and the
    /// Aggregate/Window into the current SELECT. When `false`, the
    /// Aggregate/Window will end up in a derived subquery, so we fall
    /// back to passthrough column references that resolve against that
    /// subquery's output instead of unprojecting onto the original
    /// aggregate expressions.
    ///
    /// Returns `true` if an Aggregate node was found and claimed for this
    /// SELECT.
    fn reconstruct_select_statement(
        &self,
        plan: &LogicalPlan,
        p: &Projection,
        select: &mut SelectBuilder,
        fully_absorbed: bool,
    ) -> Result<bool> {
        let mut exprs = self.projection_exprs_or_fallback(p);

        // If an Unnest node is found within the select, find and unproject the unnest column
        let flatten_alias = select.current_flatten_alias();
        if let Some(unnest) = find_unnest_node_within_select(plan) {
            if let Some(ref alias) = flatten_alias {
                exprs = exprs
                    .into_iter()
                    .map(|e| unproject_unnest_expr_as_flatten_value(e, unnest, alias))
                    .collect::<Result<Vec<_>>>()?;
            } else {
                exprs = exprs
                    .into_iter()
                    .map(|e| unproject_unnest_expr(e, unnest))
                    .collect::<Result<Vec<_>>>()?;
            }
        }

        // Rewrite column references that point to FLATTEN table aliases:
        // in Snowflake, FLATTEN output is accessed via .VALUE, not the
        // original column name.
        if !select.flatten_table_aliases_empty() {
            exprs = exprs
                .into_iter()
                .map(|e| {
                    e.transform(|expr| {
                        if let Expr::Column(ref col) = expr
                            && let Some(ref relation) = col.relation
                            && select.is_flatten_table_alias(relation.table())
                        {
                            return Ok(Transformed::yes(Expr::Column(Column::new(
                                Some(relation.clone()),
                                "VALUE",
                            ))));
                        }
                        Ok(Transformed::no(expr))
                    })
                    .map(|t| t.data)
                })
                .collect::<Result<Vec<_>>>()?;
        }

        // When some Sort/Limit nodes between this Projection and the
        // Aggregate/Window couldn't be absorbed into the current SELECT,
        // the Aggregate/Window will live inside a derived subquery. In
        // that case we use the passthrough projection path — column refs
        // resolve against the derived subquery's output columns instead
        // of being unprojected onto the original aggregate/window
        // expressions.
        let agg = if fully_absorbed {
            find_agg_node_within_select(plan, true)
        } else {
            None
        };
        let window = if fully_absorbed {
            find_window_nodes_within_select(plan, None, true)
        } else {
            None
        };
        match (agg, window) {
            (Some(agg), window) => {
                let window_option = window.as_deref();
                let unparser_agg_scope = UnparserAggScope::new(agg);
                let items = exprs
                    .into_iter()
                    .map(|proj_expr| {
                        let unproj =
                            unparser_agg_scope.prepare(proj_expr, window_option)?;
                        self.select_item_to_sql(&unproj)
                    })
                    .collect::<Result<Vec<_>>>()?;

                select.projection(items);
                select.group_by(ast::GroupByExpr::Expressions(
                    agg.explicit_group_exprs()?
                        .iter()
                        .cloned()
                        .map(|expr| {
                            self.expr_to_sql(&unparser_agg_scope.normalize(expr)?)
                        })
                        .collect::<Result<Vec<_>>>()?,
                    vec![],
                ));
                Ok(true)
            }
            (None, Some(window)) => {
                let items = exprs
                    .into_iter()
                    .map(|proj_expr| {
                        let unproj = unproject_window_exprs(proj_expr, &window)?;
                        self.select_item_to_sql(&unproj)
                    })
                    .collect::<Result<Vec<_>>>()?;

                select.projection(items);
                Ok(false)
            }
            _ => {
                let items = exprs
                    .iter()
                    .map(|e| {
                        // After unproject_unnest_expr_as_flatten_value, an
                        // internal UNNEST display-name alias may still wrap
                        // the rewritten _unnest.VALUE column. Replace it
                        // with the bare FLATTEN VALUE select item.
                        if let Some(ref alias) = flatten_alias
                            && Self::has_internal_unnest_alias(e)
                        {
                            return Ok(self.build_flatten_value_select_item(alias, None));
                        }
                        self.input_select_item(e, &p.schema)
                    })
                    .collect::<Result<Vec<_>>>()?;
                select.projection(items);
                Ok(false)
            }
        }
    }

    pub(super) fn contains_projection_before_relation(plan: &LogicalPlan) -> bool {
        match plan {
            LogicalPlan::Projection(_) => true,
            LogicalPlan::TableScan(_)
            | LogicalPlan::Subquery(_)
            | LogicalPlan::SubqueryAlias(_)
            | LogicalPlan::Join(_)
            | LogicalPlan::EmptyRelation(_)
            | LogicalPlan::Values(_) => false,
            _ => {
                let inputs = plan.inputs();
                matches!(
                    inputs.as_slice(),
                    [input] if Self::contains_projection_before_relation(input)
                )
            }
        }
    }

    fn contains_aggregate_before_relation(plan: &LogicalPlan) -> bool {
        match plan {
            LogicalPlan::Aggregate(_) => true,
            LogicalPlan::TableScan(_)
            | LogicalPlan::Subquery(_)
            | LogicalPlan::SubqueryAlias(_)
            | LogicalPlan::Join(_)
            | LogicalPlan::EmptyRelation(_)
            | LogicalPlan::Values(_) => false,
            _ => {
                let inputs = plan.inputs();
                matches!(
                    inputs.as_slice(),
                    [input] if Self::contains_aggregate_before_relation(input)
                )
            }
        }
    }

    /// Unproject a sort expression; normalize it when the sort is above an
    /// aggregate, otherwise just unproject (no scope to normalize against).
    fn unproject_sort_expr_in_scope(
        sort_expr: SortExpr,
        agg: Option<&Aggregate>,
        input: &LogicalPlan,
    ) -> Result<SortExpr> {
        match agg {
            Some(agg) => UnparserAggScope::new(agg).prepare_sort_expr(sort_expr, input),
            None => unproject_sort_expr(sort_expr, None, input),
        }
    }

    fn derive_bound_input(
        &self,
        plan: &LogicalPlan,
        relation: &mut RelationBuilder,
        fields: &InputFields,
    ) -> Result<()> {
        let alias = self.input_alias(fields, plan.schema())?;
        let input = match plan {
            LogicalPlan::SubqueryAlias(alias) => alias.input.as_ref(),
            input => input,
        };
        self.derive(input, relation, alias, false)
    }

    fn derive(
        &self,
        plan: &LogicalPlan,
        relation: &mut RelationBuilder,
        alias: Option<ast::TableAlias>,
        lateral: bool,
    ) -> Result<()> {
        // A derived input must put LATERAL on the relation that sees the
        // left input. Another SELECT around it would hide that scope.
        let (plan, lateral) = match plan {
            LogicalPlan::Subquery(subquery) => (subquery.subquery.as_ref(), true),
            _ => (plan, lateral),
        };
        if lateral && let Some(expansion) = TableFunctionExpansion::from_lateral(plan) {
            return self.expansion_to_sql(
                expansion,
                plan.schema(),
                alias,
                true,
                relation,
            );
        }
        let positional_output = if let Some(alias) =
            alias.as_ref().filter(|a| !a.columns.is_empty())
        {
            Self::check_output_width(plan, "Derived column list", alias.columns.len())?;
            true
        } else {
            false
        };
        let preserve_names =
            matches!(plan, LogicalPlan::Projection(_)) && !positional_output;
        let mut derived_builder = DerivedRelationBuilder::default();
        if preserve_names {
            derived_builder.projection_names(
                plan.schema()
                    .fields()
                    .iter()
                    .map(|field| self.column_alias_to_sql(field.name()))
                    .collect::<Result<Vec<_>>>()?,
            );
        }
        derived_builder.lateral(lateral).alias(alias).subquery({
            let inner_statement = self.query_to_sql(plan, positional_output)?;
            if let ast::Statement::Query(inner_query) = inner_statement {
                inner_query
            } else {
                return internal_err!(
                    "Subquery must be a Query, but found {inner_statement:?}"
                );
            }
        });
        relation.derived(derived_builder);

        Ok(())
    }

    fn expansion_to_sql(
        &self,
        expansion: &TableFunctionExpansion,
        schema: &DFSchema,
        alias: Option<ast::TableAlias>,
        lateral: bool,
        relation: &mut RelationBuilder,
    ) -> Result<()> {
        let name = match expansion.kind() {
            TableFunctionKind::GenerateSeries => "generate_series",
            TableFunctionKind::Range => "range",
            TableFunctionKind::Unnest => "UNNEST",
        };
        let alias = alias
            .map(|a| a.name.value)
            .map(|name| {
                let columns = schema
                    .fields()
                    .iter()
                    .map(|field| self.column_alias_to_sql(field.name()))
                    .collect::<Result<Vec<_>>>()?;
                Ok::<_, DataFusionError>(self.new_table_alias(name, columns))
            })
            .transpose()?;
        let name = ast::ObjectName::from(vec![Ident::new(name)]);
        let args = self.function_args_to_sql(expansion.args())?;
        if lateral || expansion.kind() == TableFunctionKind::Unnest {
            relation.lateral_function(name, args, expansion.ordinality(), alias);
        } else {
            // Inside a scalar subquery the argument already sees the enclosing
            // query. LATERAL would introduce another correlation boundary.
            let mut table = TableRelationBuilder::default();
            table.name(name).args(Some(args)).alias(alias);
            table.with_ordinality = expansion.ordinality();
            relation.table(table);
        }
        Ok(())
    }

    fn derive_with_dialect_alias(
        &self,
        alias: &str,
        plan: &LogicalPlan,
        relation: &mut RelationBuilder,
        lateral: bool,
        columns: Vec<Ident>,
    ) -> Result<()> {
        if self.dialect.requires_derived_table_alias() || !columns.is_empty() {
            self.derive(
                plan,
                relation,
                Some(self.new_table_alias(alias.to_string(), columns)),
                lateral,
            )
        } else {
            self.derive(plan, relation, None, lateral)
        }
    }

    /// Projection unparsing when [`super::dialect::Dialect::unnest_as_lateral_flatten`] is enabled:
    /// Snowflake-style `LATERAL FLATTEN` for unnest (not other dialect spellings).
    ///
    /// [`Self::peel_to_unnest_with_modifiers`] walks through any intermediate
    /// Limit/Sort nodes (the optimizer can insert these between the Projection
    /// and the Unnest), applies their modifiers to the query, and returns the
    /// Unnest plus the [`LogicalPlan`] ref to recurse into. This bypasses the
    /// normal Limit/Sort handlers which would wrap the subtree in a derived
    /// subquery.
    ///
    /// SELECT rendering is delegated to [`Self::reconstruct_select_statement`],
    /// which rewrites placeholder columns to `alias."VALUE"` via
    /// [`unproject_unnest_expr_as_flatten_value`].
    ///
    /// Returns `Ok(true)` when this path fully handled the projection.
    fn try_projection_unnest_as_lateral_flatten(
        &self,
        plan: &LogicalPlan,
        p: &Projection,
        query: &mut Option<QueryBuilder>,
        select: &mut SelectBuilder,
        relation: &mut RelationBuilder,
        unnest_input_type: Option<&UnnestInputType>,
    ) -> Result<bool> {
        // unnest_as_lateral_flatten: Snowflake LATERAL FLATTEN
        //
        // Generate the alias up front so that peel_to_unnest_with_modifiers
        // can rewrite ORDER BY placeholder columns to alias.VALUE.
        if self.dialect.unnest_as_lateral_flatten() && unnest_input_type.is_some() {
            let flatten_alias_name = if !select.already_projected() {
                select.next_flatten_alias()
            } else {
                select
                    .current_flatten_alias()
                    .unwrap_or_else(|| select.next_flatten_alias())
            };

            if let Some((unnest, unnest_plan)) = self.peel_to_unnest_with_modifiers(
                p.input.as_ref(),
                query,
                Some(&flatten_alias_name),
            )? && let Some(mut flatten) =
                self.try_unnest_to_lateral_flatten_sql(unnest)?
            {
                let inner_projection = Self::peel_to_inner_projection(
                    unnest.input.as_ref(),
                )
                .ok_or_else(|| {
                    internal_datafusion_err!(
                        "Unnest input is not a Projection: {:?}",
                        unnest.input
                    )
                })?;

                flatten.alias(Some(ast::TableAlias {
                    name: Ident::with_quote('"', &flatten_alias_name),
                    columns: vec![],
                    explicit: true,
                    at: None,
                }));

                if !select.already_projected() {
                    self.reconstruct_select_statement(plan, p, select, true)?;
                }

                if matches!(
                    inner_projection.input.as_ref(),
                    LogicalPlan::EmptyRelation(_)
                ) {
                    relation.flatten(flatten);
                    self.select_to_sql_recursively(unnest_plan, query, select, relation)?;
                    return Ok(true);
                }

                self.select_to_sql_recursively(unnest_plan, query, select, relation)?;

                let flatten_factor = flatten.build().map_err(|e| {
                    internal_datafusion_err!("Failed to build FLATTEN: {e}")
                })?;
                let cross_join = ast::Join {
                    relation: flatten_factor,
                    global: false,
                    join_operator: ast::JoinOperator::CrossJoin(
                        ast::JoinConstraint::None,
                    ),
                };
                if let Some(mut from) = select.pop_from() {
                    from.push_join(cross_join);
                    select.push_from(from);
                } else {
                    let mut twj = TableWithJoinsBuilder::default();
                    twj.push_join(cross_join);
                    select.push_from(twj);
                }

                return Ok(true);
            }
        }

        Ok(false)
    }

    fn project_window_output(
        &self,
        window_expr: &[Expr],
        select: &mut SelectBuilder,
        agg: Option<&Aggregate>,
    ) -> Result<()> {
        for expr in window_expr {
            // A hand-built plan can put a window right above an aggregate.
            // SQL wraps windows in a projection which handles normalization.
            let expr = if let Some(agg) = agg {
                unproject_agg_exprs(expr.clone(), agg, None)?
            } else {
                expr.clone()
            };
            select.append_projection(self.select_item_to_sql(&expr)?);
        }
        Ok(())
    }

    fn window_input_requires_derived_subquery(plan: &LogicalPlan) -> bool {
        // These operators either produce a SELECT list or apply SQL clauses
        // that are evaluated after window functions in a single SELECT block.
        // Keep them below the Window node by emitting a derived table.
        matches!(
            plan,
            LogicalPlan::Projection(_)
                | LogicalPlan::Distinct(_)
                | LogicalPlan::Limit(_)
                | LogicalPlan::Sort(_)
                | LogicalPlan::Union(_)
        )
    }

    fn window_to_sql_with_derived_input(
        &self,
        window: &Window,
        select: &mut SelectBuilder,
        relation: &mut RelationBuilder,
    ) -> Result<()> {
        let input_alias = "derived_window_input";
        self.derive(
            window.input.as_ref(),
            relation,
            Some(self.new_table_alias(input_alias.to_string(), vec![])),
            false,
        )?;

        let input_schema = window.input.schema();
        let mut alias_rewriter = TableAliasRewriter {
            table_schema: input_schema.as_ref(),
            alias_name: TableReference::bare(input_alias),
            rewrite_unqualified: true,
        };
        let window_expr = window
            .window_expr
            .iter()
            .map(|expr| expr.clone().rewrite(&mut alias_rewriter).data())
            .collect::<Result<Vec<_>>>()?;

        select.project_source(input_schema.fields().len());
        self.project_window_output(&window_expr, select, None)
    }

    pub(super) fn existence_inputs(join: &Join) -> Option<(&LogicalPlan, &LogicalPlan)> {
        match join.join_type {
            JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark => {
                Some((&join.left, &join.right))
            }
            JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark => {
                Some((&join.right, &join.left))
            }
            _ => None,
        }
    }

    fn existence_input_to_sql(
        &self,
        input: &LogicalPlan,
        query: &mut Option<QueryBuilder>,
        select: &mut SelectBuilder,
        relation: &mut RelationBuilder,
    ) -> Result<()> {
        let Some(fields) = self.inputs.derived() else {
            // A passthrough has no SQL scope of its own. The owning SELECT
            // already projects its columns, while the predicate may need more.
            let input = match input {
                LogicalPlan::Projection(p)
                    if matches!(p.input.as_ref(), LogicalPlan::TableScan(_)) =>
                {
                    p.input.as_ref()
                }
                input => input,
            };
            return self.select_to_sql_recursively(input, query, select, relation);
        };
        self.derive_bound_input(input, relation, fields)
    }

    #[inline(never)]
    fn existence_join_to_sql(
        &self,
        join: &Join,
        retained: &LogicalPlan,
        tested: &LogicalPlan,
        query: &mut Option<QueryBuilder>,
        select: &mut SelectBuilder,
        relation: &mut RelationBuilder,
    ) -> Result<()> {
        if !select.already_projected() {
            select.projection(self.input_select_items(&join.schema)?);
        }
        if let SelectInputs::Mark(mark) = &self.inputs {
            let renderer = self.with_inputs(&mark.retained);
            let Some(column) = &mark.computed else {
                return renderer
                    .existence_input_to_sql(retained, query, select, relation);
            };
            let mut items = retained
                .schema()
                .columns()
                .iter()
                .map(|field| renderer.col_to_sql(field).map(ast::SelectItem::UnnamedExpr))
                .collect::<Result<Vec<_>>>()?;
            items.push(ast::SelectItem::ExprWithAlias {
                expr: mark.predicate.clone(),
                alias: self.column_alias_to_sql(&column.name)?,
            });
            let mut body = SelectBuilder::default();
            body.projection(items);
            let mut derived = DerivedRelationBuilder::default();
            derived
                .lateral(false)
                .alias(None)
                .subquery(renderer.existence_query(retained, body)?);
            relation.derived(derived);
            return Ok(());
        }
        let inputs = self.join_inputs();
        let renderer = inputs.as_ref().map_or(self, |pair| &pair[0]);
        renderer.existence_input_to_sql(retained, query, select, relation)?;
        select.selection(Some(renderer.existence_predicate(join, tested)?));
        Ok(())
    }

    #[inline(never)]
    pub(super) fn existence_predicate(
        &self,
        join: &Join,
        tested: &LogicalPlan,
    ) -> Result<ast::Expr> {
        // The same unqualified binding can occur on both sides. Resolve
        // each key against its own input before combining the predicates.
        let mut inner = self.correlated_query();
        inner.inputs = inner.bind_tested_input(tested)?;
        let mut body = SelectBuilder::default();
        let retained_is_left = matches!(
            join.join_type,
            JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark
        );
        let (left, right) = if retained_is_left {
            (self, &inner)
        } else {
            (&inner, self)
        };
        let negated = matches!(join.join_type, JoinType::LeftAnti | JoinType::RightAnti);
        let value_keys = if join.null_aware {
            if join.on.is_empty()
                || join.null_equality != NullEquality::NullEqualsNothing
                || join.null_aware_value_keys > join.on.len()
                || (join.null_aware_value_keys == 0 && join.on.len() != 1)
            {
                return not_impl_err!("Cannot identify null-aware membership keys");
            }
            join.null_aware_value_keys.max(1)
        } else {
            0
        };
        if let Some(filter) = &join.filter {
            let both = self.with_inputs(&SelectInputs::join(
                self.inputs.clone(),
                inner.inputs.clone(),
            ));
            body.selection(Some(both.expr_to_sql(filter)?));
        }
        let mut values = vec![];
        let mut items = vec![];
        for (index, (l, r)) in join.on.iter().enumerate() {
            let l = left.expr_to_sql(l)?;
            let r = right.expr_to_sql(r)?;
            if index < value_keys {
                let (outer, inner) = if retained_is_left { (l, r) } else { (r, l) };
                values.push(outer);
                items.push(ast::SelectItem::UnnamedExpr(inner));
            } else {
                let key = self.join_key_to_sql(l, r, join.null_equality)?;
                body.selection(Some(
                    if join.null_equality == NullEquality::NullEqualsNothing {
                        ast::Expr::Nested(Box::new(key))
                    } else {
                        key
                    },
                ));
            }
        }
        if items.is_empty() {
            items.push(ast::SelectItem::UnnamedExpr(ast::Expr::value(
                ast::Value::Number("1".into(), false),
            )));
        }
        body.projection(items);
        let subquery = inner.existence_query(tested, body)?;
        let predicate = if values.is_empty() {
            ast::Expr::Exists { subquery, negated }
        } else {
            let expr = if values.len() == 1 {
                values.pop().unwrap()
            } else {
                ast::Expr::Tuple(values)
            };
            ast::Expr::InSubquery {
                expr: Box::new(expr),
                subquery,
                negated,
            }
        };
        Ok(predicate)
    }

    fn existence_query(
        &self,
        input: &LogicalPlan,
        mut body: SelectBuilder,
    ) -> Result<Box<ast::Query>> {
        let mut subquery = Some(QueryBuilder::default());
        body.push_from(TableWithJoinsBuilder::default());
        let mut source = RelationBuilder::default();
        self.existence_input_to_sql(input, &mut subquery, &mut body, &mut source)?;
        let mut from = body.pop_from().unwrap();
        from.relation(source);
        body.push_from(from);
        let mut subquery = subquery.unwrap();
        subquery.body(Box::new(SetExpr::Select(Box::new(body.into_select()?))));
        Ok(Box::new(subquery.into_query()?))
    }

    fn extract_join_input_table_scan_filters(
        plan: &Arc<LogicalPlan>,
        table_scan_filters: &mut Vec<Expr>,
    ) -> Result<Arc<LogicalPlan>> {
        match try_transform_to_simple_table_scan_with_filters(plan)? {
            Some((plan, filters)) => {
                table_scan_filters.extend(filters);
                Ok(Arc::new(plan))
            }
            None => Ok(Arc::clone(plan)),
        }
    }

    pub(super) fn select_to_sql_recursively(
        &self,
        plan: &LogicalPlan,
        query: &mut Option<QueryBuilder>,
        select: &mut SelectBuilder,
        relation: &mut RelationBuilder,
    ) -> Result<()> {
        let projected = select.already_projected();
        crate::stack::maybe_grow(|| match plan {
            LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(cte)) => {
                self.materialized_cte_to_sql(cte, query, select, relation)
            }
            LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(scan)) => {
                self.materialized_scan_to_sql(scan, select, relation)
            }
            LogicalPlan::RecursiveQuery(recursive) => {
                self.recursive_query_to_sql(recursive, query, relation)
            }
            _ => self.select_to_sql_inner(plan, query, select, relation),
        })?;
        // Only a complete input can supply an implicit star. Operators that
        // choose fields must account for their own output before returning.
        if !projected && relation.has_relation() {
            let width = match plan {
                LogicalPlan::TableScan(scan) => scan.source.schema().fields().len(),
                LogicalPlan::RecursiveQuery(recursive) => {
                    recursive.static_term.schema().fields().len()
                }
                LogicalPlan::SubqueryAlias(alias) => alias.input.schema().fields().len(),
                LogicalPlan::Subquery(subquery) => {
                    subquery.subquery.schema().fields().len()
                }
                LogicalPlan::Values(values) => values.values.first().map_or(0, Vec::len),
                LogicalPlan::EmptyRelation(empty) => empty.schema.fields().len(),
                LogicalPlan::Extension(extension) => {
                    extension.node.schema().fields().len()
                }
                _ => return Ok(()),
            };
            select.project_source(width);
        }
        Ok(())
    }

    fn select_to_sql_inner(
        &self,
        plan: &LogicalPlan,
        query: &mut Option<QueryBuilder>,
        select: &mut SelectBuilder,
        relation: &mut RelationBuilder,
    ) -> Result<()> {
        match plan {
            LogicalPlan::TableScan(scan) => {
                self.table_scan_to_sql(scan, plan, query, select, relation)
            }
            LogicalPlan::Projection(p) => {
                // A column can legitimately need no SQL substitution. It still
                // needs a source, even when no rows reach this projection.
                for (index, expr) in p.expr.iter().enumerate() {
                    if let Expr::Column(column) = expr
                        && p.input.schema().maybe_index_of_column(column).is_none()
                    {
                        return internal_err!(
                            "Projection output at position {} requires '{column}', absent from {}",
                            index + 1,
                            p.input.schema()
                        );
                    }
                }
                // Projection can be top-level plan for unnest relation.
                // The projection generated by the `RecursiveUnnestRewriter`
                // will have at least one expression referencing an unnest
                // placeholder column.
                let unnest_input_type: Option<UnnestInputType> =
                    p.expr.iter().find_map(Self::find_unnest_placeholder);

                // --- UNNEST table factor path (BigQuery, etc.) ---
                // Only fires for a single bare-placeholder projection.
                // Uses peel_to_unnest_with_modifiers (rather than matching
                // p.input directly) to handle Limit/Sort between Projection
                // and Unnest.
                if self.dialect.unnest_as_table_factor()
                    && p.expr.len() == 1
                    && Self::is_bare_unnest_placeholder(&p.expr[0])
                    && let Some((unnest, unnest_plan)) =
                        self.peel_to_unnest_with_modifiers(p.input.as_ref(), query, None)?
                    && let Some(unnest_relation) =
                        self.try_unnest_to_table_factor_sql(unnest)?
                {
                    relation.unnest(unnest_relation);
                    if !select.already_projected() {
                        select.project_source(unnest.schema.fields().len());
                    }
                    return self.select_to_sql_recursively(
                        unnest_plan,
                        query,
                        select,
                        relation,
                    );
                }

                if self.try_projection_unnest_as_lateral_flatten(
                    plan,
                    p,
                    query,
                    select,
                    relation,
                    unnest_input_type.as_ref(),
                )? {
                    return Ok(());
                }

                // If it's a unnest projection, we should provide the table column alias
                // to provide a column name for the unnest relation.
                let columns = if unnest_input_type.is_some() {
                    p.expr
                        .iter()
                        .map(|e| {
                            self.new_ident_quoted_if_needs(e.schema_name().to_string())
                        })
                        .collect()
                } else {
                    vec![]
                };
                // Projection can be top-level plan for derived table
                if select.already_projected() {
                    if let SelectInputs::Passthrough(inputs) = &self.inputs {
                        return self.with_inputs(inputs).select_to_sql_recursively(
                            &p.input, query, select, relation,
                        );
                    }
                    if let Some(fields) = self.inputs.derived() {
                        return self.derive_bound_input(plan, relation, fields);
                    }
                    return self.derive_with_dialect_alias(
                        "derived_projection",
                        plan,
                        relation,
                        unnest_input_type.is_some_and(|t| {
                            matches!(t, UnnestInputType::OuterReference)
                        }),
                        columns,
                    );
                }

                // Without column references nothing in this SELECT carries a
                // global aggregate, so absorbing it would return one row per
                // input row instead of exactly one.
                if p.expr.iter().all(|expr| expr.column_refs().is_empty())
                    && let Some(aggregate) = find_agg_node_within_select(plan, true)
                    && aggregate.group_expr.is_empty()
                    && !self.projection_owns_captured_aggregate(plan, aggregate)?
                {
                    self.derive_with_dialect_alias(
                        "derived_projection",
                        p.input.as_ref(),
                        relation,
                        false,
                        vec![],
                    )?;
                    let items = self
                        .projection_exprs_or_fallback(p)
                        .iter()
                        .map(|expr| self.select_item_to_sql(expr))
                        .collect::<Result<Vec<_>>>()?;
                    select.projection(items);
                    return Ok(());
                }

                if let SelectInputs::ProjectionInput(fields) = &self.inputs {
                    self.derive_bound_input(&p.input, relation, fields)?;
                    let items = self
                        .projection_exprs_or_fallback(p)
                        .iter()
                        .map(|expr| self.input_select_item(expr, &p.schema))
                        .collect::<Result<Vec<_>>>()?;
                    select.projection(items);
                    return Ok(());
                }
                // For Snowflake FLATTEN: when the outer Projection has
                // UNNEST(...) display-name columns (from SELECT * / SELECT
                // UNNEST(...)), generate a flatten alias now so that
                // reconstruct_select_statement and the downstream Unnest
                // handler both use the same alias.
                if self.dialect.unnest_as_lateral_flatten()
                    && p.expr.iter().any(Self::has_internal_unnest_alias)
                {
                    select.next_flatten_alias();
                }
                // Pre-register FLATTEN table aliases from SubqueryAlias
                // nodes in the plan tree so that
                // reconstruct_select_statement can rewrite column
                // references (e.g. a.col → a.VALUE) before the
                // SubqueryAlias handler runs.
                if self.dialect.unnest_as_lateral_flatten() {
                    Self::collect_flatten_aliases(p.input.as_ref(), select);
                }
                // Walk down through consecutive Sort/Limit nodes, greedily
                // absorbing what can be folded into the SELECT we're
                // building around the Aggregate. A single SQL SELECT can
                // carry at most one `ORDER BY` (applied before `LIMIT`),
                // so the safe shape between us and the Aggregate is
                // `Limit* Sort?` (outer→inner). We stop at the first node
                // that would violate this; that node becomes the
                // subquery boundary, and recursion (seeing
                // `already_projected = true`) wraps it in a derived
                // relation. If we walk all the way to a non-Sort/non-Limit
                // terminator, the entire chain folds into one SELECT.
                //
                // Stacked Sorts with nothing between them collapse to the
                // outermost — the same simplification `EnforceSorting`
                // applies on the physical side — but only when no Limit
                // has been absorbed since the previous Sort, since the
                // inner Sort would otherwise be determining which rows
                // the Limit keeps.
                //
                // The fold is collected here without touching `query`
                // (apart from non-literal direct Limits, which don't
                // depend on projection form). Once we know whether every
                // Sort/Limit was absorbed we can pick the right
                // projection form and emit `ORDER BY` with or without
                // unprojection.
                let mut cur = p.input.as_ref();
                let mut absorbed_sort: Option<&Sort> = None;
                let mut combined_skip: usize = 0;
                let mut combined_fetch: Option<usize> = None;
                let mut have_combined_limit = false;
                let mut have_direct_limit = false;
                let mut have_order_by = false;
                loop {
                    match cur {
                        LogicalPlan::Limit(limit) => {
                            if have_order_by {
                                // Limit-below-Sort: `ORDER BY … LIMIT N`
                                // would apply the sort first, but the
                                // logical plan applies the Limit first.
                                break;
                            }
                            let skip_lit = limit.get_skip_type()?;
                            let fetch_lit = limit.get_fetch_type()?;
                            match (skip_lit, fetch_lit) {
                                (SkipType::Literal(s), FetchType::Literal(f)) => {
                                    if have_direct_limit {
                                        break;
                                    }
                                    if have_combined_limit {
                                        // outer = already-accumulated;
                                        // inner = this Limit. Same merge
                                        // rule as the optimizer.
                                        let (cs, cf) = combine_limit(
                                            combined_skip,
                                            combined_fetch,
                                            s,
                                            f,
                                        );
                                        combined_skip = cs;
                                        combined_fetch = cf;
                                    } else {
                                        combined_skip = s;
                                        combined_fetch = f;
                                        have_combined_limit = true;
                                    }
                                }
                                _ => {
                                    if have_combined_limit || have_direct_limit {
                                        // Cannot safely merge a
                                        // non-literal Limit with a prior
                                        // one; let recursion handle it.
                                        break;
                                    }
                                    let Some(query_ref) = query.as_mut() else {
                                        return internal_err!(
                                            "Limit operator only valid in a statement context."
                                        );
                                    };
                                    if let Some(fetch) = &limit.fetch {
                                        query_ref.limit(Some(self.expr_to_sql(fetch)?));
                                    }
                                    if let Some(skip) = &limit.skip {
                                        query_ref.offset(Some(ast::Offset {
                                            rows: ast::OffsetRows::None,
                                            value: self.expr_to_sql(skip)?,
                                        }));
                                    }
                                    have_direct_limit = true;
                                }
                            }
                            cur = limit.input.as_ref();
                        }
                        LogicalPlan::Sort(sort) if sort.fetch.is_some() => {
                            // `Sort { fetch }` is logically
                            // `Limit(fetch) -> Sort`. Try to absorb the
                            // virtual Limit first; only if that succeeds
                            // do we absorb the Sort. Otherwise we'd
                            // silently drop the fetch.
                            let fetch = sort.fetch.expect("guarded above");
                            if have_order_by {
                                // The virtual Limit would sit below an
                                // already-absorbed outer Sort.
                                break;
                            }
                            if have_direct_limit {
                                // Cannot combine a literal fetch with a
                                // non-literal direct Limit; let the
                                // derived subquery preserve both.
                                break;
                            }
                            if have_combined_limit {
                                let (cs, cf) = combine_limit(
                                    combined_skip,
                                    combined_fetch,
                                    0,
                                    Some(fetch),
                                );
                                combined_skip = cs;
                                combined_fetch = cf;
                            } else {
                                combined_skip = 0;
                                combined_fetch = Some(fetch);
                                have_combined_limit = true;
                            }
                            // Now the Sort itself. We know
                            // `!have_order_by` from the check above.
                            absorbed_sort = Some(sort);
                            have_order_by = true;
                            cur = sort.input.as_ref();
                        }
                        LogicalPlan::Sort(sort) => {
                            // Sort without `fetch`.
                            if have_order_by {
                                // Outer Sort already absorbed; the inner
                                // Sort is reordered by it and is
                                // conventionally dropped, matching
                                // `EnforceSorting` on the physical side.
                                cur = sort.input.as_ref();
                                continue;
                            }
                            absorbed_sort = Some(sort);
                            have_order_by = true;
                            cur = sort.input.as_ref();
                        }
                        _ => break,
                    }
                }

                // `fully_absorbed` is the bottom-up algorithm's "walked
                // all the way to the terminator without stopping": the
                // Aggregate/Window will live in the same SELECT as this
                // Projection, so we can unproject sort exprs and let
                // `reconstruct_select_statement` claim it.
                let fully_absorbed =
                    !matches!(cur, LogicalPlan::Limit(_) | LogicalPlan::Sort(_));
                let found_agg =
                    self.reconstruct_select_statement(plan, p, select, fully_absorbed)?;

                // Whether to bother emitting the absorbed clauses: only
                // if there's an Aggregate either claimed in this SELECT
                // or about to live in a derived subquery below us. If
                // there's nothing aggregate-like to fold over, fall
                // through and let the normal recursion handle the
                // Projection's input.
                let agg_below =
                    !fully_absorbed && find_agg_node_within_select(plan, true).is_some();
                if !(found_agg || agg_below) {
                    return self.select_to_sql_recursively(
                        p.input.as_ref(),
                        query,
                        select,
                        relation,
                    );
                }

                if let Some(sort) = absorbed_sort {
                    let Some(query_ref) = query.as_mut() else {
                        return internal_err!(
                            "Sort operator only valid in a statement context."
                        );
                    };
                    let sort_exprs: Vec<SortExpr> = if fully_absorbed {
                        let agg =
                            find_agg_node_within_select(plan, select.already_projected());
                        sort.expr
                            .iter()
                            .map(|sort_expr| {
                                Self::unproject_sort_expr_in_scope(
                                    sort_expr.clone(),
                                    agg,
                                    sort.input.as_ref(),
                                )
                            })
                            .collect::<Result<Vec<_>>>()?
                    } else {
                        sort.expr.clone()
                    };
                    query_ref.order_by(self.sorts_to_sql(&sort_exprs, None)?);
                }
                if have_combined_limit {
                    let Some(query_ref) = query.as_mut() else {
                        return internal_err!(
                            "Limit operator only valid in a statement context."
                        );
                    };
                    if let Some(fetch) = combined_fetch {
                        query_ref.limit(Some(ast::Expr::value(ast::Value::Number(
                            fetch.to_string(),
                            false,
                        ))));
                    }
                    if combined_skip > 0 {
                        query_ref.offset(Some(ast::Offset {
                            rows: ast::OffsetRows::None,
                            value: ast::Expr::value(ast::Value::Number(
                                combined_skip.to_string(),
                                false,
                            )),
                        }));
                    }
                }

                self.select_to_sql_recursively(cur, query, select, relation)
            }
            LogicalPlan::Filter(filter) => {
                if let SelectInputs::FilterInput(fields) = &self.inputs {
                    let source = match filter.input.as_ref() {
                        LogicalPlan::SubqueryAlias(alias) => alias.input.as_ref(),
                        input => input,
                    };
                    if matches!(source, LogicalPlan::Projection(_)) {
                        if !select.already_projected() {
                            select.project_source(source.schema().fields().len());
                        }
                        select.selection(Some(self.expr_to_sql(&filter.predicate)?));
                        return self.derive_bound_input(&filter.input, relation, fields);
                    }
                }
                let window = find_window_nodes_within_select(
                    plan,
                    None,
                    select.already_projected(),
                );
                let agg = find_agg_node_within_select(plan, select.already_projected());

                if let (Some(window), true) =
                    (window.as_deref(), self.dialect.supports_qualify())
                {
                    let mut unprojected =
                        unproject_window_exprs(filter.predicate.clone(), window)?;
                    if let Some(agg) = agg {
                        unprojected =
                            UnparserAggScope::new(agg).prepare(unprojected, None)?;
                    }
                    let filter_expr = self.expr_to_sql(&unprojected)?;
                    select.qualify(Some(filter_expr));
                } else if let Some(agg) = agg {
                    let unprojected = UnparserAggScope::new(agg)
                        .prepare(filter.predicate.clone(), None)?;
                    let filter_expr = self.expr_to_sql(&unprojected)?;
                    select.having(Some(filter_expr));
                } else {
                    let filter_expr = self.expr_to_sql(&filter.predicate)?;
                    select.selection(Some(filter_expr));
                }

                self.select_to_sql_recursively(
                    filter.input.as_ref(),
                    query,
                    select,
                    relation,
                )
            }
            LogicalPlan::Limit(limit) => {
                // Limit can be top-level plan for derived table
                if select.already_projected() {
                    return self.derive_with_dialect_alias(
                        "derived_limit",
                        plan,
                        relation,
                        false,
                        vec![],
                    );
                }
                if let Some(fetch) = &limit.fetch {
                    let Some(query) = query.as_mut() else {
                        return internal_err!(
                            "Limit operator only valid in a statement context."
                        );
                    };
                    query.limit(Some(self.expr_to_sql(fetch)?));
                }

                if let Some(skip) = &limit.skip {
                    let Some(query) = query.as_mut() else {
                        return internal_err!(
                            "Offset operator only valid in a statement context."
                        );
                    };

                    query.offset(Some(ast::Offset {
                        rows: ast::OffsetRows::None,
                        value: self.expr_to_sql(skip)?,
                    }));
                }

                self.select_to_sql_recursively(
                    limit.input.as_ref(),
                    query,
                    select,
                    relation,
                )
            }
            LogicalPlan::Sort(sort) => {
                // Sort can be top-level plan for derived table
                if select.already_projected() {
                    return self.derive_with_dialect_alias(
                        "derived_sort",
                        plan,
                        relation,
                        false,
                        vec![],
                    );
                }

                let Some(query_ref) = query else {
                    return internal_err!(
                        "Sort operator only valid in a statement context."
                    );
                };

                if let Some(fetch) = sort.fetch {
                    query_ref.limit(Some(ast::Expr::value(ast::Value::Number(
                        fetch.to_string(),
                        false,
                    ))));
                }

                let agg = find_agg_node_within_select(plan, select.already_projected());
                // unproject sort expressions
                let sort_exprs: Vec<SortExpr> = sort
                    .expr
                    .iter()
                    .map(|sort_expr| {
                        Self::unproject_sort_expr_in_scope(
                            sort_expr.clone(),
                            agg,
                            sort.input.as_ref(),
                        )
                    })
                    .collect::<Result<Vec<_>>>()?;

                query_ref.order_by(self.sorts_to_sql(&sort_exprs, Some(&sort.input))?);

                self.select_to_sql_recursively(
                    sort.input.as_ref(),
                    query,
                    select,
                    relation,
                )
            }
            LogicalPlan::Aggregate(agg) => {
                // Aggregation can be already handled in the projection case
                if !select.already_projected() {
                    let unparser_agg_scope = UnparserAggScope::new(agg);
                    // The query returns aggregate and group expressions. If that weren't the case,
                    // the aggregate would have been placed inside a projection, making the check above^ false
                    let exprs: Vec<_> = agg
                        .aggr_expr
                        .iter()
                        .chain(agg.group_expr.iter())
                        .cloned()
                        .map(|expr| {
                            self.select_item_to_sql(&unparser_agg_scope.normalize(expr)?)
                        })
                        .collect::<Result<Vec<_>>>()?;
                    select.projection(exprs);

                    select.group_by(ast::GroupByExpr::Expressions(
                        agg.explicit_group_exprs()?
                            .iter()
                            .cloned()
                            .map(|expr| {
                                self.expr_to_sql(&unparser_agg_scope.normalize(expr)?)
                            })
                            .collect::<Result<Vec<_>>>()?,
                        vec![],
                    ));
                } else if Self::contains_aggregate_before_relation(agg.input.as_ref()) {
                    return self.derive_with_dialect_alias(
                        "derived_aggregate",
                        agg.input.as_ref(),
                        relation,
                        false,
                        vec![],
                    );
                }

                self.select_to_sql_recursively(
                    agg.input.as_ref(),
                    query,
                    select,
                    relation,
                )
            }
            LogicalPlan::Distinct(distinct) => {
                // Distinct can be top-level plan for derived table
                if select.already_projected() {
                    return self.derive_with_dialect_alias(
                        "derived_distinct",
                        plan,
                        relation,
                        false,
                        vec![],
                    );
                }

                // If this distinct is the parent of a Union and we're in a query context,
                // then we need to unparse as a `UNION` rather than a `UNION ALL`.
                if let Distinct::All(input) = distinct
                    && matches!(input.as_ref(), LogicalPlan::Union(_))
                    && let Some(query_mut) = query.as_mut()
                {
                    query_mut.distinct_union();
                    return self.select_to_sql_recursively(
                        input.as_ref(),
                        query,
                        select,
                        relation,
                    );
                }

                let (select_distinct, input) = match distinct {
                    Distinct::All(input) => (ast::Distinct::Distinct, input.as_ref()),
                    Distinct::On(on) => {
                        let exprs = on
                            .on_expr
                            .iter()
                            .map(|e| self.expr_to_sql(e))
                            .collect::<Result<Vec<_>>>()?;
                        let items = on
                            .select_expr
                            .iter()
                            .map(|e| self.select_item_to_sql(e))
                            .collect::<Result<Vec<_>>>()?;
                        if let Some(sort_expr) = &on.sort_expr {
                            if let Some(query_ref) = query {
                                query_ref.order_by(self.sorts_to_sql(sort_expr, None)?);
                            } else {
                                return internal_err!(
                                    "Sort operator only valid in a statement context."
                                );
                            }
                        }
                        select.projection(items);
                        (ast::Distinct::On(exprs), on.input.as_ref())
                    }
                };
                select.distinct(Some(select_distinct));
                self.select_to_sql_recursively(input, query, select, relation)
            }
            LogicalPlan::Join(join) => {
                if let Some((retained, tested)) = Self::existence_inputs(join) {
                    if let Some(fields) = self.inputs.derived() {
                        if !select.already_projected() {
                            select.projection(self.input_select_items(&join.schema)?);
                        }
                        return self.derive_bound_input(plan, relation, fields);
                    }
                    return self.existence_join_to_sql(
                        join, retained, tested, query, select, relation,
                    );
                }

                let (left_plan, right_plan) = (&join.left, &join.right);
                let inputs = self.join_inputs();
                let [left, right] = inputs
                    .as_ref()
                    .map_or([self, self], |pair| [&pair[0], &pair[1]]);
                if join.join_type == JoinType::Inner
                    && join.on.is_empty()
                    && join.filter.is_none()
                {
                    // A SELECT without FROM contributes one empty tuple. It
                    // cannot anchor a SQL join, but it is the product identity.
                    for (input, other, renderer) in [
                        (left_plan, right_plan, right),
                        (right_plan, left_plan, left),
                    ] {
                        if Self::is_cross_join_identity(input) {
                            return renderer.select_to_sql_recursively(
                                other, query, select, relation,
                            );
                        }
                    }
                }
                let mut table_scan_filters = vec![];
                let left_plan = Self::extract_join_input_table_scan_filters(
                    left_plan,
                    &mut table_scan_filters,
                )?;
                let right_plan = Self::extract_join_input_table_scan_filters(
                    right_plan,
                    &mut table_scan_filters,
                )?;

                self.project_join_output(
                    select,
                    &join.schema,
                    join.join_constraint,
                    &left_plan,
                    &right_plan,
                )?;
                let left_plan =
                    Self::unwrap_qualified_passthrough_join_projection(left_plan);
                left.select_to_sql_recursively(
                    left_plan.as_ref(),
                    query,
                    select,
                    relation,
                )?;

                let mut right_relation = RelationBuilder::default();
                if let Some(nested_relation) =
                    right.join_input_to_nested_relation(right_plan.as_ref(), query)?
                {
                    right_relation = nested_relation;
                } else {
                    right.select_to_sql_recursively(
                        right_plan.as_ref(),
                        query,
                        select,
                        &mut right_relation,
                    )?;
                }

                let (join_filters, where_filters) = Self::split_join_on_and_where_filters(
                    join.join_type,
                    join.filter.as_ref(),
                    table_scan_filters,
                );
                for filter in where_filters {
                    let filter_expr = self.expr_to_sql(&filter)?;
                    select.selection(Some(filter_expr));
                }

                let join_constraint = self.join_constraint_to_sql(
                    join.join_constraint,
                    &join.on,
                    join_filters.as_ref(),
                    join.null_equality,
                )?;

                let Ok(Some(relation)) = right_relation.into_table_factor() else {
                    return internal_err!("Failed to build right relation");
                };
                let ast_join = ast::Join {
                    relation,
                    global: false,
                    join_operator: self
                        .join_operator_to_sql(join.join_type, join_constraint)?,
                };
                let mut from = select.pop_from().unwrap();
                from.push_join(ast_join);
                select.push_from(from);
                Ok(())
            }
            LogicalPlan::AsOfJoin(join) => {
                self.asof_join_to_sql(join, query, select, relation)
            }
            LogicalPlan::SubqueryAlias(plan_alias) => {
                if let Some(fields) = self.inputs.derived() {
                    return self.derive_bound_input(plan, relation, fields);
                }
                let (plan, mut columns) =
                    subquery_alias_inner_query_and_columns(plan_alias);
                if let LogicalPlan::Subquery(subquery) = plan {
                    return self.derive(
                        &subquery.subquery,
                        relation,
                        Some(self.new_table_alias(
                            plan_alias.alias.table().to_string(),
                            columns,
                        )),
                        true,
                    );
                }
                let unparsed_table_scan = self.unparse_table_scan_pushdown(
                    plan,
                    Some(plan_alias.alias.clone()),
                    select.already_projected(),
                )?;

                // If the (possibly rewritten) inner plan builds its own
                // SELECT clauses (e.g. Aggregate adds GROUP BY, Window adds
                // OVER, etc.) and unparse_table_scan_pushdown couldn't reduce it,
                // we must emit a derived subquery: (SELECT ...) AS alias.
                // Without this, the recursive handler would merge those clauses
                // into the outer SELECT, losing the subquery structure entirely.
                // Also, do not add a table alias past a Filter, as otherwise the predicates might
                // refer to invalid tables.
                if (unparsed_table_scan.is_none()
                    && Self::requires_derived_subquery(plan))
                    || matches!(plan, LogicalPlan::Filter(_))
                {
                    // When the dialect does not support column aliases in
                    // table aliases (e.g. SQLite), inject the aliases into
                    // the inner projection before wrapping as a derived
                    // subquery.
                    if !columns.is_empty()
                        && !self.dialect.supports_column_alias_in_table_alias()
                    {
                        let Ok(rewritten_plan) =
                            inject_column_aliases_into_subquery(plan.clone(), columns)
                        else {
                            return internal_err!(
                                "Failed to transform SubqueryAlias plan"
                            );
                        };
                        return self.derive(
                            &rewritten_plan,
                            relation,
                            Some(self.new_table_alias(
                                plan_alias.alias.table().to_string(),
                                vec![],
                            )),
                            false,
                        );
                    }
                    return self.derive(
                        plan,
                        relation,
                        Some(self.new_table_alias(
                            plan_alias.alias.table().to_string(),
                            columns,
                        )),
                        false,
                    );
                }

                // if the child plan is a TableScan with pushdown operations, we don't need to
                // create an additional subquery for it
                if !select.already_projected() && unparsed_table_scan.is_none() {
                    select.project_source(plan.schema().fields().len());
                }
                let plan = unparsed_table_scan.unwrap_or_else(|| plan.clone());
                if !columns.is_empty()
                    && !self.dialect.supports_column_alias_in_table_alias()
                {
                    // Instead of specifying column aliases as part of the outer table, inject them directly into the inner projection
                    let rewritten_plan =
                        match inject_column_aliases_into_subquery(plan, columns) {
                            Ok(p) => p,
                            Err(e) => {
                                return internal_err!(
                                    "Failed to transform SubqueryAlias plan: {e}"
                                );
                            }
                        };

                    columns = vec![];

                    self.select_to_sql_recursively(
                        &rewritten_plan,
                        query,
                        select,
                        relation,
                    )
                } else {
                    self.select_to_sql_recursively(&plan, query, select, relation)
                }?;

                relation.alias(Some(
                    self.new_table_alias(plan_alias.alias.table().to_string(), columns),
                ));

                // If this SubqueryAlias wraps a FLATTEN (Snowflake unnest),
                // register the alias so the outer Projection can rewrite
                // column references to use VALUE.
                if self.dialect.unnest_as_lateral_flatten()
                    && find_unnest_node_until_relation(plan_alias.input.as_ref())
                        .is_some()
                {
                    select.add_flatten_table_alias(plan_alias.alias.table().to_string());
                }

                Ok(())
            }
            LogicalPlan::Union(union) => {
                // Covers cases where the UNION is a subquery and the projection is at the top level
                if select.already_projected() {
                    return self.derive_with_dialect_alias(
                        "derived_union",
                        plan,
                        relation,
                        false,
                        vec![],
                    );
                }

                let input_exprs: Vec<SetExpr> = union
                    .inputs
                    .iter()
                    .map(|input| {
                        let mut branch = self.same_query();
                        branch.bind_input_columns(input)?;
                        branch.select_to_sql_expr(input, query)
                    })
                    .collect::<Result<Vec<_>>>()?;

                assert_or_internal_err!(
                    input_exprs.len() >= 2,
                    "UNION operator requires at least 2 inputs"
                );

                let set_quantifier =
                    if query.as_ref().is_some_and(|q| q.is_distinct_union()) {
                        // Setting the SetQuantifier to None will unparse as a `UNION`
                        // rather than a `UNION ALL`.
                        ast::SetQuantifier::None
                    } else {
                        ast::SetQuantifier::All
                    };

                // Build the union expression tree bottom-up by reversing the order
                // note that we are also swapping left and right inputs because of the rev
                let union_expr = input_exprs
                    .into_iter()
                    .rev()
                    .reduce(|a, b| SetExpr::SetOperation {
                        op: ast::SetOperator::Union,
                        set_quantifier,
                        left: Box::new(b),
                        right: Box::new(a),
                    })
                    .unwrap();

                let Some(query) = query.as_mut() else {
                    return internal_err!(
                        "UNION ALL operator only valid in a statement context"
                    );
                };
                query.body(Box::new(union_expr));

                Ok(())
            }
            LogicalPlan::Window(window) => {
                // Window nodes are usually handled simultaneously with Projection
                // nodes, where projected columns are unprojected back into their
                // corresponding window expressions. Manually built plans can have
                // Window nodes without an enclosing Projection, so in that case
                // the Window node itself must contribute its output expressions.
                let project_window_output = !select.already_projected();
                if project_window_output
                    && Self::window_input_requires_derived_subquery(window.input.as_ref())
                {
                    return self
                        .window_to_sql_with_derived_input(window, select, relation);
                }

                let agg = if project_window_output {
                    find_agg_node_within_select(plan, false)
                } else {
                    None
                };

                self.select_to_sql_recursively(
                    window.input.as_ref(),
                    query,
                    select,
                    relation,
                )?;

                if project_window_output {
                    self.project_window_output(&window.window_expr, select, agg)?;
                }

                Ok(())
            }
            LogicalPlan::EmptyRelation(empty) if !empty.produce_one_row => {
                if let Some(fields) = self.inputs.derived() {
                    return self.derive_bound_input(plan, relation, fields);
                }
                self.derive_relation_input(plan, relation)?;
                Ok(())
            }
            LogicalPlan::EmptyRelation(_) => {
                // An EmptyRelation could be behind an UNNEST node. If the dialect supports UNNEST as a table factor,
                // a TableRelationBuilder will be created for the UNNEST node first.
                if !relation.has_relation() {
                    relation.empty();
                }
                Ok(())
            }
            LogicalPlan::Values(_) => {
                self.derive_with_dialect_alias("values", plan, relation, false, vec![])
            }
            LogicalPlan::Extension(extension) => {
                if let Some(expansion) = extension
                    .node
                    .as_any()
                    .downcast_ref::<TableFunctionExpansion>()
                {
                    return self.expansion_to_sql(
                        expansion,
                        plan.schema(),
                        None,
                        false,
                        relation,
                    );
                }
                if let Some(set) = extension.node.as_any().downcast_ref::<SetOperation>()
                {
                    let op = match set.kind() {
                        SetOperationKind::ExceptAll => ast::SetOperator::Except,
                        SetOperationKind::IntersectAll => ast::SetOperator::Intersect,
                        SetOperationKind::IntersectAllWithRequiredFields => {
                            return not_impl_err!(
                                "SQL cannot represent this INTERSECT ALL output nullability"
                            );
                        }
                    };
                    if select.already_projected() || query.is_none() {
                        return self.derive_with_dialect_alias(
                            "derived_set",
                            plan,
                            relation,
                            false,
                            vec![],
                        );
                    }
                    let (left, right) = set.sides();
                    let body =
                        self.set_operation_sql(left, right, op, ast::SetQuantifier::All)?;
                    query.as_mut().unwrap().body(Box::new(body));
                    return Ok(());
                }
                let mut query = query.as_mut();
                self.extension_to_sql(
                    extension.node.as_ref(),
                    &mut query,
                    &mut Some(select),
                    &mut Some(relation),
                )
            }
            LogicalPlan::Unnest(unnest) => {
                if !unnest.struct_type_columns.is_empty() {
                    if self.dialect.unnest_as_lateral_flatten() {
                        return not_impl_err!(
                            "Snowflake FLATTEN cannot unparse struct unnest: \
                             DataFusion expands struct fields into columns (horizontal), \
                             but Snowflake FLATTEN expands them into rows (vertical). \
                             Columns: {:?}",
                            unnest.struct_type_columns
                        );
                    }
                    return internal_err!(
                        "Struct type columns are not currently supported in UNNEST: {:?}",
                        unnest.struct_type_columns
                    );
                }

                // For Snowflake FLATTEN: if the relation hasn't been set yet
                // (UNNEST was in SELECT clause, not FROM clause), set the FLATTEN
                // relation here so the FROM clause is emitted.
                if self.dialect.unnest_as_lateral_flatten()
                    && !relation.has_relation()
                    && let Some(mut flatten_relation) =
                        self.try_unnest_to_lateral_flatten_sql(unnest)?
                {
                    // Use the alias already generated by the Projection
                    // handler so SELECT items and the FLATTEN relation
                    // reference the same name.
                    if let Some(alias) = select.current_flatten_alias() {
                        flatten_relation.alias(Some(ast::TableAlias {
                            name: Ident::with_quote('"', &alias),
                            columns: vec![],
                            explicit: true,
                            at: None,
                        }));
                    }
                    relation.flatten(flatten_relation);
                }

                // In the case of UNNEST, the Unnest node is followed by a duplicate Projection node that we should skip.
                // Otherwise, there will be a duplicate SELECT clause.
                // | Projection: table.col1, UNNEST(table.col2)
                // |   Unnest: UNNEST(table.col2)
                // |     Projection: table.col1, table.col2 AS UNNEST(table.col2)
                // |       Filter: table.col3 = Int64(3)
                // |         TableScan: table projection=None
                if let Some(p) = Self::peel_to_inner_projection(unnest.input.as_ref()) {
                    // Skip the inner Projection (synthetic rewriter node)
                    // and continue with its input.
                    self.select_to_sql_recursively(&p.input, query, select, relation)
                } else {
                    internal_err!("Unnest input is not a Projection: {unnest:?}")
                }
            }
            LogicalPlan::Subquery(subquery)
                if find_unnest_node_until_relation(subquery.subquery.as_ref())
                    .is_some() =>
            {
                if self.dialect.unnest_as_table_factor()
                    || self.dialect.unnest_as_lateral_flatten()
                {
                    self.select_to_sql_recursively(
                        subquery.subquery.as_ref(),
                        query,
                        select,
                        relation,
                    )
                } else {
                    self.derive_with_dialect_alias(
                        "derived_unnest",
                        subquery.subquery.as_ref(),
                        relation,
                        true,
                        vec![],
                    )
                }
            }
            LogicalPlan::Subquery(subquery) => self.derive_with_dialect_alias(
                "lateral_subquery",
                &subquery.subquery,
                relation,
                true,
                vec![],
            ),
            _ => {
                not_impl_err!("Unsupported operator: {plan:?}")
            }
        }
    }

    #[inline(never)]
    fn projection_owns_captured_aggregate(
        &self,
        projection: &LogicalPlan,
        aggregate: &Aggregate,
    ) -> Result<bool> {
        let Some(aggregates) = self.outer_aggregates.as_deref() else {
            return Ok(false);
        };
        let uses = projection.apply_subqueries(|subquery| {
            uses_outer_aggregate(subquery, &aggregate.schema, aggregates, 0)
        })?;
        Ok(matches!(uses, TreeNodeRecursion::Stop))
    }

    // Keep table-function arguments out of the recursive plan unparser's frame.
    #[inline(never)]
    fn table_scan_to_sql(
        &self,
        scan: &TableScan,
        plan: &LogicalPlan,
        query: &mut Option<QueryBuilder>,
        select: &mut SelectBuilder,
        relation: &mut RelationBuilder,
    ) -> Result<()> {
        if let Some(unparsed_table_scan) =
            self.unparse_table_scan_pushdown(plan, None, select.already_projected())?
        {
            return self.select_to_sql_recursively(
                &unparsed_table_scan,
                query,
                select,
                relation,
            );
        }
        if scan.source.cte_work_table_name().is_some() {
            return self.work_table_to_sql(scan, relation);
        }
        let mut builder = TableRelationBuilder::default();
        if let Some((name, args)) = scan.source.table_function_call() {
            let args = args
                .iter()
                .map(|expr| {
                    self.expr_to_sql(expr).map(|expr| {
                        ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(expr))
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            builder
                .name(ast::ObjectName::from(vec![
                    self.new_ident_quoted_if_needs(name.to_owned()),
                ]))
                .args(Some(args))
                .alias(Some(
                    self.new_table_alias(scan.table_name.table().to_owned(), vec![]),
                ));
            relation.table(builder);
            return Ok(());
        }
        let mut table_parts = vec![];
        if let Some(catalog_name) = scan.table_name.catalog() {
            table_parts.push(self.new_ident_quoted_if_needs(catalog_name.to_string()));
        }
        if let Some(schema_name) = scan.table_name.schema() {
            table_parts.push(self.new_ident_quoted_if_needs(schema_name.to_string()));
        }
        table_parts
            .push(self.new_ident_quoted_if_needs(scan.table_name.table().to_string()));
        builder.name(ast::ObjectName::from(table_parts));
        relation.table(builder);

        Ok(())
    }

    // A star expands across the entire FROM. Choose the output here, before
    // either child can replace it with just its own projected fields.
    fn project_join_output(
        &self,
        select: &mut SelectBuilder,
        schema: &DFSchema,
        constraint: JoinConstraint,
        left: &LogicalPlan,
        right: &LogicalPlan,
    ) -> Result<()> {
        if select.already_projected() {
            return Ok(());
        }
        let full_scan = |input: &LogicalPlan| {
            let input = match input {
                LogicalPlan::SubqueryAlias(alias) => alias.input.as_ref(),
                input => input,
            };
            match input {
                LogicalPlan::TableScan(scan) if scan.projection.is_none() => {
                    Some(scan.source.schema().fields().len())
                }
                _ => None,
            }
        };
        let items = if schema.fields().is_empty() {
            self.empty_projection_fallback()
                .iter()
                .map(|expr| self.select_item_to_sql(expr))
                .collect::<Result<_>>()?
        } else if constraint == JoinConstraint::On
            && let (Some(left_width), Some(right_width)) =
                (full_scan(left), full_scan(right))
        {
            select.project_source(left_width + right_width);
            return Ok(());
        } else {
            self.input_select_items(schema)?
        };
        select.projection(items);
        Ok(())
    }

    // Keep ASOF-specific locals out of the recursive plan unparser's stack frame.
    #[inline(never)]
    fn asof_join_to_sql(
        &self,
        join: &AsOfJoin,
        query: &mut Option<QueryBuilder>,
        select: &mut SelectBuilder,
        relation: &mut RelationBuilder,
    ) -> Result<()> {
        self.project_join_output(
            select,
            &join.schema,
            join.join_constraint,
            &join.left,
            &join.right,
        )?;
        let inputs = self.join_inputs();
        let [left, right] = inputs
            .as_ref()
            .map_or([self, self], |pair| [&pair[0], &pair[1]]);
        let left_plan =
            Self::unwrap_qualified_passthrough_join_projection(Arc::clone(&join.left));
        if matches!(
            left_plan.as_ref(),
            LogicalPlan::Join(_) | LogicalPlan::AsOfJoin(_)
        ) || !Self::asof_input_requires_derived(&left_plan)
        {
            left.select_to_sql_recursively(&left_plan, query, select, relation)?;
        } else {
            left.derive_relation_input(&left_plan, relation)?;
        }

        let mut right_relation = RelationBuilder::default();
        if !join.bounds.is_empty() {
            // A WHERE on the join result would discard a failed nearest
            // match instead of looking for the next eligible row.
            let schema = join.left.schema();
            let mut predicates = Vec::with_capacity(join.bounds.len());
            for bound in join.bounds.iter() {
                let Expr::Column(left) = &bound.left else {
                    return internal_err!("Expected a column for the ASOF bound");
                };
                let field = schema.qualified_field(schema.index_of_column(left)?).1;
                predicates.push(Expr::BinaryExpr(BinaryExpr::new(
                    Box::new(Expr::OuterReferenceColumn(Arc::clone(field), left.clone())),
                    bound.op,
                    Box::new(bound.right.clone()),
                )));
            }
            let predicate = datafusion_expr::utils::conjunction(predicates)
                .expect("non-empty ASOF bounds");
            let filtered =
                LogicalPlan::Filter(Filter::try_new(predicate, Arc::clone(&join.right))?);
            let alias = right.relation_alias(filtered.schema())?;
            right.derive(&filtered, &mut right_relation, alias, true)?;
        } else if let Some(nested) =
            right.join_input_to_nested_relation(&join.right, query)?
        {
            right_relation = nested;
        } else if Self::asof_input_requires_derived(&join.right) {
            right.derive_relation_input(&join.right, &mut right_relation)?;
        } else {
            right.select_to_sql_recursively(
                &join.right,
                query,
                select,
                &mut right_relation,
            )?;
        }
        let Ok(Some(relation)) = right_relation.into_table_factor() else {
            return internal_err!("Failed to build ASOF right relation");
        };
        let constraint = self.join_constraint_to_sql(
            join.join_constraint,
            &join.on,
            None,
            NullEquality::NullEqualsNothing,
        )?;
        let match_condition = self.expr_to_sql(&Expr::BinaryExpr(BinaryExpr::new(
            Box::new(join.match_condition.left.clone()),
            join.match_condition.op,
            Box::new(join.match_condition.right.clone()),
        )))?;
        let ast_join = ast::Join {
            relation,
            global: false,
            join_operator: ast::JoinOperator::AsOf {
                match_condition,
                constraint,
            },
        };
        let mut from = select
            .pop_from()
            .ok_or_else(|| internal_datafusion_err!("ASOF left relation is missing"))?;
        from.push_join(ast_join);
        select.push_from(from);

        Ok(())
    }

    /// Walk through transparent nodes (SubqueryAlias) to find the inner
    /// Projection that feeds an Unnest node.
    ///
    /// The inner Projection is created atomically by the
    /// `RecursiveUnnestRewriter` and contains the array expression that the
    /// Unnest operates on. A `SubqueryAlias` (e.g. from a virtual/passthrough
    /// table) may wrap the Projection.
    fn peel_to_inner_projection(plan: &LogicalPlan) -> Option<&Projection> {
        match plan {
            LogicalPlan::Projection(p) => Some(p),
            LogicalPlan::SubqueryAlias(alias) => {
                Self::peel_to_inner_projection(alias.input.as_ref())
            }
            _ => None,
        }
    }

    /// Walk through transparent nodes (Limit, Sort) between the outer
    /// Projection and the Unnest, applying their SQL modifiers (LIMIT,
    /// OFFSET, ORDER BY) to the query builder. Returns the `Unnest` node
    /// and a reference to the enclosing `LogicalPlan` for recursion, or
    /// `Ok(None)` if no Unnest is found.
    ///
    /// By processing Limit/Sort inline and then recursing into the Unnest
    /// plan directly, we bypass the normal Limit/Sort handlers which would
    /// create unwanted derived subqueries (since `already_projected` is
    /// set at the point this is called).
    fn peel_to_unnest_with_modifiers<'a>(
        &self,
        plan: &'a LogicalPlan,
        query: &mut Option<QueryBuilder>,
        flatten_alias: Option<&str>,
    ) -> Result<Option<(&'a Unnest, &'a LogicalPlan)>> {
        match plan {
            LogicalPlan::Unnest(unnest) => Ok(Some((unnest, plan))),
            LogicalPlan::Limit(limit) => {
                if let Some(fetch) = &limit.fetch
                    && let Some(q) = query.as_mut()
                {
                    q.limit(Some(self.expr_to_sql(fetch)?));
                }
                if let Some(skip) = &limit.skip
                    && let Some(q) = query.as_mut()
                {
                    q.offset(Some(ast::Offset {
                        rows: ast::OffsetRows::None,
                        value: self.expr_to_sql(skip)?,
                    }));
                }
                self.peel_to_unnest_with_modifiers(
                    limit.input.as_ref(),
                    query,
                    flatten_alias,
                )
            }
            LogicalPlan::Sort(sort) => {
                let Some(query_ref) = query.as_mut() else {
                    return internal_err!(
                        "Sort between Projection and Unnest requires a statement context."
                    );
                };
                if let Some(fetch) = sort.fetch {
                    query_ref.limit(Some(ast::Expr::value(ast::Value::Number(
                        fetch.to_string(),
                        false,
                    ))));
                }
                // When a flatten_alias is provided, rewrite
                // __unnest_placeholder(...) columns in sort expressions to
                // alias.VALUE so ORDER BY references the FLATTEN output.
                let unnest_node = match sort.input.as_ref() {
                    LogicalPlan::Unnest(u) => Some(u),
                    _ => find_unnest_node_within_select(sort.input.as_ref()),
                };
                let sort_exprs = if let Some(alias) = flatten_alias
                    && let Some(unnest) = unnest_node
                {
                    sort.expr
                        .iter()
                        .map(|s| {
                            let rewritten = unproject_unnest_expr_as_flatten_value(
                                s.expr.clone(),
                                unnest,
                                alias,
                            )?;
                            Ok(SortExpr {
                                expr: rewritten,
                                ..s.clone()
                            })
                        })
                        .collect::<Result<Vec<_>>>()?
                } else {
                    sort.expr.clone()
                };
                query_ref.order_by(self.sorts_to_sql(&sort_exprs, None)?);
                self.peel_to_unnest_with_modifiers(
                    sort.input.as_ref(),
                    query,
                    flatten_alias,
                )
            }
            _ => Ok(None),
        }
    }

    /// Search an expression tree for an unnest placeholder column reference.
    ///
    /// Returns the [`UnnestInputType`] if any sub-expression is a column
    /// whose name starts with `__unnest_placeholder`. The placeholder may
    /// be at the top level (bare), inside a function call, or one of several
    /// expressions — this function finds it regardless.
    fn find_unnest_placeholder(expr: &Expr) -> Option<UnnestInputType> {
        let mut result = None;
        let _ = expr.apply(|e| {
            if let Some(t) = Self::classify_placeholder_column(e) {
                result = Some(t);
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        });
        result
    }

    /// Returns true if `expr` is a placeholder column, optionally wrapped
    /// in a single alias (the rewriter's internal `UNNEST(...)` name).
    /// Does NOT match when a user alias wraps the internal alias
    /// (e.g. `Alias("c1", Alias("UNNEST(...)", Column(placeholder)))`),
    /// so the table-factor path correctly falls through to
    /// `reconstruct_select_statement` which preserves user aliases.
    fn is_bare_unnest_placeholder(expr: &Expr) -> bool {
        // Peel at most one alias layer (the rewriter's internal name).
        let inner = match expr {
            Expr::Alias(Alias { expr, .. }) => expr.as_ref(),
            other => other,
        };
        Self::classify_placeholder_column(inner).is_some()
    }

    /// If `expr` is a `Column` whose name starts with `__unnest_placeholder`,
    /// classify it as [`UnnestInputType::OuterReference`] or
    /// [`UnnestInputType::Scalar`].
    fn classify_placeholder_column(expr: &Expr) -> Option<UnnestInputType> {
        if let Expr::Column(Column { name, .. }) = expr
            && let Some(prefix) = name.strip_prefix(UNNEST_PLACEHOLDER)
        {
            if prefix.starts_with(&format!("({OUTER_REFERENCE_COLUMN_PREFIX}(")) {
                return Some(UnnestInputType::OuterReference);
            }
            return Some(UnnestInputType::Scalar);
        }
        None
    }

    /// Check whether an expression carries an internal `UNNEST(...)` display
    /// name as its column name or outermost alias. After
    /// [`unproject_unnest_expr_as_flatten_value`] rewrites the placeholder
    /// column to `_unnest.VALUE`, the internal alias may still linger
    /// (e.g. `Alias("UNNEST(make_array(...))", Column("_unnest.VALUE"))`).
    /// Callers use this to replace the expression with a clean
    /// `_unnest."VALUE"` select item.
    fn has_internal_unnest_alias(expr: &Expr) -> bool {
        match expr {
            Expr::Column(col) => {
                col.name.starts_with(&format!("{UNNEST_COLUMN_PREFIX}("))
            }
            Expr::Alias(Alias { name, .. }) => {
                name.starts_with(&format!("{UNNEST_COLUMN_PREFIX}("))
            }
            _ => false,
        }
    }

    /// Walk the plan tree and register any SubqueryAlias that wraps an
    /// unnest as a FLATTEN table alias on the SelectBuilder. This allows
    /// `reconstruct_select_statement` to rewrite column references (e.g.
    /// `a.col` → `a.VALUE`) before the SubqueryAlias handler runs.
    /// Returns true if a plan tree contains an Unnest node, searching
    /// through Projection, Subquery, and SubqueryAlias wrappers.
    fn contains_unnest(plan: &LogicalPlan) -> bool {
        match plan {
            LogicalPlan::Unnest(_) => true,
            LogicalPlan::Projection(p) => Self::contains_unnest(&p.input),
            LogicalPlan::Subquery(s) => Self::contains_unnest(&s.subquery),
            LogicalPlan::SubqueryAlias(a) => Self::contains_unnest(&a.input),
            _ => false,
        }
    }

    fn collect_flatten_aliases(plan: &LogicalPlan, select: &mut SelectBuilder) {
        match plan {
            LogicalPlan::SubqueryAlias(alias)
                if Self::contains_unnest(alias.input.as_ref()) =>
            {
                select.add_flatten_table_alias(alias.alias.table().to_string());
            }
            LogicalPlan::Join(join) => {
                Self::collect_flatten_aliases(&join.left, select);
                Self::collect_flatten_aliases(&join.right, select);
            }
            _ => {}
        }
    }

    fn try_unnest_to_table_factor_sql(
        &self,
        unnest: &Unnest,
    ) -> Result<Option<UnnestRelationBuilder>> {
        let mut unnest_relation = UnnestRelationBuilder::default();
        let LogicalPlan::Projection(projection) = unnest.input.as_ref() else {
            return Ok(None);
        };

        if !matches!(projection.input.as_ref(), LogicalPlan::EmptyRelation(_)) {
            // It may be possible that UNNEST is used as a source for the query.
            // However, at this point, we don't yet know if it is just a single expression
            // from another source or if it's from UNNEST.
            //
            // Unnest(Projection(EmptyRelation)) denotes a case with `UNNEST([...])`,
            // which is normally safe to unnest as a table factor.
            // However, in the future, more comprehensive checks can be added here.
            return Ok(None);
        }

        let exprs = projection
            .expr
            .iter()
            .map(|e| self.expr_to_sql(e))
            .collect::<Result<Vec<_>>>()?;
        unnest_relation.array_exprs(exprs);

        Ok(Some(unnest_relation))
    }

    /// Build a `SELECT alias."VALUE"` item for Snowflake FLATTEN output.
    fn build_flatten_value_select_item(
        &self,
        flatten_alias: &str,
        user_alias: Option<&str>,
    ) -> ast::SelectItem {
        let compound = ast::Expr::CompoundIdentifier(vec![
            self.new_ident_quoted_if_needs(flatten_alias.to_string()),
            Ident::with_quote('"', "VALUE"),
        ]);
        match user_alias {
            Some(alias) => ast::SelectItem::ExprWithAlias {
                expr: compound,
                alias: self.new_ident_quoted_if_needs(alias.to_string()),
            },
            None => ast::SelectItem::UnnamedExpr(compound),
        }
    }

    /// Convert an `Unnest` logical plan node to a `LATERAL FLATTEN(INPUT => expr, ...)`
    /// table factor for Snowflake-style SQL output.
    fn try_unnest_to_lateral_flatten_sql(
        &self,
        unnest: &Unnest,
    ) -> Result<Option<FlattenRelationBuilder>> {
        let Some(projection) = Self::peel_to_inner_projection(unnest.input.as_ref())
        else {
            return Ok(None);
        };

        // For now, handle the simple case of a single expression to flatten.
        // Multi-expression would require multiple LATERAL FLATTEN calls chained together.
        let Some(first_expr) = projection.expr.first() else {
            return Ok(None);
        };

        let input_expr = self.expr_to_sql(first_expr)?;

        let mut flatten = FlattenRelationBuilder::default();
        flatten.input_expr(input_expr);
        flatten.outer(unnest.options.preserve_nulls());

        Ok(Some(flatten))
    }

    fn is_scan_with_pushdown(scan: &TableScan) -> bool {
        scan.projection.is_some()
            || !scan.filters.is_empty()
            || scan.fetch.is_some()
            || scan.skip.is_some()
    }

    /// Returns true if a plan, when used as the direct child of a SubqueryAlias,
    /// must be emitted as a derived subquery `(SELECT ...) AS alias`.
    ///
    /// Plans like Aggregate or Window build their own SELECT clauses (GROUP BY,
    /// window functions).
    fn requires_derived_subquery(plan: &LogicalPlan) -> bool {
        matches!(
            plan,
            LogicalPlan::Aggregate(_)
                | LogicalPlan::Join(_)
                | LogicalPlan::AsOfJoin(_)
                | LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(_))
                | LogicalPlan::RecursiveQuery(_)
                | LogicalPlan::Window(_)
                | LogicalPlan::Sort(_)
                | LogicalPlan::Limit(_)
                | LogicalPlan::Union(_)
                | LogicalPlan::Values(_)
        )
    }

    fn asof_input_requires_derived(plan: &LogicalPlan) -> bool {
        let simple_scan =
            |scan: &TableScan| scan.filters.is_empty() && scan.fetch.is_none();
        match plan {
            LogicalPlan::TableScan(scan) => !simple_scan(scan),
            LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(_)) => false,
            LogicalPlan::SubqueryAlias(alias) => {
                !matches!(alias.input.as_ref(), LogicalPlan::TableScan(scan) if simple_scan(scan))
            }
            _ => true,
        }
    }

    fn derive_relation_input(
        &self,
        plan: &LogicalPlan,
        relation: &mut RelationBuilder,
    ) -> Result<()> {
        if let LogicalPlan::SubqueryAlias(alias) = plan {
            let (inner, columns) = subquery_alias_inner_query_and_columns(alias);
            let table_alias = alias.alias.clone();
            if !columns.is_empty() && !self.dialect.supports_column_alias_in_table_alias()
            {
                let rewritten =
                    inject_column_aliases_into_subquery(inner.clone(), columns)?;
                self.derive(
                    &rewritten,
                    relation,
                    Some(self.new_table_alias(table_alias.table().to_string(), vec![])),
                    false,
                )?;
            } else {
                self.derive(
                    inner,
                    relation,
                    Some(self.new_table_alias(table_alias.table().to_string(), columns)),
                    false,
                )?;
            }
            return Ok(());
        }

        self.derive(plan, relation, self.relation_alias(plan.schema())?, false)
    }

    fn relation_alias(&self, schema: &DFSchemaRef) -> Result<Option<ast::TableAlias>> {
        if let Some(fields) = self.inputs.derived() {
            return self.input_alias(fields, schema);
        }
        // A single alias would hide the other input to a projected join.
        if has_multiple_qualifiers(schema) {
            return Ok(None);
        }
        Ok(schema
            .iter()
            .find_map(|(qualifier, _)| qualifier)
            .map(|q| self.new_table_alias(q.table().to_owned(), vec![])))
    }

    pub(super) fn is_qualified_passthrough_projection(projection: &Projection) -> bool {
        // A projection can restore the caller's qualifiers after a derived
        // input. Folding it away would expose that input's private names.
        projection.expr.iter().zip(projection.schema.iter()).all(
            |(expr, (qualifier, field))| {
                matches!(expr, Expr::Column(column)
                    if qualifier.is_some()
                        && column.relation.as_ref() == qualifier
                        && column.name == *field.name())
            },
        )
    }

    pub(super) fn unwrap_qualified_passthrough_join_projection(
        plan: Arc<LogicalPlan>,
    ) -> Arc<LogicalPlan> {
        if let LogicalPlan::Projection(projection) = plan.as_ref()
            && matches!(
                projection.input.as_ref(),
                LogicalPlan::Join(_) | LogicalPlan::AsOfJoin(_)
            )
            && Self::is_qualified_passthrough_projection(projection)
        {
            Arc::clone(&projection.input)
        } else {
            plan
        }
    }

    fn is_cross_join_identity(mut input: &LogicalPlan) -> bool {
        while let LogicalPlan::SubqueryAlias(alias) = input
            && !alias.has_scalar_occurrence()
        {
            input = &alias.input;
        }
        matches!(input, LogicalPlan::EmptyRelation(empty)
            if empty.produce_one_row && empty.schema.fields().is_empty())
    }

    fn join_input_to_nested_relation(
        &self,
        plan: &LogicalPlan,
        query: &mut Option<QueryBuilder>,
    ) -> Result<Option<RelationBuilder>> {
        let join_plan = match plan {
            LogicalPlan::Join(_) | LogicalPlan::AsOfJoin(_) => plan,
            LogicalPlan::Projection(projection)
                if matches!(
                    projection.input.as_ref(),
                    LogicalPlan::Join(_) | LogicalPlan::AsOfJoin(_)
                ) && Self::is_qualified_passthrough_projection(projection) =>
            {
                projection.input.as_ref()
            }
            _ => return Ok(None),
        };

        let original_query = query.clone();
        let mut nested_select = SelectBuilder::default();
        nested_select.push_from(TableWithJoinsBuilder::default());
        let mut nested_relation = RelationBuilder::default();
        self.select_to_sql_recursively(
            join_plan,
            query,
            &mut nested_select,
            &mut nested_relation,
        )?;
        if nested_select.has_selection() {
            *query = original_query;
            return Ok(None);
        }

        let Some(mut nested_from) = nested_select.pop_from() else {
            return internal_err!("Failed to build nested join input relation");
        };
        // Eliminating a cross join's identity can leave a single table.
        // Parentheses around a lone FROM item are not a joined table.
        if !nested_from.has_joins() {
            return Ok(Some(nested_relation));
        }
        nested_from.relation(nested_relation);
        let Some(table_with_joins) = nested_from.into_table_with_joins()? else {
            return internal_err!("Failed to build nested join input relation");
        };

        let mut relation = RelationBuilder::default();
        relation.nested_join(table_with_joins, None);
        Ok(Some(relation))
    }

    /// Strip the table qualifier from every column in an expression that must
    /// resolve against an unnamed derived table's output columns rather than a
    /// deeper table alias that is out of scope at this nesting level.
    fn strip_column_qualifiers(expr: Expr) -> Result<Expr> {
        expr.transform(|e| match e {
            Expr::Column(mut column) => {
                column.relation = None;
                Ok(Transformed::yes(Expr::Column(column)))
            }
            other => Ok(Transformed::no(other)),
        })
        .data()
    }

    fn strip_column_qualifiers_for_schema(expr: Expr, schema: &DFSchema) -> Result<Expr> {
        expr.transform(|e| match e {
            Expr::Column(mut column)
                if column.relation.is_some()
                    && schema.index_of_column(&column).is_ok() =>
            {
                column.relation = None;
                Ok(Transformed::yes(Expr::Column(column)))
            }
            other => Ok(Transformed::no(other)),
        })
        .data()
    }

    /// Try to unparse a table scan with pushdown operations into a new subquery plan.
    /// If the table scan is without any pushdown operations, return None.
    fn unparse_table_scan_pushdown(
        &self,
        plan: &LogicalPlan,
        alias: Option<TableReference>,
        already_projected: bool,
    ) -> Result<Option<LogicalPlan>> {
        match plan {
            LogicalPlan::TableScan(table_scan) => {
                if !Self::is_scan_with_pushdown(table_scan) {
                    return Ok(None);
                }
                let table_schema = table_scan.source.schema();
                let filter_schema = DFSchema::try_from_qualified_schema(
                    table_scan.table_name.clone(),
                    table_schema.as_ref(),
                )?;
                let mut filter_alias_rewriter =
                    alias.as_ref().map(|alias_name| TableAliasRewriter {
                        table_schema: &filter_schema,
                        alias_name: alias_name.clone(),
                        rewrite_unqualified: true,
                    });

                let mut builder = LogicalPlanBuilder::scan(
                    table_scan.table_name.clone(),
                    Arc::clone(&table_scan.source),
                    None,
                )?;
                // We will rebase the column references to the new alias if it exists.
                // If the projection or filters are empty, we will append alias to the table scan.
                //
                // Example:
                //   select t1.c1 from t1 where t1.c1 > 1 -> select a.c1 from t1 as a where a.c1 > 1
                if let Some(ref alias) = alias
                    && (table_scan.projection.is_some() || !table_scan.filters.is_empty())
                {
                    builder = builder.alias(alias.clone())?;
                }

                // Avoid creating a duplicate Projection node, which would result in an additional subquery if a projection already exists.
                // For example, if the `optimize_projection` rule is applied, there will be a Projection node, and duplicate projection
                // information included in the TableScan node.
                if !already_projected && let Some(project_vec) = &table_scan.projection {
                    if project_vec.is_empty() {
                        builder = builder.project(self.empty_projection_fallback())?;
                    } else {
                        let schema = table_scan.source.schema();
                        let project_columns = project_vec
                            .iter()
                            .copied()
                            .map(|i| {
                                let field = schema.field(i);
                                if alias.is_some() {
                                    Column::new(alias.clone(), field.name().clone())
                                } else {
                                    Column::new(
                                        Some(table_scan.table_name.clone()),
                                        field.name().clone(),
                                    )
                                }
                            })
                            .collect::<Vec<_>>();
                        builder = builder.project(project_columns)?;
                    }
                }

                let filter_expr: Result<Option<Expr>> = table_scan
                    .filters
                    .iter()
                    .cloned()
                    .map(|expr| {
                        if let Some(ref mut rewriter) = filter_alias_rewriter {
                            expr.rewrite(rewriter).data()
                        } else {
                            Ok(expr)
                        }
                    })
                    .reduce(|acc, expr_result| {
                        acc.and_then(|acc_expr| {
                            expr_result.map(|expr| acc_expr.and(expr))
                        })
                    })
                    .transpose();

                if let Some(filter) = filter_expr? {
                    builder = builder.filter(filter)?;
                }

                match (table_scan.skip, table_scan.fetch) {
                    (Some(offset), Some(fetch)) => {
                        builder = builder.limit(offset, Some(fetch))?
                    }
                    (Some(offset), None) => builder = builder.limit(offset, None)?,
                    (None, Some(fetch)) => builder = builder.limit(0, Some(fetch))?,
                    (None, None) => (),
                }

                // If the table scan has an alias but no projection or filters, it means no column references are rebased.
                // So we will append the alias to this subquery.
                // Example:
                //   select * from t1 limit 10 -> (select * from t1 limit 10) as a
                if let Some(alias) = alias
                    && table_scan.projection.is_none()
                    && table_scan.filters.is_empty()
                {
                    builder = builder.alias(alias)?;
                }

                Ok(Some(builder.build()?))
            }
            LogicalPlan::SubqueryAlias(subquery_alias) => {
                let ret = self.unparse_table_scan_pushdown(
                    &subquery_alias.input,
                    Some(subquery_alias.alias.clone()),
                    already_projected,
                )?;
                if let Some(alias) = alias
                    && let Some(plan) = ret
                {
                    let plan = LogicalPlanBuilder::new(plan).alias(alias)?.build()?;
                    return Ok(Some(plan));
                }
                Ok(ret)
            }
            // SubqueryAlias could be rewritten to a plan with a projection as the top node by [rewrite::subquery_alias_inner_query_and_columns].
            // The inner table scan could be a scan with pushdown operations.
            LogicalPlan::Projection(projection) => {
                if let Some(plan) = self.unparse_table_scan_pushdown(
                    &projection.input,
                    alias.clone(),
                    already_projected,
                )? {
                    // The pushed-down scan alias is only in scope for the
                    // projection directly above the aliased table scan. `plan`
                    // is the result of pushing the alias further down: if it is
                    // itself a `Projection`, the input was another projection
                    // (e.g. common subexpression elimination stacked one), so
                    // this projection sits over a derived table rather than
                    // directly over the aliased scan, and the alias is out of
                    // scope here. Its qualified pass-through columns must then
                    // reference the derived table's output unqualified instead
                    // of being rebased to the alias. Build it directly so the
                    // unqualified columns are not re-normalized back to the
                    // alias. (Otherwise `plan` is the scan-derived plan and we
                    // fall through to rebase to the alias, correct one level
                    // above the scan.)
                    if alias.is_some() && matches!(plan, LogicalPlan::Projection(_)) {
                        let exprs = projection
                            .expr
                            .iter()
                            .cloned()
                            .map(Self::strip_column_qualifiers)
                            .collect::<Result<Vec<_>>>()?;
                        return Ok(Some(LogicalPlan::Projection(Projection::try_new(
                            exprs,
                            Arc::new(plan),
                        )?)));
                    }

                    let exprs = if alias.is_some() {
                        let mut alias_rewriter =
                            alias.as_ref().map(|alias_name| TableAliasRewriter {
                                table_schema: plan.schema().as_ref(),
                                alias_name: alias_name.clone(),
                                rewrite_unqualified: false,
                            });
                        projection
                            .expr
                            .iter()
                            .cloned()
                            .map(|expr| {
                                if let Some(ref mut rewriter) = alias_rewriter {
                                    expr.rewrite(rewriter).data()
                                } else {
                                    Ok(expr)
                                }
                            })
                            .collect::<Result<Vec<_>>>()?
                    } else {
                        projection.expr.clone()
                    };
                    Ok(Some(
                        LogicalPlanBuilder::from(plan).project(exprs)?.build()?,
                    ))
                } else {
                    Ok(None)
                }
            }
            _ => Ok(None),
        }
    }

    pub(super) fn select_item_to_sql(&self, expr: &Expr) -> Result<ast::SelectItem> {
        match expr {
            Expr::Alias(Alias { expr, name, .. }) => {
                let inner = self.expr_to_sql(expr)?;

                Ok(ast::SelectItem::ExprWithAlias {
                    expr: inner,
                    alias: self.column_alias_to_sql(name)?,
                })
            }
            _ => {
                let inner = self.expr_to_sql(expr)?;

                Ok(ast::SelectItem::UnnamedExpr(inner))
            }
        }
    }

    pub(super) fn column_alias_to_sql(&self, name: &str) -> Result<Ident> {
        let name = self
            .names
            .as_ref()
            .and_then(|names| names.columns.get(name))
            .map_or(name, String::as_str);
        let name = self
            .dialect
            .col_alias_overrides(name)?
            .unwrap_or_else(|| name.to_string());
        Ok(self.new_ident_quoted_if_needs(name))
    }

    fn sorts_to_sql(
        &self,
        sort_exprs: &[SortExpr],
        input: Option<&LogicalPlan>,
    ) -> Result<OrderByKind> {
        Ok(OrderByKind::Expressions(
            sort_exprs
                .iter()
                .map(|key| {
                    // ORDER BY can name a SELECT alias even when an input
                    // of that SELECT has a field with the same name.
                    if let (
                        Some(LogicalPlan::Projection(projection)),
                        Expr::Column(column),
                    ) = (input, &key.expr)
                        && column.relation.is_none()
                        && let Some(slot) =
                            projection.schema.maybe_index_of_column(column)
                        && matches!(projection.expr[slot], Expr::Alias(_))
                    {
                        return self.with_inputs(&SelectInputs::Inline).sort_to_sql(key);
                    }
                    self.sort_to_sql(key)
                })
                .collect::<Result<Vec<_>>>()?,
        ))
    }

    fn join_operator_to_sql(
        &self,
        join_type: JoinType,
        constraint: ast::JoinConstraint,
    ) -> Result<ast::JoinOperator> {
        Ok(match join_type {
            JoinType::Inner => match &constraint {
                ast::JoinConstraint::On(_)
                | ast::JoinConstraint::Using(_)
                | ast::JoinConstraint::Natural => ast::JoinOperator::Inner(constraint),
                ast::JoinConstraint::None => {
                    // Inner joins with no conditions or filters are not valid SQL in most systems,
                    // return a CROSS JOIN instead
                    ast::JoinOperator::CrossJoin(constraint)
                }
            },
            JoinType::Left => ast::JoinOperator::LeftOuter(constraint),
            JoinType::Right => ast::JoinOperator::RightOuter(constraint),
            JoinType::Full => ast::JoinOperator::FullOuter(constraint),
            JoinType::LeftAnti => ast::JoinOperator::LeftAnti(constraint),
            JoinType::LeftSemi => ast::JoinOperator::LeftSemi(constraint),
            JoinType::RightAnti => ast::JoinOperator::RightAnti(constraint),
            JoinType::RightSemi => ast::JoinOperator::RightSemi(constraint),
            JoinType::LeftMark | JoinType::RightMark => {
                unimplemented!("Unparsing of Mark join type")
            }
        })
    }

    /// Convert the components of a USING clause to the USING AST. Returns
    /// 'None' if the conditions are not compatible with a USING expression,
    /// e.g. non-column expressions or non-matching names.
    fn join_using_to_sql(
        &self,
        join_conditions: &[(Expr, Expr)],
    ) -> Option<ast::JoinConstraint> {
        let mut object_names = Vec::with_capacity(join_conditions.len());
        for (left, right) in join_conditions {
            match (left, right) {
                (
                    Expr::Column(Column {
                        relation: _,
                        name: left_name,
                        spans: _,
                    }),
                    Expr::Column(Column {
                        relation: _,
                        name: right_name,
                        spans: _,
                    }),
                ) if left_name == right_name => {
                    // For example, if the join condition `t1.id = t2.id`
                    // this is represented as two columns like `[t1.id, t2.id]`
                    // This code forms `id` (without relation name)
                    let ident = self.new_ident_quoted_if_needs(left_name.to_string());
                    object_names.push(ast::ObjectName::from(vec![ident]));
                }
                // USING is only valid with matching column names; arbitrary expressions
                // are not allowed
                _ => return None,
            }
        }
        Some(ast::JoinConstraint::Using(object_names))
    }

    fn join_key_to_sql(
        &self,
        left: ast::Expr,
        right: ast::Expr,
        equality: NullEquality,
    ) -> Result<ast::Expr> {
        // IS predicates bind more weakly than equality. Without the
        // parentheses, a NULL flag can be compared with the value itself.
        let operand = |expr| match expr {
            ast::Expr::IsNull(_)
            | ast::Expr::IsNotNull(_)
            | ast::Expr::IsTrue(_)
            | ast::Expr::IsNotTrue(_)
            | ast::Expr::IsFalse(_)
            | ast::Expr::IsNotFalse(_)
            | ast::Expr::IsUnknown(_)
            | ast::Expr::IsNotUnknown(_) => ast::Expr::Nested(Box::new(expr)),
            _ => expr,
        };
        let (left, right) = (operand(left), operand(right));
        match equality {
            NullEquality::NullEqualsNothing => {
                Ok(self.binary_op_to_sql(left, right, ast::BinaryOperator::Eq))
            }
            NullEquality::NullEqualsNull => self.distinct_from_to_sql(left, right, false),
        }
    }

    fn join_constraint_to_sql(
        &self,
        constraint: JoinConstraint,
        conditions: &[(Expr, Expr)],
        filter: Option<&Expr>,
        equality: NullEquality,
    ) -> Result<ast::JoinConstraint> {
        if constraint == JoinConstraint::Using
            && !conditions.is_empty()
            && filter.is_none()
            && equality == NullEquality::NullEqualsNothing
            && let Some(using) = self.join_using_to_sql(conditions)
        {
            return Ok(using);
        }
        let mut predicate = None;
        for (left, right) in conditions {
            let key = self.join_key_to_sql(
                self.expr_to_sql(left)?,
                self.expr_to_sql(right)?,
                equality,
            )?;
            predicate = Some(match predicate {
                Some(expr) => self.and_op_to_sql(expr, key),
                None => key,
            });
        }
        if let Some(filter) = filter {
            let filter = self.expr_to_sql(filter)?;
            predicate = Some(match predicate {
                Some(expr) => self.and_op_to_sql(expr, filter),
                None => filter,
            });
        }
        Ok(predicate.map_or(ast::JoinConstraint::None, ast::JoinConstraint::On))
    }

    fn and_op_to_sql(&self, lhs: ast::Expr, rhs: ast::Expr) -> ast::Expr {
        self.binary_op_to_sql(lhs, rhs, ast::BinaryOperator::And)
    }

    pub(super) fn new_table_alias(
        &self,
        alias: String,
        columns: Vec<Ident>,
    ) -> ast::TableAlias {
        let columns = columns
            .into_iter()
            .map(|ident| TableAliasColumnDef {
                name: ident,
                data_type: None,
            })
            .collect();
        ast::TableAlias {
            name: self.new_ident_quoted_if_needs(alias),
            columns,
            explicit: true,
            at: None,
        }
    }

    fn dml_to_sql(&self, plan: &LogicalPlan) -> Result<ast::Statement> {
        not_impl_err!("Unsupported plan: {plan:?}")
    }

    /// Generates appropriate projection expression for empty projection lists.
    /// Returns an empty vec for dialects supporting empty select lists,
    /// or a dummy literal `1` for other dialects.
    fn empty_projection_fallback(&self) -> Vec<Expr> {
        if self.dialect.supports_empty_select_list() {
            Vec::new()
        } else {
            vec![Expr::Literal(ScalarValue::Int64(Some(1)), None)]
        }
    }

    fn projection_exprs_or_fallback(&self, p: &Projection) -> Vec<Expr> {
        if p.expr.is_empty() {
            self.empty_projection_fallback()
        } else {
            p.expr.clone()
        }
    }

    /// Decides where extracted table-scan filters belong in the unparsed SQL:
    /// in the `JOIN ON` clause or in `WHERE`.
    ///
    /// For inner joins the two are semantically equivalent, so filters go to
    /// `WHERE` (some dialects reject subqueries inside `JOIN ON`).
    /// For outer joins the filters are AND-folded into `ON` to preserve correctness.
    ///
    /// Returns `(on_filter, where_filters)`.
    fn split_join_on_and_where_filters(
        join_type: JoinType,
        join_filter: Option<&Expr>,
        table_scan_filters: Vec<Expr>,
    ) -> (Option<Expr>, Vec<Expr>) {
        if table_scan_filters.is_empty() {
            return (join_filter.cloned(), vec![]);
        }

        if join_type == JoinType::Inner {
            // ON and WHERE are equivalent for inner joins; prefer WHERE
            // because some dialects reject subqueries inside JOIN ON.
            return (join_filter.cloned(), table_scan_filters);
        }

        // Outer joins: fold table-scan filters into ON to preserve semantics.
        let combined = table_scan_filters.into_iter().reduce(|acc, filter| {
            Expr::BinaryExpr(BinaryExpr {
                left: Box::new(acc),
                op: Operator::And,
                right: Box::new(filter),
            })
        });

        let on_filter = match (join_filter, combined) {
            (Some(jf), Some(c)) => Some(Expr::BinaryExpr(BinaryExpr {
                left: Box::new(jf.clone()),
                op: Operator::And,
                right: Box::new(c),
            })),
            (Some(jf), None) => Some(jf.clone()),
            (None, Some(c)) => Some(c),
            (None, None) => None,
        };

        (on_filter, vec![])
    }
}

impl From<BuilderError> for DataFusionError {
    fn from(e: BuilderError) -> Self {
        DataFusionError::External(Box::new(e))
    }
}

/// The type of the input to the UNNEST table factor.
#[derive(Debug)]
enum UnnestInputType {
    /// The input is a column reference. It will be presented like `outer_ref(column_name)`.
    OuterReference,
    /// The input is a scalar value. It will be presented like a scalar array or struct.
    Scalar,
}
