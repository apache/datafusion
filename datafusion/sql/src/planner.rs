// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! [`SqlToRel`]: SQL Query Planner (produces [`LogicalPlan`] from SQL AST)
use std::cell::Cell;
use std::collections::HashMap;
use std::str::FromStr;
use std::sync::{Arc, Mutex};
use std::vec;

use crate::utils::make_decimal_type;
use arrow::datatypes::*;
use arrow_schema::extension::{Json, Uuid};
use datafusion_common::TableReference;
use datafusion_common::config::SqlParserOptions;
use datafusion_common::datatype::{DataTypeExt, FieldExt};
use datafusion_common::error::add_possible_columns_to_diag;
use datafusion_common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion_common::{
    Column, DFSchema, DataFusionError, Result, not_impl_err, plan_err,
};
use datafusion_common::{
    DFSchemaRef, Diagnostic, SchemaError, field_not_found, internal_err,
    plan_datafusion_err,
};
use datafusion_expr::expr::{
    Exists, InSubquery, SetComparison, SqlAggregateBinding, SqlBindingAnnotations,
    SqlOuterReference, WildcardOptions,
};
use datafusion_expr::logical_plan::{LogicalPlan, LogicalPlanBuilder};
pub use datafusion_expr::planner::ContextProvider;
use datafusion_expr::utils::find_column_exprs;
use datafusion_expr::{Case, Expr, ExprSchemable, JoinType, Projection};
use sqlparser::ast::{ArrayElemTypeDef, ExactNumberInfo, TimezoneInfo};
use sqlparser::ast::{ColumnDef as SQLColumnDef, ColumnOption};
use sqlparser::ast::{DataType as SQLDataType, Ident, ObjectName, TableAlias};

/// SQL parser options
#[derive(Debug, Clone, Copy)]
pub struct ParserOptions {
    /// Whether to parse float as decimal.
    pub parse_float_as_decimal: bool,
    /// Whether to normalize identifiers.
    pub enable_ident_normalization: bool,
    /// Whether to support varchar with length.
    pub support_varchar_with_length: bool,
    /// Whether to normalize options value.
    pub enable_options_value_normalization: bool,
    /// Whether to collect spans
    pub collect_spans: bool,
    /// Whether string types (VARCHAR, CHAR, Text, and String) are mapped to `Utf8View` during SQL planning.
    pub map_string_types_to_utf8view: bool,
    /// Default null ordering for sorting expressions.
    pub default_null_ordering: NullOrdering,
}

impl ParserOptions {
    /// Creates a new `ParserOptions` instance with default values.
    ///
    /// # Examples
    ///
    /// ```
    /// use datafusion_sql::planner::ParserOptions;
    /// let opts = ParserOptions::new();
    /// assert_eq!(opts.parse_float_as_decimal, false);
    /// assert_eq!(opts.enable_ident_normalization, true);
    /// ```
    pub fn new() -> Self {
        Self {
            parse_float_as_decimal: false,
            enable_ident_normalization: true,
            support_varchar_with_length: true,
            map_string_types_to_utf8view: true,
            enable_options_value_normalization: false,
            collect_spans: false,
            // By default, `nulls_max` is used to follow Postgres's behavior.
            // postgres rule: https://www.postgresql.org/docs/current/queries-order.html
            default_null_ordering: NullOrdering::NullsMax,
        }
    }

    /// Sets the `parse_float_as_decimal` option.
    ///
    /// # Examples
    ///
    /// ```
    /// use datafusion_sql::planner::ParserOptions;
    /// let opts = ParserOptions::new().with_parse_float_as_decimal(true);
    /// assert_eq!(opts.parse_float_as_decimal, true);
    /// ```
    pub fn with_parse_float_as_decimal(mut self, value: bool) -> Self {
        self.parse_float_as_decimal = value;
        self
    }

    /// Sets the `enable_ident_normalization` option.
    ///
    /// # Examples
    ///
    /// ```
    /// use datafusion_sql::planner::ParserOptions;
    /// let opts = ParserOptions::new().with_enable_ident_normalization(false);
    /// assert_eq!(opts.enable_ident_normalization, false);
    /// ```
    pub fn with_enable_ident_normalization(mut self, value: bool) -> Self {
        self.enable_ident_normalization = value;
        self
    }

    /// Sets the `support_varchar_with_length` option.
    pub fn with_support_varchar_with_length(mut self, value: bool) -> Self {
        self.support_varchar_with_length = value;
        self
    }

    /// Sets the `map_string_types_to_utf8view` option.
    pub fn with_map_string_types_to_utf8view(mut self, value: bool) -> Self {
        self.map_string_types_to_utf8view = value;
        self
    }

    /// Sets the `enable_options_value_normalization` option.
    pub fn with_enable_options_value_normalization(mut self, value: bool) -> Self {
        self.enable_options_value_normalization = value;
        self
    }

    /// Sets the `collect_spans` option.
    pub fn with_collect_spans(mut self, value: bool) -> Self {
        self.collect_spans = value;
        self
    }

    /// Sets the `default_null_ordering` option.
    pub fn with_default_null_ordering(mut self, value: NullOrdering) -> Self {
        self.default_null_ordering = value;
        self
    }
}

impl Default for ParserOptions {
    fn default() -> Self {
        Self::new()
    }
}

impl From<&SqlParserOptions> for ParserOptions {
    fn from(options: &SqlParserOptions) -> Self {
        Self {
            parse_float_as_decimal: options.parse_float_as_decimal,
            enable_ident_normalization: options.enable_ident_normalization,
            support_varchar_with_length: options.support_varchar_with_length,
            map_string_types_to_utf8view: options.map_string_types_to_utf8view,
            enable_options_value_normalization: options
                .enable_options_value_normalization,
            collect_spans: options.collect_spans,
            default_null_ordering: options.default_null_ordering.as_str().into(),
        }
    }
}

/// Represents the null ordering for sorting expressions.
#[derive(Debug, Clone, Copy)]
pub enum NullOrdering {
    /// Nulls appear last in ascending order.
    NullsMax,
    /// Nulls appear first in descending order.
    NullsMin,
    /// Nulls appear first.
    NullsFirst,
    /// Nulls appear last.
    NullsLast,
}

impl NullOrdering {
    /// Evaluates the null ordering based on the given ascending flag.
    ///
    /// # Returns
    /// * `true` if nulls should appear first.
    /// * `false` if nulls should appear last.
    pub fn nulls_first(&self, asc: bool) -> bool {
        match self {
            Self::NullsMax => !asc,
            Self::NullsMin => asc,
            Self::NullsFirst => true,
            Self::NullsLast => false,
        }
    }
}

impl FromStr for NullOrdering {
    type Err = DataFusionError;

    fn from_str(s: &str) -> Result<Self> {
        match s {
            "nulls_max" => Ok(Self::NullsMax),
            "nulls_min" => Ok(Self::NullsMin),
            "nulls_first" => Ok(Self::NullsFirst),
            "nulls_last" => Ok(Self::NullsLast),
            _ => plan_err!(
                "Unknown null ordering: Expected one of 'nulls_first', 'nulls_last', 'nulls_min' or 'nulls_max'. Got {s}"
            ),
        }
    }
}

impl From<&str> for NullOrdering {
    fn from(s: &str) -> Self {
        Self::from_str(s).unwrap_or(Self::NullsMax)
    }
}

/// Ident Normalizer
#[derive(Debug)]
pub struct IdentNormalizer {
    normalize: bool,
}

impl Default for IdentNormalizer {
    fn default() -> Self {
        Self { normalize: true }
    }
}

impl IdentNormalizer {
    pub fn new(normalize: bool) -> Self {
        Self { normalize }
    }

    pub fn normalize(&self, ident: Ident) -> String {
        if self.normalize {
            crate::utils::normalize_ident(ident)
        } else {
            ident.value
        }
    }
}

/// Struct to store the states used by the Planner. The Planner will leverage the states
/// to resolve CTEs, Views, subqueries and PREPARE statements. The states include
/// Common Table Expression (CTE) provided with WITH clause and
/// Parameter Data Types provided with PREPARE statement and the query schema of the
/// outer query plan.
///
/// # Cloning
///
/// Only the `ctes` are truly cloned when the `PlannerContext` is cloned.
/// This helps resolve scoping issues of CTEs.
/// By using cloning, a subquery can inherit CTEs from the outer query
/// and can also define its own private CTEs without affecting the outer query.
#[derive(Debug, Clone)]
pub struct PlannerContext {
    /// Data types for numbered parameters ($1, $2, etc), if supplied
    /// in `PREPARE` statement
    prepare_param_data_types: Arc<Vec<Option<FieldRef>>>,
    /// Map of CTE name to logical plan of the WITH clause.
    /// Use `Arc<LogicalPlan>` to allow cheap cloning
    ctes: HashMap<String, Arc<LogicalPlan>>,

    /// The queries schemas of outer query relations, used to resolve the outer referenced
    /// columns in subquery (recursive aware)
    outer_queries_schemas_stack: Vec<DFSchemaRef>,
    /// Left inputs visible to a lateral relation in the current FROM clause.
    outer_from_schema: Option<DFSchemaRef>,
    /// The query schema defined by the table
    create_table_schema: Option<DFSchemaRef>,
    /// When planning non-first queries in a set expression
    /// (UNION/INTERSECT/EXCEPT), holds the schema of the left-most query.
    /// Used to alias duplicate expressions to match the left side's field names.
    set_expr_left_schema: Option<DFSchemaRef>,
    /// The parameters of all lambdas seen so far
    lambda_parameters: HashMap<String, FieldRef>,
    pub(crate) sql_bindings: Arc<SqlBindingAnnotations>,
    scope: QueryScope,
    outer_scopes: Vec<QueryScope>,
}

#[derive(Debug, Default)]
struct OwnedAggregates {
    expressions: Vec<Expr>,
    references: Vec<SqlOuterReference>,
}

#[derive(Debug, Clone, Default)]
struct QueryScope {
    aggregates: Option<Arc<Mutex<OwnedAggregates>>>,
    using_keys: Vec<UsingKey>,
    // Subqueries capture FROM columns. A clause can also see SELECT aliases,
    // but those do not introduce slots in an enclosing row.
    input: Option<DFSchemaRef>,
}

#[derive(Debug, Clone)]
struct UsingKey {
    // Every member remains addressable by qualifier. Only a preserved input
    // can supply the unqualified value on an unmatched row.
    members: Vec<Column>,
    sources: Vec<Column>,
    interchangeable: bool,
}

impl UsingKey {
    fn value(&self) -> Expr {
        let (last, rest) = self.sources.split_last().expect("USING has a source");
        let last = Expr::Column(last.clone());
        if rest.is_empty() {
            return last;
        }
        // Keep the expression linear in a chain of FULL joins.
        let branches = rest
            .iter()
            .map(|source| {
                let col = Expr::Column(source.clone());
                (Box::new(col.clone().is_not_null()), Box::new(col))
            })
            .collect();
        Expr::Case(Case::new(None, branches, Some(Box::new(last))))
    }

    fn named_value(&self) -> Expr {
        let expr = self.value();
        if matches!(expr, Expr::Column(_)) {
            expr
        } else {
            expr.alias(&self.members[0].name)
        }
    }
}

impl QueryScope {
    fn resolve(&self, schema: &DFSchema, column: &Column) -> Result<Option<Expr>> {
        match schema.qualified_field_with_unqualified_name(&column.name) {
            Ok(field) => Ok(Some(Expr::Column(Column::from(field)))),
            Err(DataFusionError::SchemaError(err, _))
                if matches!(*err, SchemaError::FieldNotFound { .. }) =>
            {
                Ok(None)
            }
            Err(err) => {
                let matches = schema.columns_with_unqualified_name(&column.name);
                if let Some(key) = self.using_key(&matches) {
                    return Ok(Some(key.named_value()));
                }
                let mut diagnostic = Diagnostic::new_error(
                    format!("column '{}' is ambiguous", column.name),
                    column.spans().first(),
                );
                add_possible_columns_to_diag(&mut diagnostic, column, &matches);
                Err(err.with_diagnostic(diagnostic))
            }
        }
    }

    fn using_key(&self, columns: &[Column]) -> Option<&UsingKey> {
        self.using_keys.iter().find(|key| {
            key.members.len() == columns.len()
                && columns.iter().all(|c| key.members.contains(c))
        })
    }

    fn using_input(&self, schema: &DFSchema, name: &str) -> Result<UsingKey> {
        let members = schema.columns_with_unqualified_name(name);
        if let Some(key) = self.using_key(&members) {
            return Ok(key.clone());
        }
        let column = Column::from(schema.qualified_field_with_unqualified_name(name)?);
        Ok(UsingKey {
            members,
            sources: vec![column],
            interchangeable: true,
        })
    }
}

fn merge_using_wildcard(
    keys: &[UsingKey],
    schema: &DFSchema,
    options: &WildcardOptions,
) -> Result<Vec<Expr>> {
    let groups = keys
        .iter()
        .map(|key| key.members.iter().cloned().collect())
        .collect();
    let mut exprs =
        datafusion_expr::builder::expand_wildcard_with_replace(schema, groups, options)?;
    for expr in &mut exprs {
        if let Expr::Column(column) = expr
            && let Some(key) = keys.iter().find(|group| group.members.contains(column))
            && !key.interchangeable
        {
            *expr = key.named_value();
        }
    }
    Ok(exprs)
}

// The operand keeps its own subqueries. Only bindings crossing its root
// lose the intervening scopes between the call and the aggregate's owner.
fn rebase_aggregate_subquery(
    plan: LogicalPlan,
    levels_out: usize,
) -> Result<LogicalPlan> {
    let depth = Cell::new(1);
    plan.transform_down_up_with_subqueries(
        |node| {
            if matches!(node, LogicalPlan::Subquery(_)) {
                depth.set(depth.get() + 1);
            }
            Ok(Transformed::no(node))
        },
        |node| {
            if matches!(node, LogicalPlan::Subquery(_)) {
                depth.set(depth.get() - 1);
            }
            let LogicalPlan::Projection(projection) = node else {
                return Ok(Transformed::no(node));
            };
            let Some(bindings) = projection.sql_bindings() else {
                return Ok(Transformed::no(LogicalPlan::Projection(projection)));
            };
            let mut bindings = bindings.as_ref().clone();
            for level in bindings
                .references
                .iter_mut()
                .map(|r| &mut r.levels_out)
                .chain(bindings.aggregates.iter_mut().map(|a| &mut a.levels_out))
            {
                if *level > depth.get() {
                    if *level < depth.get() + levels_out {
                        return not_impl_err!(
                            "Aggregate operand depends on an intervening query"
                        );
                    }
                    *level -= levels_out;
                }
            }
            let mut projection = Projection::try_new_with_schema(
                projection.expr,
                projection.input,
                projection.schema,
            )?;
            projection.set_sql_bindings(bindings);
            Ok(Transformed::yes(LogicalPlan::Projection(projection)))
        },
    )
    .data()
}

impl Default for PlannerContext {
    fn default() -> Self {
        Self::new()
    }
}

impl PlannerContext {
    pub(crate) fn start_query_scope(&mut self) {
        self.scope = QueryScope::default();
    }

    pub(crate) fn bind_using_keys(
        &mut self,
        left: &DFSchema,
        right: &DFSchema,
        keys: &[Column],
        join_type: JoinType,
    ) -> Result<Option<Vec<Expr>>> {
        let mut predicates = vec![];
        let mut chained = false;
        for key in keys {
            let mut left = self.scope.using_input(left, &key.name)?;
            let right = self.scope.using_input(right, &key.name)?;
            chained |= left.members.len() > 1 || right.members.len() > 1;
            predicates.push(left.value().eq(right.value()));
            match join_type {
                JoinType::Right => left.sources = right.sources,
                JoinType::Full => left.sources.extend(right.sources),
                JoinType::Inner | JoinType::Left => {}
                _ => continue,
            }
            left.interchangeable &= right.interchangeable && join_type == JoinType::Inner;
            left.members.extend(right.members);
            self.scope
                .using_keys
                .retain(|group| !left.members.contains(&group.members[0]));
            self.scope.using_keys.push(left);
        }
        // A subsequent USING must compare the merged value of each input.
        // The plan builder's USING form accepts only a single column per side.
        Ok(chained.then_some(predicates))
    }

    pub(crate) fn aliased_join(
        &mut self,
        plan_join: impl FnOnce(&mut Self) -> Result<LogicalPlan>,
    ) -> Result<LogicalPlan> {
        // A table alias hides both qualifiers and exposes just one merged key.
        let enclosing = std::mem::take(&mut self.scope.using_keys);
        let plan = plan_join(self);
        let keys = std::mem::replace(&mut self.scope.using_keys, enclosing);
        let plan = plan?;
        if keys.is_empty() {
            return Ok(plan);
        }
        let expanded =
            merge_using_wildcard(&keys, plan.schema(), &WildcardOptions::default())?;
        LogicalPlanBuilder::from(plan).project(expanded)?.build()
    }

    pub(crate) fn expand_wildcard(
        &self,
        schema: &DFSchema,
        options: &WildcardOptions,
    ) -> Result<Vec<Expr>> {
        merge_using_wildcard(&self.scope.using_keys, schema, options)
    }

    pub(crate) fn resolve_unqualified(
        &mut self,
        schema: &DFSchema,
        column: &Column,
    ) -> Result<Option<Expr>> {
        if let Some(local) = self.scope.resolve(schema, column)? {
            return Ok(Some(local));
        }
        for (index, (scope, outer)) in self
            .outer_scopes
            .iter()
            .zip(&self.outer_queries_schemas_stack)
            .rev()
            .enumerate()
        {
            if let Some(expr) = scope.resolve(outer, column)? {
                return expr
                    .transform_up(|expr| {
                        let Expr::Column(column) = expr else {
                            return Ok(Transformed::no(expr));
                        };
                        self.bind_outer_reference(column, index + 1)
                            .map(Transformed::yes)
                    })
                    .data()
                    .map(Some);
            }
        }
        Ok(None)
    }

    pub(crate) fn bind_outer_reference(
        &mut self,
        column: Column,
        levels_out: usize,
    ) -> Result<Expr> {
        let outer = &self.outer_queries_schemas_stack
            [self.outer_queries_schemas_stack.len() - levels_out];
        let slot = outer.index_of_column(&column)?;
        let source = Arc::clone(outer.field(slot));
        let reference = Arc::new(source.as_ref().clone());
        Arc::make_mut(&mut self.sql_bindings)
            .references
            .push(SqlOuterReference {
                reference: Arc::clone(&reference),
                source,
                slot,
                levels_out,
            });
        Ok(Expr::OuterReferenceColumn(reference, column))
    }

    pub(crate) fn record_aggregate(
        &mut self,
        expression: Expr,
        levels_out: usize,
        move_to_owner: bool,
    ) -> Result<Expr> {
        if levels_out == 0 {
            return Ok(expression);
        }
        if !move_to_owner {
            Arc::make_mut(&mut self.sql_bindings)
                .aggregates
                .push(SqlAggregateBinding {
                    expression: expression.clone(),
                    levels_out,
                    capture: None,
                });
            return Ok(expression);
        }
        let index = self.outer_queries_schemas_stack.len() - levels_out;
        let Some(owner) = &self.outer_scopes[index].aggregates else {
            return plan_err!(
                "An outer-owned aggregate must be used after the owning query's FROM and WHERE clauses"
            );
        };
        let owner_schema = &self.outer_queries_schemas_stack[index];
        let mut aggregates = owner.lock().expect("SQL aggregate scope");
        let local = expression
            .clone()
            .transform_up(|mut expr| {
                match &mut expr {
                    Expr::OuterReferenceColumn(field, _) => {
                        let Some(reference) = self
                            .sql_bindings
                            .references
                            .iter()
                            .find(|r| Arc::ptr_eq(&r.reference, field))
                        else {
                            return not_impl_err!("Aggregate operand has no SQL binding");
                        };
                        if reference.levels_out == levels_out {
                            return Ok(Transformed::yes(Expr::Column(Column::from(
                                owner_schema.qualified_field(reference.slot),
                            ))));
                        }
                        let mut reference = reference.clone();
                        reference.levels_out -= levels_out;
                        *field = Arc::new(field.as_ref().clone());
                        reference.reference = Arc::clone(field);
                        aggregates.references.push(reference);
                    }
                    Expr::ScalarSubquery(query)
                    | Expr::Exists(Exists {
                        subquery: query, ..
                    })
                    | Expr::InSubquery(InSubquery {
                        subquery: query, ..
                    })
                    | Expr::SetComparison(SetComparison {
                        subquery: query, ..
                    }) => {
                        query.subquery = Arc::new(rebase_aggregate_subquery(
                            query.subquery.as_ref().clone(),
                            levels_out,
                        )?);
                    }
                    _ => return Ok(Transformed::no(expr)),
                }
                Ok(Transformed::yes(expr))
            })
            .data()?;
        let relation = TableReference::bare("__datafusion_outer_aggregate");
        // Two owners can supply aggregates of the same type to a single
        // scalar. No input between the owner and that scalar may hide one.
        let inputs = self
            .outer_queries_schemas()
            .iter()
            .chain(self.scope.input.iter());
        let start = aggregates.expressions.len();
        let max_conflicts =
            start + inputs.clone().map(|s| s.fields().len()).sum::<usize>();
        let name = (start..=start + max_conflicts)
            .map(|n| format!("aggregate_{index}_{n}"))
            .find(|name| {
                inputs.clone().all(|schema| {
                    schema
                        .index_of_column_by_name(Some(&relation), name)
                        .is_none()
                }) && aggregates
                    .expressions
                    .iter()
                    .all(|expr| expr.qualified_name().1 != *name)
            })
            .expect("fresh SQL aggregate name");
        let named = local
            .unalias()
            .alias_qualified(Some(relation.clone()), &name);
        let (_, field) = named.to_field(owner_schema)?;
        aggregates.expressions.push(named);
        Arc::make_mut(&mut self.sql_bindings)
            .aggregates
            .push(SqlAggregateBinding {
                expression: expression.clone(),
                levels_out,
                capture: Some(Arc::clone(&field)),
            });
        let capture =
            Expr::OuterReferenceColumn(field, Column::new(Some(relation), name));
        let (qualifier, name) = expression.qualified_name();
        Ok(capture.alias_qualified(qualifier, name))
    }

    pub(crate) fn start_select(&mut self, input: &DFSchemaRef, collect_aggregates: bool) {
        self.scope.input = Some(Arc::clone(input));
        self.scope.aggregates = collect_aggregates.then(Arc::default);
    }

    pub(crate) fn enter_subquery(&mut self, input: &DFSchema) {
        let input = self
            .scope
            .input
            .clone()
            .unwrap_or_else(|| Arc::new(input.clone()));
        self.append_outer_query_schema(input);
    }

    pub(crate) fn take_owned_aggregates(&mut self) -> Vec<Expr> {
        match self.scope.aggregates.take() {
            Some(aggregates) => {
                let owned =
                    std::mem::take(&mut *aggregates.lock().expect("SQL aggregate scope"));
                Arc::make_mut(&mut self.sql_bindings)
                    .references
                    .extend(owned.references);
                owned.expressions
            }
            None => vec![],
        }
    }

    /// Create an empty PlannerContext
    pub fn new() -> Self {
        Self {
            prepare_param_data_types: Arc::new(vec![]),
            ctes: HashMap::new(),
            outer_queries_schemas_stack: vec![],
            outer_from_schema: None,
            create_table_schema: None,
            set_expr_left_schema: None,
            lambda_parameters: HashMap::new(),
            sql_bindings: Arc::default(),
            scope: QueryScope::default(),
            outer_scopes: vec![],
        }
    }

    /// Update the PlannerContext with provided prepare_param_data_types
    pub fn with_prepare_param_data_types(
        mut self,
        prepare_param_data_types: Vec<Option<FieldRef>>,
    ) -> Self {
        self.prepare_param_data_types = prepare_param_data_types.into();
        self
    }

    /// Return the stack of outer relations' schemas, the outer most
    /// relation are at the first entry
    pub fn outer_queries_schemas(&self) -> &[DFSchemaRef] {
        &self.outer_queries_schemas_stack
    }

    /// Return an iterator of the subquery relations' schemas, innermost
    /// relation is returned first.
    ///
    /// This order corresponds to the order of resolution when looking up column
    /// references in subqueries, which start from the innermost relation and
    /// then look up the outer relations one by one until a match is found or no
    /// more outer relation exist.
    ///
    /// NOTE this is *REVERSED* order of [`Self::outer_queries_schemas`]
    ///
    /// This is useful to resolve the column reference in the subquery by
    /// looking up the outer query schemas one by one.
    pub fn outer_schemas_iter(&self) -> impl Iterator<Item = &DFSchemaRef> {
        self.outer_queries_schemas_stack.iter().rev()
    }

    /// Enter a subquery that can reference this query's inputs.
    pub fn append_outer_query_schema(&mut self, schema: DFSchemaRef) {
        self.outer_queries_schemas_stack.push(schema);
        self.outer_scopes.push(self.scope.clone());
    }

    /// The schema of the adjacent outer relation
    pub fn latest_outer_query_schema(&self) -> Option<&DFSchemaRef> {
        self.outer_queries_schemas_stack.last()
    }

    /// Remove the schema of the adjacent outer relation
    pub fn pop_outer_query_schema(&mut self) -> Option<DFSchemaRef> {
        self.outer_scopes.pop();
        self.outer_queries_schemas_stack.pop()
    }

    pub fn set_table_schema(
        &mut self,
        mut schema: Option<DFSchemaRef>,
    ) -> Option<DFSchemaRef> {
        std::mem::swap(&mut self.create_table_schema, &mut schema);
        schema
    }

    pub fn table_schema(&self) -> Option<DFSchemaRef> {
        self.create_table_schema.clone()
    }

    // Return a clone of the outer FROM schema
    pub fn outer_from_schema(&self) -> Option<Arc<DFSchema>> {
        self.outer_from_schema.clone()
    }

    /// Sets the outer FROM schema, returning the existing one, if any
    pub fn set_outer_from_schema(
        &mut self,
        mut schema: Option<DFSchemaRef>,
    ) -> Option<DFSchemaRef> {
        std::mem::swap(&mut self.outer_from_schema, &mut schema);
        schema
    }

    /// Extends the FROM schema, returning the existing one, if any
    pub fn extend_outer_from_schema(&mut self, schema: &DFSchemaRef) -> Result<()> {
        match self.outer_from_schema.as_mut() {
            Some(from_schema) => Arc::make_mut(from_schema).merge(schema),
            None => self.outer_from_schema = Some(Arc::clone(schema)),
        }
        Ok(())
    }

    /// Return the types of parameters (`$1`, `$2`, etc) if known
    pub fn prepare_param_data_types(&self) -> &[Option<FieldRef>] {
        &self.prepare_param_data_types
    }

    /// Returns true if there is a Common Table Expression (CTE) /
    /// Subquery for the specified name
    pub fn contains_cte(&self, cte_name: &str) -> bool {
        self.ctes.contains_key(cte_name)
    }

    /// Inserts a LogicalPlan for the Common Table Expression (CTE) /
    /// Subquery for the specified name
    pub fn insert_cte(&mut self, cte_name: impl Into<String>, plan: LogicalPlan) {
        let cte_name = cte_name.into();
        self.ctes.insert(cte_name, Arc::new(plan));
    }

    /// Return a plan for the Common Table Expression (CTE) / Subquery for the
    /// specified name
    pub fn get_cte(&self, cte_name: &str) -> Option<&LogicalPlan> {
        self.ctes.get(cte_name).map(|cte| cte.as_ref())
    }

    pub fn lambda_parameters(&self) -> &HashMap<String, FieldRef> {
        &self.lambda_parameters
    }

    pub fn with_lambda_parameters(
        mut self,
        parameters: impl IntoIterator<Item = FieldRef>,
    ) -> Self {
        self.lambda_parameters
            .extend(parameters.into_iter().map(|f| (f.name().clone(), f)));

        self
    }

    /// Remove the plan of CTE / Subquery for the specified name
    pub(super) fn remove_cte(&mut self, cte_name: &str) {
        self.ctes.remove(cte_name);
    }

    /// Sets the left-most set expression schema, returning the previous value
    pub(super) fn set_set_expr_left_schema(
        &mut self,
        schema: Option<DFSchemaRef>,
    ) -> Option<DFSchemaRef> {
        std::mem::replace(&mut self.set_expr_left_schema, schema)
    }
}

/// SQL query planner and binder
///
/// This struct is used to convert a SQL AST into a [`LogicalPlan`].
///
/// You can control the behavior of the planner by providing [`ParserOptions`].
///
/// It performs the following tasks:
///
/// 1. Name and type resolution (called "binding" in other systems). This
///    phase looks up table and column names using the [`ContextProvider`].
/// 2. Mechanical translation of the AST into a [`LogicalPlan`].
///
/// It does not perform type coercion, or perform optimization, which are done
/// by subsequent passes.
///
/// Key interfaces are:
/// * [`Self::sql_statement_to_plan`]: Convert a statement
///   (e.g. `SELECT ...`) into a [`LogicalPlan`]
/// * [`Self::sql_to_expr`]: Convert an expression (e.g. `1 + 2`) into an [`Expr`]
pub struct SqlToRel<'a, S: ContextProvider> {
    pub(crate) context_provider: &'a S,
    pub(crate) options: ParserOptions,
    pub(crate) ident_normalizer: IdentNormalizer,
    warnings: Mutex<Vec<Diagnostic>>,
}

impl<'a, S: ContextProvider> SqlToRel<'a, S> {
    /// Create a new query planner.
    ///
    /// The query planner derives the parser options from the context provider.
    pub fn new(context_provider: &'a S) -> Self {
        let parser_options = ParserOptions::from(&context_provider.options().sql_parser);
        Self::new_with_options(context_provider, parser_options)
    }

    /// Create a new query planner with the given parser options.
    ///
    /// The query planner ignores the parser options from the context provider
    /// and uses the given parser options instead.
    pub fn new_with_options(context_provider: &'a S, options: ParserOptions) -> Self {
        let ident_normalize = options.enable_ident_normalization;

        SqlToRel {
            context_provider,
            options,
            ident_normalizer: IdentNormalizer::new(ident_normalize),
            warnings: Mutex::new(vec![]),
        }
    }

    pub(crate) fn add_warning(&self, warning: Diagnostic) {
        self.warnings
            .lock()
            .expect("warning diagnostic lock poisoned")
            .push(warning);
    }

    /// Drain and return non-fatal warnings collected during SQL planning.
    pub fn take_warnings(&self) -> Vec<Diagnostic> {
        std::mem::take(
            &mut self
                .warnings
                .lock()
                .expect("warning diagnostic lock poisoned"),
        )
    }

    pub fn build_schema(&self, columns: Vec<SQLColumnDef>) -> Result<Schema> {
        let mut fields = Vec::with_capacity(columns.len());

        for column in columns {
            let data_type = self.convert_data_type_to_field(&column.data_type)?;
            let not_nullable = column
                .options
                .iter()
                .any(|x| x.option == ColumnOption::NotNull);
            fields.push(
                data_type
                    .as_ref()
                    .clone()
                    .with_name(self.ident_normalizer.normalize(column.name))
                    .with_nullable(!not_nullable),
            );
        }

        Ok(Schema::new(fields))
    }

    /// Returns a vector of (column_name, default_expr) pairs
    pub(super) fn build_column_defaults(
        &self,
        columns: &Vec<SQLColumnDef>,
        planner_context: &mut PlannerContext,
    ) -> Result<Vec<(String, Expr)>> {
        let mut column_defaults = vec![];
        // Default expressions are restricted, column references are not allowed
        let empty_schema = DFSchema::empty();
        let error_desc = |e: DataFusionError| match e {
            DataFusionError::SchemaError(ref err, _)
                if matches!(**err, SchemaError::FieldNotFound { .. }) =>
            {
                plan_datafusion_err!(
                    "Column reference is not allowed in the DEFAULT expression : {}",
                    e
                )
            }
            _ => e,
        };

        for column in columns {
            if let Some(default_sql_expr) =
                column.options.iter().find_map(|o| match &o.option {
                    ColumnOption::Default(expr) => Some(expr),
                    _ => None,
                })
            {
                let default_expr = self
                    .sql_to_expr(default_sql_expr.clone(), &empty_schema, planner_context)
                    .map_err(error_desc)?;
                column_defaults.push((
                    self.ident_normalizer.normalize(column.name.clone()),
                    default_expr,
                ));
            }
        }
        Ok(column_defaults)
    }

    /// Apply the given TableAlias to the input plan
    pub(crate) fn apply_table_alias(
        &self,
        plan: LogicalPlan,
        alias: TableAlias,
    ) -> Result<LogicalPlan> {
        let idents = alias.columns.into_iter().map(|c| c.name).collect();
        let plan = self.apply_expr_alias(plan, idents)?;

        LogicalPlanBuilder::from(plan)
            .alias(TableReference::bare(
                self.ident_normalizer.normalize(alias.name),
            ))?
            .build()
    }

    pub(crate) fn apply_expr_alias(
        &self,
        plan: LogicalPlan,
        idents: Vec<Ident>,
    ) -> Result<LogicalPlan> {
        if idents.is_empty() {
            Ok(plan)
        } else if idents.len() != plan.schema().fields().len() {
            plan_err!(
                "Source table contains {} columns but only {} \
                names given as column alias",
                plan.schema().fields().len(),
                idents.len()
            )
        } else {
            let columns = plan.schema().columns();
            LogicalPlanBuilder::from(plan)
                .project(columns.into_iter().zip(idents).map(|(col, ident)| {
                    Expr::Column(col).alias(self.ident_normalizer.normalize(ident))
                }))?
                .build()
        }
    }

    /// Validate the schema provides all of the columns referenced in the expressions.
    pub(crate) fn validate_schema_satisfies_exprs(
        &self,
        schema: &DFSchema,
        exprs: &[Expr],
    ) -> Result<()> {
        find_column_exprs(exprs)
            .iter()
            .try_for_each(|col| match col {
                Expr::Column(col) => match &col.relation {
                    Some(r) => schema.field_with_qualified_name(r, &col.name).map(|_| ()),
                    None => {
                        if !schema.fields_with_unqualified_name(&col.name).is_empty() {
                            Ok(())
                        } else {
                            Err(field_not_found(
                                col.relation.clone(),
                                col.name.as_str(),
                                schema,
                            ))
                        }
                    }
                }
                .map_err(|err: DataFusionError| match &err {
                    DataFusionError::SchemaError(inner, _)
                        if matches!(
                            inner.as_ref(),
                            SchemaError::FieldNotFound { .. }
                        ) =>
                    {
                        let SchemaError::FieldNotFound {
                            field,
                            valid_fields,
                        } = inner.as_ref()
                        else {
                            unreachable!()
                        };
                        let mut diagnostic = if let Some(relation) = &col.relation {
                            Diagnostic::new_error(
                                format!(
                                    "column '{}' not found in '{}'",
                                    col.name, relation
                                ),
                                col.spans().first(),
                            )
                        } else {
                            Diagnostic::new_error(
                                format!("column '{}' not found", col.name),
                                col.spans().first(),
                            )
                        };
                        add_possible_columns_to_diag(
                            &mut diagnostic,
                            field,
                            valid_fields,
                        );
                        err.with_diagnostic(diagnostic)
                    }
                    _ => err,
                }),
                _ => internal_err!("Not a column"),
            })
    }

    pub(crate) fn convert_data_type_to_field(
        &self,
        sql_type: &SQLDataType,
    ) -> Result<FieldRef> {
        // First check if any of the registered type_planner can handle this type
        if let Some(type_planner) = self.context_provider.get_type_planner()
            && let Some(data_type) = type_planner.plan_type_field(sql_type)?
        {
            return Ok(data_type);
        }

        // If no type_planner can handle this type, use the default conversion
        match sql_type {
            // Canonical Arrow extension types
            SQLDataType::Uuid => Ok(Arc::new(
                Field::new("", DataType::FixedSizeBinary(16), true)
                    .with_extension_type(Uuid),
            )),
            SQLDataType::JSON => Ok(Arc::new(
                Field::new("", DataType::Utf8, true).with_extension_type(Json::default()),
            )),
            SQLDataType::Array(ArrayElemTypeDef::AngleBracket(inner_sql_type)) => {
                // Arrays may be multi-dimensional.
                Ok(self.convert_data_type_to_field(inner_sql_type)?.into_list())
            }
            SQLDataType::Array(ArrayElemTypeDef::SquareBracket(
                inner_sql_type,
                maybe_array_size,
            )) => {
                let inner_field = self.convert_data_type_to_field(inner_sql_type)?;
                if let Some(array_size) = maybe_array_size {
                    let array_size: i32 = (*array_size).try_into().map_err(|_| {
                        plan_datafusion_err!(
                            "Array size must be a positive 32 bit integer, got {array_size}"
                        )
                    })?;
                    Ok(inner_field.into_fixed_size_list(array_size))
                } else {
                    Ok(inner_field.into_list())
                }
            }
            SQLDataType::Array(ArrayElemTypeDef::None) => {
                not_impl_err!("Arrays with unspecified type is not supported")
            }
            other => Ok(self
                .convert_simple_data_type(other)?
                .into_nullable_field_ref()),
        }
    }

    fn convert_simple_data_type(&self, sql_type: &SQLDataType) -> Result<DataType> {
        match sql_type {
            SQLDataType::Boolean | SQLDataType::Bool => Ok(DataType::Boolean),
            SQLDataType::TinyInt(_) => Ok(DataType::Int8),
            SQLDataType::SmallInt(_) | SQLDataType::Int2(_) => Ok(DataType::Int16),
            SQLDataType::Int(_) | SQLDataType::Integer(_) | SQLDataType::Int4(_) => {
                Ok(DataType::Int32)
            }
            SQLDataType::BigInt(_) | SQLDataType::Int8(_) => Ok(DataType::Int64),
            SQLDataType::TinyIntUnsigned(_) | SQLDataType::UTinyInt => Ok(DataType::UInt8),
            SQLDataType::SmallIntUnsigned(_)
            | SQLDataType::Int2Unsigned(_)
            | SQLDataType::USmallInt => {
                Ok(DataType::UInt16)
            }
            SQLDataType::IntUnsigned(_)
            | SQLDataType::IntegerUnsigned(_)
            | SQLDataType::Int4Unsigned(_) => Ok(DataType::UInt32),
            SQLDataType::Varchar(length)
            | SQLDataType::Nvarchar(length)
            | SQLDataType::CharacterVarying(length)
            | SQLDataType::CharVarying(length) => {
                match (length, self.options.support_varchar_with_length) {
                    (Some(_), false) => plan_err!(
                        "does not support Varchar with length, \
                    please set `support_varchar_with_length` to be true"
                    ),
                    _ => {
                        if self.options.map_string_types_to_utf8view {
                            Ok(DataType::Utf8View)
                        } else {
                            Ok(DataType::Utf8)
                        }
                    }
                }
            }
            SQLDataType::BigIntUnsigned(_)
            | SQLDataType::Int8Unsigned(_)
            | SQLDataType::UBigInt => {
                Ok(DataType::UInt64)
            }
            SQLDataType::Float(_)
            | SQLDataType::Real
            | SQLDataType::Float4 => Ok(DataType::Float32),
            SQLDataType::Double(ExactNumberInfo::None)
            | SQLDataType::DoublePrecision
            | SQLDataType::Float8 => Ok(DataType::Float64),
            SQLDataType::Double(
                ExactNumberInfo::Precision(_) | ExactNumberInfo::PrecisionAndScale(_, _),
            ) => {
                not_impl_err!(
                    "Unsupported SQL type (precision/scale not supported) {sql_type}"
                )
            }
            SQLDataType::Char(_) | SQLDataType::Text | SQLDataType::String(_) => {
                if self.options.map_string_types_to_utf8view {
                    Ok(DataType::Utf8View)
                } else {
                    Ok(DataType::Utf8)
                }
            }
            SQLDataType::Timestamp(precision, tz_info)
                if let Some(unit) = time_unit_for_precision(*precision) =>
            {
                let tz = if *tz_info == TimezoneInfo::Tz
                    || *tz_info == TimezoneInfo::WithTimeZone
                {
                    // Timestamp With Time Zone
                    // INPUT : [SQLDataType]   TimestampTz + [Config] Time Zone
                    // OUTPUT: [ArrowDataType] Timestamp<TimeUnit, Time Zone>
                    //
                    // Note that the configured time zone is an `Option` that is
                    // unset by default, so by default this yields the
                    // timezone-naive `Timestamp<TimeUnit, None>`. Whether that
                    // should remain the behavior is tracked in
                    // https://github.com/apache/datafusion/issues/25166
                    self.context_provider
                        .options()
                        .execution
                        .time_zone
                        .as_ref()
                        .map(|tz| tz.as_str().to_string())
                } else {
                    // Timestamp Without Time zone
                    None
                };
                Ok(DataType::Timestamp(unit, tz.map(Into::into)))
            }
            SQLDataType::Datetime(precision)
                if time_unit_for_precision(*precision).is_some() =>
            {
                self.convert_simple_data_type(&SQLDataType::Timestamp(
                    *precision,
                    TimezoneInfo::None,
                ))
            }
            SQLDataType::Date => Ok(DataType::Date32),
            SQLDataType::Time(precision, tz_info)
                if let Some(unit) = time_unit_for_precision(*precision) =>
            {
                if *tz_info == TimezoneInfo::None
                    || *tz_info == TimezoneInfo::WithoutTimeZone
                {
                    Ok(match unit {
                        TimeUnit::Second | TimeUnit::Millisecond => DataType::Time32(unit),
                        TimeUnit::Microsecond | TimeUnit::Nanosecond => {
                            DataType::Time64(unit)
                        }
                    })
                } else {
                    // We don't support TIMETZ and TIME WITH TIME ZONE for now
                    not_impl_err!("Unsupported SQL type {sql_type}")
                }
            }
            SQLDataType::Numeric(exact_number_info)
            | SQLDataType::Decimal(exact_number_info) => {
                let (precision, scale) = match *exact_number_info {
                    ExactNumberInfo::None => (None, None),
                    ExactNumberInfo::Precision(precision) => (Some(precision), None),
                    ExactNumberInfo::PrecisionAndScale(precision, scale) => {
                        (Some(precision), Some(scale))
                    }
                };
                make_decimal_type(precision, scale.map(|s| s as u64))
            }
            SQLDataType::Bytea
            | SQLDataType::Blob(None)
            | SQLDataType::Binary(None)
            | SQLDataType::Varbinary(None)
            | SQLDataType::Bytes(None) => Ok(DataType::Binary),
            SQLDataType::Interval { fields, precision } => {
                if fields.is_some() || precision.is_some() {
                    return not_impl_err!("Unsupported SQL type {sql_type}");
                }
                Ok(DataType::Interval(IntervalUnit::MonthDayNano))
            }
            SQLDataType::Struct(fields, _) => {
                let fields = fields
                    .iter()
                    .enumerate()
                    .map(|(idx, sql_struct_field)| {
                        let field = self.convert_data_type_to_field(&sql_struct_field.field_type)?;
                        let field_name = match &sql_struct_field.field_name {
                            Some(ident) => ident.clone(),
                            None => Ident::new(format!("c{idx}")),
                        };
                        Ok(field.as_ref().clone().with_name(self.ident_normalizer.normalize(field_name)))
                    })
                    .collect::<Result<Vec<_>>>()?;
                Ok(DataType::Struct(Fields::from(fields)))
            }
            SQLDataType::Map(key_type, value_type, _) => {
                let key_field = Arc::new(Field::new(
                    "key", self.convert_data_type_to_field(key_type)?.data_type().clone(), false
                ));
                let value_field = Arc::new(Field::new(
                    "value", self.convert_data_type_to_field(value_type)?.data_type().clone(), true)
                );
                let entries = DataType::Struct(Fields::from([key_field, value_field]));
                Ok(DataType::Map(Arc::new(Field::new("entries", entries, false)), false))
            }
            | SQLDataType::JSON
            | SQLDataType::Uuid
            | SQLDataType::Binary(_)
            | SQLDataType::Varbinary(_)
            | SQLDataType::Blob(_)
            | SQLDataType::Datetime(_)
            | SQLDataType::Regclass
            | SQLDataType::Custom(_, _)
            | SQLDataType::Array(_)
            | SQLDataType::Enum(_, _)
            | SQLDataType::Set(_)
            | SQLDataType::MediumInt(_)
            | SQLDataType::MediumIntUnsigned(_)
            | SQLDataType::Character(_)
            | SQLDataType::CharacterLargeObject(_)
            | SQLDataType::CharLargeObject(_)
            | SQLDataType::Timestamp(_, _)
            | SQLDataType::Time(_, _)
            | SQLDataType::Dec(_)
            | SQLDataType::BigNumeric(_)
            | SQLDataType::BigDecimal(_)
            | SQLDataType::Clob(_)
            | SQLDataType::Bytes(_)
            | SQLDataType::Int64
            | SQLDataType::Float64
            | SQLDataType::JSONB
            | SQLDataType::Unspecified
            | SQLDataType::Int16
            | SQLDataType::Int32
            | SQLDataType::Int128
            | SQLDataType::Int256
            | SQLDataType::UInt8
            | SQLDataType::UInt16
            | SQLDataType::UInt32
            | SQLDataType::UInt64
            | SQLDataType::UInt128
            | SQLDataType::UInt256
            | SQLDataType::Float32
            | SQLDataType::Date32
            | SQLDataType::Datetime64(_, _)
            | SQLDataType::FixedString(_)
            | SQLDataType::Tuple(_)
            | SQLDataType::Nested(_)
            | SQLDataType::Union(_)
            | SQLDataType::Nullable(_)
            | SQLDataType::LowCardinality(_)
            | SQLDataType::Trigger
            | SQLDataType::TinyBlob
            | SQLDataType::MediumBlob
            | SQLDataType::LongBlob
            | SQLDataType::TinyText
            | SQLDataType::MediumText
            | SQLDataType::LongText
            | SQLDataType::Bit(_)
            | SQLDataType::BitVarying(_)
            | SQLDataType::Signed
            | SQLDataType::SignedInteger
            | SQLDataType::Unsigned
            | SQLDataType::UnsignedInteger
            | SQLDataType::AnyType
            | SQLDataType::Table(_)
            | SQLDataType::VarBit(_)
            | SQLDataType::HugeInt
            | SQLDataType::UHugeInt
            | SQLDataType::TimestampNtz{..}
            | SQLDataType::NamedTable { .. }
            | SQLDataType::TsVector
            | SQLDataType::TsQuery
            | SQLDataType::GeometricType(_)
            | SQLDataType::DecimalUnsigned(_) // deprecated mysql type
            | SQLDataType::FloatUnsigned(_) // deprecated mysql type
            | SQLDataType::RealUnsigned // deprecated mysql type
            | SQLDataType::DecUnsigned(_) // deprecated mysql type
            | SQLDataType::DoubleUnsigned(_) // deprecated mysql type
            | SQLDataType::DoublePrecisionUnsigned // deprecated mysql type
            => {
                not_impl_err!("Unsupported SQL type {sql_type}")
            }
        }
    }

    pub(crate) fn object_name_to_table_reference(
        &self,
        object_name: ObjectName,
    ) -> Result<TableReference> {
        object_name_to_table_reference(
            object_name,
            self.options.enable_ident_normalization,
        )
    }
}

/// Maps SQL fractional-seconds precision to an Arrow [`TimeUnit`]. No precision
/// means nanoseconds. Returns `None` for unsupported precisions.
fn time_unit_for_precision(precision: Option<u64>) -> Option<TimeUnit> {
    match precision {
        Some(0) => Some(TimeUnit::Second),
        Some(3) => Some(TimeUnit::Millisecond),
        Some(6) => Some(TimeUnit::Microsecond),
        None | Some(9) => Some(TimeUnit::Nanosecond),
        _ => None,
    }
}

/// Create a [`TableReference`] after normalizing the specified ObjectName
///
/// Examples
/// ```text
/// ['foo']          -> Bare { table: "foo" }
/// ['"foo.bar"]]    -> Bare { table: "foo.bar" }
/// ['foo', 'Bar']   -> Partial { schema: "foo", table: "bar" } <-- note lower case "bar"
/// ['foo', 'bar']   -> Partial { schema: "foo", table: "bar" }
/// ['foo', '"Bar"'] -> Partial { schema: "foo", table: "Bar" }
/// ```
pub fn object_name_to_table_reference(
    object_name: ObjectName,
    enable_normalization: bool,
) -> Result<TableReference> {
    // Use destructure to make it clear no fields on ObjectName are ignored
    let ObjectName(object_name_parts) = object_name;
    let idents = object_name_parts
        .into_iter()
        .map(|object_name_part| {
            object_name_part.as_ident().cloned().ok_or_else(|| {
                plan_datafusion_err!(
                    "Expected identifier, but found: {:?}",
                    object_name_part
                )
            })
        })
        .collect::<Result<Vec<_>>>()?;
    idents_to_table_reference(idents, enable_normalization)
}

struct IdentTaker {
    normalizer: IdentNormalizer,
    idents: Vec<Ident>,
}

/// Take the next identifier from the back of idents, panic'ing if
/// there are none left
impl IdentTaker {
    fn new(idents: Vec<Ident>, enable_normalization: bool) -> Self {
        Self {
            normalizer: IdentNormalizer::new(enable_normalization),
            idents,
        }
    }

    fn take(&mut self) -> String {
        let ident = self.idents.pop().expect("no more identifiers");
        self.normalizer.normalize(ident)
    }

    /// Returns the number of remaining identifiers
    fn len(&self) -> usize {
        self.idents.len()
    }
}

// impl Display for a nicer error message
impl std::fmt::Display for IdentTaker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut first = true;
        for ident in self.idents.iter() {
            if !first {
                write!(f, ".")?;
            }
            write!(f, "{ident}")?;
            first = false;
        }

        Ok(())
    }
}

/// Create a [`TableReference`] after normalizing the specified identifier
pub(crate) fn idents_to_table_reference(
    idents: Vec<Ident>,
    enable_normalization: bool,
) -> Result<TableReference> {
    let mut taker = IdentTaker::new(idents, enable_normalization);

    match taker.len() {
        1 => {
            let table = taker.take();
            Ok(TableReference::bare(table))
        }
        2 => {
            let table = taker.take();
            let schema = taker.take();
            Ok(TableReference::partial(schema, table))
        }
        3 => {
            let table = taker.take();
            let schema = taker.take();
            let catalog = taker.take();
            Ok(TableReference::full(catalog, schema, table))
        }
        _ => plan_err!(
            "Unsupported compound identifier '{}'. Expected 1, 2 or 3 parts, got {}",
            taker,
            taker.len()
        ),
    }
}

/// Construct a WHERE qualifier suitable for e.g. information_schema filtering
/// from the provided object identifiers (catalog, schema and table names).
pub fn object_name_to_qualifier(
    sql_table_name: &ObjectName,
    enable_normalization: bool,
) -> Result<String> {
    let columns = vec!["table_name", "table_schema", "table_catalog"].into_iter();
    let normalizer = IdentNormalizer::new(enable_normalization);
    sql_table_name
        .0
        .iter()
        .rev()
        .zip(columns)
        .map(|(object_name_part, column_name)| {
            object_name_part
                .as_ident()
                .map(|ident| {
                    format!(
                        r#"{} = '{}'"#,
                        column_name,
                        normalizer.normalize(ident.clone())
                    )
                })
                .ok_or_else(|| {
                    plan_datafusion_err!(
                        "Expected identifier, but found: {:?}",
                        object_name_part
                    )
                })
        })
        .collect::<Result<Vec<_>>>()
        .map(|parts| parts.join(" AND "))
}
