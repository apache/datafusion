// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use super::ast::{
    DerivedRelationBuilder, QueryBuilder, RelationBuilder, SelectBuilder,
    TableRelationBuilder, TableWithJoinsBuilder,
};
use super::rewrite::subquery_alias_inner_query_and_columns;
use super::{Unparser, dialect::Dialect};
use datafusion_common::{
    Column, DFSchema, DFSchemaRef, Result, TableReference, internal_datafusion_err,
    not_impl_err, tree_node::TreeNodeRecursion,
};
use datafusion_expr::{
    Expr, JoinType, LogicalPlan, LogicalPlanBuilder, MaterializedCte, MaterializedCteId,
    MaterializedCtePlan, MaterializedCteScan,
};
use sqlparser::ast::{self, helpers::attached_token::AttachedToken};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

struct CteNames {
    table: String,
    columns: Vec<String>,
}

#[derive(Default)]
pub(super) struct PlanNames {
    ctes: HashMap<MaterializedCteId, CteNames>,
    pub(super) columns: HashMap<String, String>,
    relations: HashSet<String>,
    marks: HashMap<Column, String>,
}

impl PlanNames {
    pub(super) fn needed(node: &LogicalPlan, dialect: &dyn Dialect) -> bool {
        matches!(
            node,
            LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(_))
        ) || matches!(node, LogicalPlan::Join(j) if Unparser::existence_inputs(j).is_some())
            || node
                .schema()
                .fields()
                .iter()
                .any(|field| dialect.is_reserved_column_name(field.name()))
    }

    pub(super) fn new(plan: &LogicalPlan, dialect: &dyn Dialect) -> Result<Self> {
        let mut names = Self::default();
        let mut relations = HashSet::new();
        let mut producers = vec![];
        let mut fields = HashSet::new();
        let mut reserved = vec![];
        let mut marks = vec![];
        plan.apply_with_subqueries(|node| {
            match node {
                LogicalPlan::Join(join)
                    if matches!(
                        join.join_type,
                        JoinType::LeftMark | JoinType::RightMark
                    ) =>
                {
                    marks.push(join.schema.columns().pop().unwrap());
                }
                LogicalPlan::TableScan(scan) => {
                    relations.insert(scan.table_name.table().to_owned());
                }
                LogicalPlan::SubqueryAlias(alias) => {
                    relations.insert(alias.alias.table().to_owned());
                }
                LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(cte)) => {
                    producers.push((cte.id(), cte.body().schema().fields().len()));
                }
                _ => (),
            }
            for field in node.schema().fields() {
                if fields.insert(field.name().clone())
                    && dialect.is_reserved_column_name(field.name())
                {
                    reserved.push(field.name().clone());
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        let available = (1..)
            .map(|n| format!("__cte_{n}"))
            .filter(|name| !relations.contains(name));
        let mut slots = (0..)
            .map(|n| format!("c{n}"))
            .filter(|name| !fields.contains(name));
        for ((id, width), table) in producers.into_iter().zip(available) {
            let columns = slots.by_ref().take(width).collect();
            names.ctes.insert(id, CteNames { table, columns });
        }

        // Replanning rejects the optimizer's private column names. Each
        // reference must use the same spelling as its defining projection.
        let mut available = (1..)
            .map(|n| format!("__column_{n}"))
            .filter(|name| !fields.contains(name));
        names
            .columns
            .extend(reserved.into_iter().zip(available.by_ref()));
        names.marks.extend(marks.into_iter().zip(available));
        names.relations = relations;
        Ok(names)
    }
}

#[derive(Clone, Default)]
pub(super) struct SelectInputs {
    pub(super) columns: HashMap<Column, Column>,
    derived: Vec<(DFSchemaRef, ast::TableAlias)>,
    projected_marks: HashSet<Column>,
    next_alias: usize,
}

impl SelectInputs {
    pub(super) fn nested(&self) -> Self {
        // A correlated child can still reference an outer alias.
        Self {
            next_alias: self.next_alias,
            ..Self::default()
        }
    }

    pub(super) fn alias(&self, schema: &DFSchemaRef) -> Option<&ast::TableAlias> {
        self.derived
            .iter()
            .find_map(|(input, alias)| Arc::ptr_eq(input, schema).then_some(alias))
    }
}

fn has_multiple_qualifiers(scan: &MaterializedCteScan) -> bool {
    let mut qualifiers = scan.schema().iter().filter_map(|(q, _)| q);
    qualifiers
        .next()
        .is_some_and(|first| qualifiers.any(|q| q != first))
}

impl Unparser<'_> {
    // SELECT expressions are built before FROM. Follow only inputs that
    // stay in this SELECT. A derived query binds its own inputs.
    pub(super) fn bind_input_columns(&mut self, plan: &LogicalPlan) -> Result<()> {
        self.bind_select_inputs(plan, false)
    }

    #[cfg_attr(feature = "recursive_protection", recursive::recursive)]
    fn bind_select_inputs(&mut self, plan: &LogicalPlan, projected: bool) -> Result<()> {
        match plan {
            LogicalPlan::SubqueryAlias(_)
            | LogicalPlan::Subquery(_)
            | LogicalPlan::Union(_) => (),
            LogicalPlan::Projection(projection) if projected => {
                let mut names = HashSet::new();
                if projection
                    .schema
                    .fields()
                    .iter()
                    .any(|field| !names.insert(field.name()))
                {
                    self.bind_derived_input(&projection.schema)?;
                }
            }
            LogicalPlan::Projection(projection) => {
                if let Some(names) = &self.names
                    && !names.marks.is_empty()
                {
                    for expr in &projection.expr {
                        self.inputs.projected_marks.extend(
                            expr.column_refs()
                                .into_iter()
                                .filter(|column| names.marks.contains_key(*column))
                                .cloned(),
                        );
                    }
                }
                self.bind_select_inputs(&projection.input, true)?;
            }
            LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(cte)) => {
                self.bind_select_inputs(cte.continuation(), projected)?;
            }
            LogicalPlan::Join(join) => {
                // A projected mark is already evaluated. Inlining its EXISTS
                // inside a conditional expression changes when it runs.
                if matches!(join.join_type, JoinType::LeftMark | JoinType::RightMark)
                    && self
                        .inputs
                        .projected_marks
                        .contains(&join.schema.columns().pop().unwrap())
                {
                    self.bind_derived_input(&join.schema)?;
                } else if let Some((retained, _)) = Self::existence_inputs(join) {
                    self.bind_existence_input(retained, projected)?;
                } else {
                    for input in [&join.left, &join.right] {
                        let input = Self::unwrap_qualified_passthrough_join_projection(
                            Arc::clone(input),
                        );
                        if let LogicalPlan::Projection(p) = input.as_ref()
                            && p.schema.iter().any(|(q, _)| q.is_some())
                        {
                            self.bind_derived_input(&p.schema)?;
                        } else {
                            self.bind_select_inputs(&input, true)?;
                        }
                    }
                }
            }
            LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(scan))
                if has_multiple_qualifiers(scan) =>
            {
                let name = self
                    .names
                    .as_ref()
                    .and_then(|names| names.ctes.get(&scan.id()))
                    .ok_or_else(|| {
                        internal_datafusion_err!("Missing materialized CTE name")
                    })?;
                let table = TableReference::bare(name.table.clone());
                for (index, column) in scan.schema().columns().into_iter().enumerate() {
                    let slot = scan.projection().map_or(index, |slots| slots[index]);
                    self.inputs.columns.insert(
                        column,
                        Column::new(Some(table.clone()), name.columns[slot].clone()),
                    );
                }
            }
            _ => {
                if let [input] = plan.inputs().as_slice() {
                    self.bind_select_inputs(input, projected)?;
                }
            }
        }
        Ok(())
    }

    pub(super) fn bind_existence_input(
        &mut self,
        input: &LogicalPlan,
        projected: bool,
    ) -> Result<()> {
        if Self::derive_existence_input(input) {
            self.bind_derived_input(input.schema())
        } else {
            self.bind_select_inputs(input, projected)
        }
    }

    fn bind_derived_input(&mut self, schema: &DFSchemaRef) -> Result<()> {
        let names = self
            .names
            .as_ref()
            .ok_or_else(|| internal_datafusion_err!("Missing join input names"))?;
        let alias = loop {
            self.inputs.next_alias += 1;
            let alias = format!("__input_{}", self.inputs.next_alias);
            if !names.relations.contains(&alias) {
                break alias;
            }
        };
        let table = TableReference::bare(alias.clone());
        let mut slots = vec![];
        for (slot, column) in schema.columns().into_iter().enumerate() {
            let field = if self.dialect.supports_column_alias_in_table_alias() {
                let field = format!("c{slot}");
                slots.push(self.column_alias_to_sql(&field)?);
                field
            } else if schema.fields_with_unqualified_name(&column.name).len() == 1 {
                column.name.clone()
            } else {
                return not_impl_err!(
                    "This dialect cannot disambiguate duplicate join input names"
                );
            };
            self.inputs
                .columns
                .insert(column, Column::new(Some(table.clone()), field));
        }
        self.inputs
            .derived
            .push((Arc::clone(schema), self.new_table_alias(alias, slots)));
        Ok(())
    }

    pub(super) fn input_select_item(
        &self,
        expr: &Expr,
        output: &DFSchema,
    ) -> Result<ast::SelectItem> {
        if let Expr::Column(column) = expr
            && let Some(slot) = self
                .inputs
                .columns
                .get(column)
                .map(|slot| &slot.name)
                .or_else(|| self.names.as_ref()?.marks.get(column))
        {
            // Replacing a qualified mark with a predicate removes its table
            // name. Two different predicates can then both be called "mark".
            let alias = if output.fields_with_unqualified_name(&column.name).len() > 1 {
                slot
            } else {
                &column.name
            };
            return Ok(ast::SelectItem::ExprWithAlias {
                expr: self.col_to_sql(column)?,
                alias: self.column_alias_to_sql(alias)?,
            });
        }
        self.select_item_to_sql(expr)
    }

    pub(super) fn materialized_cte_to_sql(
        &self,
        cte: &MaterializedCte,
        query: &mut Option<QueryBuilder>,
        select: &mut SelectBuilder,
        relation: &mut RelationBuilder,
    ) -> Result<()> {
        if !self.dialect.supports_materialized_cte() {
            return not_impl_err!(
                "This dialect cannot preserve sharing with AS MATERIALIZED"
            );
        }
        let definitions = query
            .as_mut()
            .ok_or_else(|| internal_datafusion_err!("Materialized CTE requires a query"))?
            .ctes();
        let name = self
            .names
            .as_ref()
            .and_then(|names| names.ctes.get(&cte.id()))
            .ok_or_else(|| internal_datafusion_err!("Missing materialized CTE name"))?;

        // The WITH column list replaces the declaration's table alias and its
        // positional renames. Only the continuation can see this definition.
        let body = match cte.body().as_ref() {
            LogicalPlan::SubqueryAlias(alias) => {
                subquery_alias_inner_query_and_columns(alias).0
            }
            body => body,
        };
        // Implicit SELECT * can expand across both join inputs. The WITH
        // column list must follow the logical output order exactly.
        let projected;
        let body = if matches!(body, LogicalPlan::Join(_) | LogicalPlan::Aggregate(_)) {
            projected = LogicalPlanBuilder::from(body.clone())
                .project(body.schema().columns())?
                .build()?;
            &projected
        } else {
            body
        };
        let ast::Statement::Query(body) = self.plan_to_sql(body)? else {
            return not_impl_err!("Materialized CTE body must be a query");
        };
        let columns = name
            .columns
            .iter()
            .map(|name| self.new_ident_quoted_if_needs(name.clone()))
            .collect();
        let mut alias = self.new_table_alias(name.table.clone(), columns);
        alias.explicit = false;
        let mut scoped = self.scoped();
        scoped.ctes.insert(cte.id());
        definitions.push(ast::Cte {
            alias,
            query: body,
            from: None,
            materialized: Some(ast::CteAsMaterialized::Materialized),
            closing_paren_token: AttachedToken::empty(),
        });
        scoped.inputs.clone_from(&self.inputs);
        scoped.select_to_sql_recursively(cte.continuation(), query, select, relation)
    }

    fn reader_name(&self, scan: &MaterializedCteScan) -> Result<&CteNames> {
        self.names
            .as_ref()
            .filter(|_| self.ctes.contains(&scan.id()))
            .and_then(|names| names.ctes.get(&scan.id()))
            .ok_or_else(|| {
                internal_datafusion_err!(
                    "No materialized CTE in scope for scan {}",
                    scan.name()
                )
            })
    }

    pub(super) fn materialized_scan_to_sql(
        &self,
        scan: &MaterializedCteScan,
        select: &mut SelectBuilder,
        relation: &mut RelationBuilder,
    ) -> Result<()> {
        let name = self.reader_name(scan)?;
        let mut table = TableRelationBuilder::default();
        table.name(ast::ObjectName::from(vec![
            self.new_ident_quoted_if_needs(name.table.clone()),
        ]));
        if has_multiple_qualifiers(scan) && !select.inside_subquery_alias() {
            if !select.already_projected() {
                let columns = scan
                    .schema()
                    .columns()
                    .into_iter()
                    .map(|column| {
                        self.input_select_item(&Expr::Column(column), scan.schema())
                    })
                    .collect::<Result<Vec<_>>>()?;
                select.projection(columns);
            }
            relation.table(table);
            return Ok(());
        }
        let mut source = RelationBuilder::default();
        source.table(table);
        let mut from = TableWithJoinsBuilder::default();
        from.relation(source);
        let mut reader = SelectBuilder::default();
        reader.push_from(from);
        let mut projection = vec![];
        let qualifier = scan.schema().iter().find_map(|(q, _)| q);
        for (index, field) in scan.schema().fields().iter().enumerate() {
            let slot = scan.projection().map_or(index, |slots| slots[index]);
            projection.push(ast::SelectItem::ExprWithAlias {
                expr: ast::Expr::Identifier(
                    self.new_ident_quoted_if_needs(name.columns[slot].clone()),
                ),
                alias: self.column_alias_to_sql(field.name())?,
            });
        }
        if projection.is_empty() {
            // COUNT(*) can use a scan with no fields but still needs each row.
            projection.push(ast::SelectItem::UnnamedExpr(ast::Expr::value(
                ast::Value::Number("1".into(), false),
            )));
        }
        if !select.already_projected() {
            let columns = scan
                .schema()
                .columns()
                .into_iter()
                .map(|column| self.col_to_sql(&column).map(ast::SelectItem::UnnamedExpr))
                .collect::<Result<Vec<_>>>()?;
            if !columns.is_empty() {
                select.projection(columns);
            }
        }
        reader.projection(projection);
        let mut subquery = QueryBuilder::default();
        subquery.body(Box::new(ast::SetExpr::Select(Box::new(
            reader.into_select()?,
        ))));
        let mut derived = DerivedRelationBuilder::default();
        let alias = qualifier.map_or(name.table.as_str(), |q| q.table());
        derived
            .lateral(false)
            .subquery(Box::new(subquery.into_query()?))
            .alias(Some(self.new_table_alias(alias.to_owned(), vec![])));
        relation.derived(derived);
        Ok(())
    }
}
