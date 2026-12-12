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
    Column, DFSchema, Result, TableReference, internal_datafusion_err, not_impl_err,
    tree_node::{TreeNode, TreeNodeRecursion},
};
use datafusion_expr::{
    Expr, LogicalPlan, LogicalPlanBuilder, MaterializedCte, MaterializedCteId,
    MaterializedCtePlan, MaterializedCteScan,
};
use sqlparser::ast::{self, helpers::attached_token::AttachedToken};
use std::collections::{HashMap, HashSet};

struct CteNames {
    table: String,
    columns: Vec<String>,
}

#[derive(Default)]
pub(super) struct PlanNames {
    ctes: HashMap<MaterializedCteId, CteNames>,
    pub(super) columns: HashMap<String, String>,
}

impl PlanNames {
    pub(super) fn needed(node: &LogicalPlan, dialect: &dyn Dialect) -> bool {
        matches!(
            node,
            LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(_))
        ) || node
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
        plan.apply_with_subqueries(|node| {
            match node {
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
        let available = (1..)
            .map(|n| format!("__column_{n}"))
            .filter(|name| !fields.contains(name));
        names.columns.extend(reserved.into_iter().zip(available));
        Ok(names)
    }
}

fn has_multiple_qualifiers(scan: &MaterializedCteScan) -> bool {
    let mut qualifiers = scan.schema().iter().filter_map(|(q, _)| q);
    qualifiers
        .next()
        .is_some_and(|first| qualifiers.any(|q| q != first))
}

impl Unparser<'_> {
    // An optimized join can materialize both l.v and r.v. A SQL reader has
    // one table name, so references in its SELECT must use the producer slots.
    pub(super) fn bind_reader_columns(&mut self, plan: &LogicalPlan) -> Result<()> {
        if self.ctes.is_empty() {
            return Ok(());
        }
        let mut bindings = HashMap::new();
        plan.apply(|node| {
            match node {
                LogicalPlan::SubqueryAlias(_)
                | LogicalPlan::Subquery(_)
                | LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(_)) => {
                    return Ok(TreeNodeRecursion::Jump);
                }
                LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(scan))
                    if has_multiple_qualifiers(scan) =>
                {
                    let name = self.reader_name(scan)?;
                    let table = TableReference::bare(name.table.clone());
                    for (index, column) in scan.schema().columns().into_iter().enumerate()
                    {
                        let slot = scan.projection().map_or(index, |slots| slots[index]);
                        bindings.insert(
                            column,
                            Column::new(Some(table.clone()), name.columns[slot].clone()),
                        );
                    }
                }
                _ => (),
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        self.reader_columns = bindings;
        Ok(())
    }

    pub(super) fn reader_select_item(
        &self,
        expr: &Expr,
        output: &DFSchema,
    ) -> Result<ast::SelectItem> {
        if let Expr::Column(column) = expr
            && let Some(slot) = self.reader_columns.get(column)
        {
            // Removing qualifiers must not turn two different fields into
            // two aliases for the same SQL column name.
            let name = if output.fields_with_unqualified_name(&column.name).len() > 1 {
                &slot.name
            } else {
                &column.name
            };
            return Ok(ast::SelectItem::ExprWithAlias {
                expr: self.col_to_sql(column)?,
                alias: self.column_alias_to_sql(name)?,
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
        scoped.bind_reader_columns(cte.continuation())?;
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
                        self.reader_select_item(&Expr::Column(column), scan.schema())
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
