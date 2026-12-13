// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use super::Unparser;
use super::ast::{
    DerivedRelationBuilder, QueryBuilder, RelationBuilder, SelectBuilder,
    TableRelationBuilder, TableWithJoinsBuilder,
};
use super::rewrite::subquery_alias_inner_query_and_columns;
use super::scope::{CteNames, SelectInputs};
use datafusion_common::{Result, internal_datafusion_err, not_impl_err};
use datafusion_expr::{
    LogicalPlan, LogicalPlanBuilder, MaterializedCte, MaterializedCteScan,
};
use sqlparser::ast::{self, helpers::attached_token::AttachedToken};

impl CteNames {
    pub(super) fn reader_column(
        &self,
        scan: &MaterializedCteScan,
        index: usize,
    ) -> Result<&str> {
        let slot = scan.projection().map_or(index, |slots| slots[index]);
        self.columns.get(slot).map(String::as_str).ok_or_else(|| {
            internal_datafusion_err!(
                "CTE '{}' reader position {} needs producer column {}, but the producer has {} fields",
                scan.name(), index + 1, slot + 1, self.columns.len()
            )
        })
    }
}

impl Unparser<'_> {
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
        let projected;
        let body = if matches!(body, LogicalPlan::Aggregate(_)) {
            projected = LogicalPlanBuilder::from(body.clone())
                .project(body.schema().columns())?
                .build()?;
            &projected
        } else {
            body
        };
        let ast::Statement::Query(body) = self.query_to_sql(body, true)? else {
            return not_impl_err!("Materialized CTE body must be a query");
        };
        let columns = name
            .columns
            .iter()
            .map(|name| self.new_ident_quoted_if_needs(name.clone()))
            .collect();
        let mut alias = self.new_table_alias(name.table.clone(), columns);
        alias.explicit = false;
        let mut scoped = self.same_query();
        scoped.ctes.insert(cte.id());
        definitions.push(ast::Cte {
            alias,
            query: body,
            from: None,
            materialized: Some(ast::CteAsMaterialized::Materialized),
            closing_paren_token: AttachedToken::empty(),
        });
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
        if let SelectInputs::Reader(fields) = &self.inputs {
            table.alias(self.input_alias(fields, scan.schema())?);
            if !select.already_projected() {
                select.projection(self.input_select_items(scan.schema())?);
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
            projection.push(ast::SelectItem::ExprWithAlias {
                expr: ast::Expr::Identifier(self.new_ident_quoted_if_needs(
                    name.reader_column(scan, index)?.to_owned(),
                )),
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
            if columns.is_empty() && !self.dialect.supports_empty_select_list() {
                select.projection(projection.clone());
            } else {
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
