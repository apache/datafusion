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
use datafusion_common::{
    Result, internal_datafusion_err, internal_err, not_impl_err,
    tree_node::{TreeNode, TreeNodeRecursion},
};
use datafusion_expr::{
    LogicalPlan, LogicalPlanBuilder, MaterializedCte, MaterializedCteScan,
    RecursiveQuery, TableScan, TableSource,
};
use sqlparser::ast::{self, helpers::attached_token::AttachedToken};
use std::sync::Arc;

pub(super) struct WorkTableBinding {
    source: Arc<dyn TableSource>,
    names: CteNames,
}

impl WorkTableBinding {
    fn try_new(recursive: &RecursiveQuery, table: String) -> Result<Self> {
        let mut source = None;
        recursive.recursive_term.apply(|node| {
            if matches!(node, LogicalPlan::RecursiveQuery(_)) {
                return not_impl_err!("Nested recursion in a recursive term");
            }
            if let LogicalPlan::TableScan(scan) = node
                && let Some(owner) = scan.source.cte_work_table_name()
            {
                if owner != recursive.name || source.is_some() {
                    return not_impl_err!(
                        "Recursive term requires one local working table"
                    );
                }
                source = Some(Arc::clone(&scan.source));
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        let Some(source) = source else {
            return not_impl_err!(
                "Recursive term has no working table for '{}'",
                recursive.name
            );
        };
        // The source describes all iteration slots. A pushed projection may
        // read only some of them, in a different order.
        let schema = source.schema();
        let anchor = recursive.static_term.schema();
        Unparser::check_output_width(
            &recursive.static_term,
            "Working table",
            schema.fields().len(),
        )?;
        for (index, (field, seed)) in
            schema.fields().iter().zip(anchor.fields()).enumerate()
        {
            if field.data_type() != seed.data_type() {
                return internal_err!(
                    "Working table '{}' at position {} has type {}, expected {} from the anchor",
                    recursive.name,
                    index + 1,
                    field.data_type(),
                    seed.data_type()
                );
            }
        }
        let columns = schema.fields().iter().map(|f| f.name().clone()).collect();
        Ok(Self {
            source,
            names: CteNames { table, columns },
        })
    }
}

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
    fn cte_definition(
        mut alias: ast::TableAlias,
        query: Box<ast::Query>,
        materialized: Option<ast::CteAsMaterialized>,
    ) -> ast::Cte {
        alias.explicit = false;
        ast::Cte {
            alias,
            query,
            from: None,
            materialized,
            closing_paren_token: AttachedToken::empty(),
        }
    }

    pub(super) fn recursive_query_to_sql(
        &self,
        recursive: &RecursiveQuery,
        query: &mut Option<QueryBuilder>,
        relation: &mut RelationBuilder,
    ) -> Result<()> {
        if !self.dialect.supports_recursive_cte() {
            return not_impl_err!("This dialect cannot preserve WITH RECURSIVE");
        }
        let with = query
            .as_mut()
            .ok_or_else(|| internal_datafusion_err!("Recursive CTE requires a query"))?
            .with_clause();
        let table = self
            .names
            .as_ref()
            .ok_or_else(|| internal_datafusion_err!("Missing CTE names"))?
            .recursive_cte_name(with);
        let working = Arc::new(WorkTableBinding::try_new(recursive, table)?);
        // The anchor sees only the enclosing CTEs. Each iteration must rebuild
        // any materialized inputs inside the recursive term from its current rows.
        let ast::Statement::Query(left) =
            self.query_to_sql(&recursive.static_term, true)?
        else {
            return not_impl_err!("Recursive anchor must be a query");
        };
        let mut term = self.same_query();
        term.work_table = Some(Arc::clone(&working));
        let ast::Statement::Query(right) =
            term.query_to_sql(&recursive.recursive_term, true)?
        else {
            return not_impl_err!("Recursive term must be a query");
        };
        let mut body = QueryBuilder::default();
        body.body(Box::new(ast::SetExpr::SetOperation {
            op: ast::SetOperator::Union,
            set_quantifier: if recursive.is_distinct {
                ast::SetQuantifier::None
            } else {
                ast::SetQuantifier::All
            },
            left: Box::new(ast::SetExpr::Query(left)),
            right: Box::new(ast::SetExpr::Query(right)),
        }));

        // Decorrelation appends the captured values to both schemas in order,
        // with different private names for the working table and the result.
        let name = &working.names;
        let columns = name
            .columns
            .iter()
            .map(|column| self.column_alias_to_sql(column))
            .collect::<Result<_>>()?;
        with.recursive = true;
        with.cte_tables.push(Self::cte_definition(
            self.new_table_alias(name.table.clone(), columns),
            Box::new(body.into_query()?),
            None,
        ));
        let mut result = TableRelationBuilder::default();
        result.name(ast::ObjectName::from(vec![
            self.new_ident_quoted_if_needs(name.table.clone()),
        ]));
        let anchor = recursive.static_term.schema();
        if !name
            .columns
            .iter()
            .eq(anchor.fields().iter().map(|f| f.name()))
        {
            if !self.dialect.supports_column_alias_in_table_alias() {
                return not_impl_err!(
                    "This dialect cannot rename recursive output columns by position"
                );
            }
            let columns = anchor
                .fields()
                .iter()
                .map(|field| self.column_alias_to_sql(field.name()))
                .collect::<Result<_>>()?;
            result.alias(Some(self.new_table_alias(name.table.clone(), columns)));
        }
        relation.table(result);
        Ok(())
    }

    pub(super) fn work_table_to_sql(
        &self,
        scan: &TableScan,
        relation: &mut RelationBuilder,
    ) -> Result<()> {
        let Some(binding) = self
            .work_table
            .as_ref()
            .filter(|binding| Arc::ptr_eq(&binding.source, &scan.source))
        else {
            return internal_err!(
                "No recursive CTE in scope for working table {}",
                scan.table_name
            );
        };
        let mut table = TableRelationBuilder::default();
        table
            .name(ast::ObjectName::from(vec![
                self.new_ident_quoted_if_needs(binding.names.table.clone()),
            ]))
            .alias(Some(
                self.new_table_alias(scan.table_name.table().to_owned(), vec![]),
            ));
        relation.table(table);
        Ok(())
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
            .with_clause();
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
        let mut scoped = self.same_query();
        scoped.ctes.insert(cte.id());
        definitions.cte_tables.push(Self::cte_definition(
            self.new_table_alias(name.table.clone(), columns),
            body,
            Some(ast::CteAsMaterialized::Materialized),
        ));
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
