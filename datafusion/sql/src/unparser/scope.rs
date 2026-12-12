// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! A SELECT resolves each logical input position before it renders the FROM clause.

use super::{Unparser, dialect::Dialect};
use datafusion_common::{
    Column, DFSchema, DFSchemaRef, Result, TableReference, internal_datafusion_err,
    not_impl_err, tree_node::TreeNodeRecursion,
};
use datafusion_expr::{
    Expr, JoinType, LogicalPlan, MaterializedCteId, MaterializedCtePlan,
};
use sqlparser::ast;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

pub(super) struct CteNames {
    pub(super) table: String,
    pub(super) columns: Vec<String>,
}

#[derive(Default)]
pub(super) struct PlanNames {
    pub(super) ctes: HashMap<MaterializedCteId, CteNames>,
    pub(super) columns: HashMap<String, String>,
    relations: HashSet<String>,
    fields: HashSet<String>,
    marks: HashMap<Column, String>,
}

impl PlanNames {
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
        names.fields = fields;
        Ok(names)
    }
}

/// Each leaf belongs to one occurrence in this SELECT's FROM clause.
/// Two uses of a shared plan can have the same schema and different SQL names.
#[derive(Clone, Default)]
pub(super) enum SelectInputs {
    #[default]
    Inline,
    Join(Arc<[Self; 2]>),
    Passthrough(Arc<Self>),
    Derived(Arc<InputFields>),
    FilterInput(Arc<InputFields>),
    ProjectionInput(Arc<InputFields>),
    Reader(Arc<InputFields>),
}

pub(super) struct InputFields {
    schema: DFSchemaRef,
    pub(super) alias: Option<ast::TableAlias>,
    slots: Vec<Column>,
}

impl SelectInputs {
    pub(super) fn join(left: Self, right: Self) -> Self {
        match (&left, &right) {
            (Self::Inline, Self::Inline) => Self::Inline,
            _ => Self::Join(Arc::new([left, right])),
        }
    }

    pub(super) fn derived_alias(&self) -> Option<&ast::TableAlias> {
        match self {
            Self::Derived(input) => input.alias.as_ref(),
            _ => None,
        }
    }

    pub(super) fn resolve(&self, column: &Column) -> Result<Option<&Column>> {
        match self {
            Self::Inline => Ok(None),
            Self::Passthrough(input) => input.resolve(column),
            Self::Join(inputs) => {
                match (inputs[0].resolve(column)?, inputs[1].resolve(column)?) {
                    (Some(_), Some(_)) => not_impl_err!(
                        "SQL cannot identify the join input for ambiguous column '{column}'"
                    ),
                    (left, right) => Ok(left.or(right)),
                }
            }
            Self::Derived(input)
            | Self::FilterInput(input)
            | Self::ProjectionInput(input)
            | Self::Reader(input) => {
                let Some(slot) = input.schema.maybe_index_of_column(column) else {
                    return Ok(None);
                };
                if column.relation.is_none() {
                    input.schema.field_with_unqualified_name(&column.name)?;
                    if matches!(self, Self::FilterInput(_) | Self::ProjectionInput(_)) {
                        return Ok(None);
                    }
                }
                Ok(Some(&input.slots[slot]))
            }
        }
    }
}

fn has_multiple_qualifiers(schema: &DFSchema) -> bool {
    let mut qualifiers = schema.iter().filter_map(|(q, _)| q);
    qualifiers
        .next()
        .is_some_and(|first| qualifiers.any(|q| q != first))
}

impl Unparser<'_> {
    pub(super) fn with_inputs(&self, inputs: &SelectInputs) -> Self {
        Self {
            inputs: inputs.clone(),
            ..self.same_query()
        }
    }

    pub(super) fn join_inputs(&self) -> Option<[Self; 2]> {
        match &self.inputs {
            SelectInputs::Join(inputs) => {
                // A lateral query on the right may still refer to the left
                // occurrence after that input acquired a derived table alias.
                let mut right = self.with_inputs(&inputs[1]);
                right.outer_inputs.push(inputs[0].clone());
                Some([self.with_inputs(&inputs[0]), right])
            }
            _ => None,
        }
    }

    fn derived_input_alias(plan: &LogicalPlan) -> Option<&'static str> {
        match plan {
            LogicalPlan::Projection(_) => Some("derived_projection"),
            LogicalPlan::Limit(_) => Some("derived_limit"),
            LogicalPlan::Sort(_) => Some("derived_sort"),
            LogicalPlan::Distinct(_) => Some("derived_distinct"),
            LogicalPlan::Filter(filter) => {
                Self::derived_input_alias(filter.input.as_ref())
            }
            LogicalPlan::Repartition(repartition) => {
                Self::derived_input_alias(repartition.input.as_ref())
            }
            _ => None,
        }
    }

    fn projection_fields(
        &self,
        schema: &DFSchemaRef,
        qualifier: Option<TableReference>,
        fallback: &str,
    ) -> Arc<InputFields> {
        let alias = qualifier.or_else(|| {
            self.dialect
                .requires_derived_table_alias()
                .then(|| TableReference::bare(fallback.to_owned()))
        });
        let slots = schema
            .columns()
            .into_iter()
            .map(|mut column| {
                if column.relation.is_some() {
                    column.relation.clone_from(&alias);
                }
                column
            })
            .collect();
        Arc::new(InputFields {
            schema: Arc::clone(schema),
            alias: alias.map(|q| self.new_table_alias(q.table().to_owned(), vec![])),
            slots,
        })
    }

    // SELECT expressions are built before FROM. Stop at each new query
    // boundary so that only this SELECT's inputs can supply its columns.
    pub(super) fn bind_input_columns(&mut self, plan: &LogicalPlan) -> Result<()> {
        self.inputs = self.bind_select_inputs(plan, false, &HashSet::new())?;
        Ok(())
    }

    #[cfg_attr(feature = "recursive_protection", recursive::recursive)]
    fn bind_select_inputs(
        &mut self,
        plan: &LogicalPlan,
        projected: bool,
        marks: &HashSet<Column>,
    ) -> Result<SelectInputs> {
        match plan {
            LogicalPlan::SubqueryAlias(_)
            | LogicalPlan::Subquery(_)
            | LogicalPlan::Union(_) => (),
            LogicalPlan::Filter(filter) => {
                let (input, qualifier) = match filter.input.as_ref() {
                    LogicalPlan::SubqueryAlias(alias) => {
                        (alias.input.as_ref(), Some(alias.alias.clone()))
                    }
                    input => (input, None),
                };
                if super::utils::filter_uses_projection(filter, input)
                    || (projected
                        && qualifier.is_none()
                        && matches!(input, LogicalPlan::Projection(p) if !has_multiple_qualifiers(&p.schema)))
                {
                    return Ok(SelectInputs::FilterInput(self.projection_fields(
                        filter.input.schema(),
                        qualifier,
                        "derived_projection",
                    )));
                }
                return self.bind_select_inputs(&filter.input, projected, marks);
            }
            LogicalPlan::EmptyRelation(empty)
                if !empty.produce_one_row && has_multiple_qualifiers(&empty.schema) =>
            {
                return self.bind_derived_input(&empty.schema);
            }
            LogicalPlan::Projection(projection) if projected => {
                // A selection or permutation of qualified inputs does not
                // need a SELECT of its own. Keeping the original relations in
                // scope preserves duplicate output names such as l.id, r.id.
                if Self::is_qualified_passthrough_projection(projection)
                    && matches!(
                        projection.input.as_ref(),
                        LogicalPlan::Join(_) | LogicalPlan::AsOfJoin(_)
                    )
                {
                    let source =
                        self.bind_select_inputs(&projection.input, true, marks)?;
                    return Ok(SelectInputs::Passthrough(Arc::new(source)));
                }
                if has_multiple_qualifiers(&projection.schema) {
                    // As the only input of a stacked projection, this relation
                    // can retain its first qualifier without hiding a sibling.
                    let qualifier = projection
                        .schema
                        .iter()
                        .find_map(|(q, _)| q)
                        .expect("multiple input qualifiers");
                    return self.derived_fields(
                        &projection.schema,
                        qualifier.table().to_owned(),
                    );
                }
            }
            LogicalPlan::Projection(projection) => {
                if let Some(alias) = Self::derived_input_alias(&projection.input)
                    && super::utils::find_unnest_node_within_select(plan).is_none()
                    && projection.expr.iter().any(|expr| {
                        expr.column_refs().iter().any(|col| col.relation.is_some())
                    })
                {
                    let schema = projection.input.schema();
                    let mut fields = HashSet::new();
                    if schema.fields().iter().all(|f| fields.insert(f.name())) {
                        return Ok(SelectInputs::ProjectionInput(
                            self.projection_fields(schema, None, alias),
                        ));
                    }
                }
                let mut projected_marks = HashSet::new();
                if let Some(names) = &self.names
                    && !names.marks.is_empty()
                {
                    for expr in &projection.expr {
                        projected_marks.extend(
                            expr.column_refs()
                                .into_iter()
                                .filter(|column| names.marks.contains_key(*column))
                                .cloned(),
                        );
                    }
                }
                return self.bind_select_inputs(
                    &projection.input,
                    true,
                    &projected_marks,
                );
            }
            LogicalPlan::Aggregate(_) | LogicalPlan::Window(_) => (),
            LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(cte)) => {
                return self.bind_select_inputs(cte.continuation(), projected, marks);
            }
            LogicalPlan::Join(join) => {
                // A projected mark is already evaluated. Inlining its EXISTS
                // inside a conditional expression changes when it runs.
                if matches!(join.join_type, JoinType::LeftMark | JoinType::RightMark)
                    && marks.contains(&join.schema.columns().pop().unwrap())
                {
                    return self.bind_derived_input(&join.schema);
                }
                if let Some((retained, _)) = Self::existence_inputs(join) {
                    let retained = self.bind_existence_input(retained, true, marks)?;
                    return Ok(SelectInputs::join(retained, SelectInputs::Inline));
                }
                let mut bind = |input: &Arc<LogicalPlan>| {
                    let input = Self::unwrap_qualified_passthrough_join_projection(
                        Arc::clone(input),
                    );
                    if let LogicalPlan::Projection(p) = input.as_ref()
                        && p.schema.iter().any(|(q, _)| q.is_some())
                        && (projected
                            || join.join_type != JoinType::Inner
                            || !Self::is_qualified_passthrough_projection(p))
                    {
                        self.bind_derived_input(&p.schema)
                    } else {
                        self.bind_select_inputs(&input, projected, marks)
                    }
                };
                return Ok(SelectInputs::join(bind(&join.left)?, bind(&join.right)?));
            }
            LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(scan))
                if has_multiple_qualifiers(scan.schema()) =>
            {
                let alias = self.next_input_alias()?;
                let name = self
                    .names
                    .as_ref()
                    .and_then(|names| names.ctes.get(&scan.id()))
                    .ok_or_else(|| {
                        internal_datafusion_err!("Missing materialized CTE name")
                    })?;
                let table = TableReference::bare(alias.clone());
                let slots = (0..scan.schema().fields().len())
                    .map(|index| {
                        let slot = scan.projection().map_or(index, |slots| slots[index]);
                        Column::new(Some(table.clone()), name.columns[slot].clone())
                    })
                    .collect();
                return Ok(SelectInputs::Reader(Arc::new(InputFields {
                    schema: Arc::clone(scan.schema()),
                    alias: Some(self.new_table_alias(alias, vec![])),
                    slots,
                })));
            }
            _ => {
                if let [input] = plan.inputs().as_slice() {
                    return self.bind_select_inputs(input, projected, marks);
                }
            }
        }
        Ok(SelectInputs::Inline)
    }

    pub(super) fn bind_existence_input(
        &mut self,
        input: &LogicalPlan,
        retained: bool,
        marks: &HashSet<Column>,
    ) -> Result<SelectInputs> {
        // The retained input supplies FROM for the enclosing SELECT. Keep
        // its joins visible so that l.k and r.k still have distinct owners.
        match input {
            LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(cte)) if retained => {
                return self.bind_existence_input(cte.continuation(), retained, marks);
            }
            LogicalPlan::TableScan(scan)
                if scan.fetch.is_none() && scan.skip.is_none() => {}
            LogicalPlan::EmptyRelation(empty)
                if empty.produce_one_row && empty.schema.fields().is_empty() => {}
            LogicalPlan::SubqueryAlias(_)
            | LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(_)) => {}
            LogicalPlan::Projection(p)
                if Self::is_qualified_passthrough_projection(p)
                    && (matches!(p.input.as_ref(), LogicalPlan::TableScan(_))
                        || (retained
                            && matches!(p.input.as_ref(), LogicalPlan::Join(_)))) => {}
            LogicalPlan::Join(join)
                if retained || Self::existence_inputs(join).is_some() => {}
            _ => return self.bind_derived_input(input.schema()),
        }
        self.bind_select_inputs(input, retained, marks)
    }

    fn next_input_alias(&mut self) -> Result<String> {
        let names = self
            .names
            .as_ref()
            .ok_or_else(|| internal_datafusion_err!("Missing join input names"))?;
        loop {
            self.next_alias += 1;
            let alias = format!("__input_{}", self.next_alias);
            if !names.relations.contains(&alias) {
                return Ok(alias);
            }
        }
    }

    fn bind_derived_input(&mut self, schema: &DFSchemaRef) -> Result<SelectInputs> {
        let alias = self.next_input_alias()?;
        self.derived_fields(schema, alias)
    }

    fn derived_fields(
        &self,
        schema: &DFSchemaRef,
        alias: String,
    ) -> Result<SelectInputs> {
        let names = self
            .names
            .as_ref()
            .ok_or_else(|| internal_datafusion_err!("Missing derived input names"))?;
        let table = TableReference::bare(alias.clone());
        let mut private_names = (0..)
            .map(|n| format!("c{n}"))
            .filter(|name| !names.fields.contains(name));
        let mut columns = vec![];
        let mut slots = vec![];
        let mut seen = HashSet::new();
        let mut duplicates = HashSet::new();
        for field in schema.fields() {
            if !seen.insert(field.name()) {
                duplicates.insert(field.name());
            }
        }
        for (qualifier, field) in schema.iter() {
            // A computed field can otherwise collide with an unqualified
            // expression in the enclosing query when the plan is rebuilt.
            let duplicate = duplicates.contains(field.name());
            let name = if (qualifier.is_none() || duplicate)
                && self.dialect.supports_column_alias_in_table_alias()
            {
                private_names.next().unwrap()
            } else if duplicate {
                return not_impl_err!(
                    "This dialect cannot disambiguate duplicate join input names"
                );
            } else {
                field.name().clone()
            };
            if self.dialect.supports_column_alias_in_table_alias() {
                columns.push(self.column_alias_to_sql(&name)?);
            }
            slots.push(Column::new(Some(table.clone()), name));
        }
        Ok(SelectInputs::Derived(Arc::new(InputFields {
            schema: Arc::clone(schema),
            alias: Some(self.new_table_alias(alias, columns)),
            slots,
        })))
    }

    pub(super) fn input_select_item(
        &self,
        expr: &Expr,
        output: &DFSchema,
    ) -> Result<ast::SelectItem> {
        if let Expr::Column(column) = expr {
            if let Some(slot) = self.inputs.resolve(column)? {
                if slot.name == column.name {
                    return Ok(ast::SelectItem::UnnamedExpr(self.sql_column(slot)?));
                }
                let duplicate =
                    output.fields_with_unqualified_name(&column.name).len() > 1;
                if duplicate && !self.positional_output {
                    return not_impl_err!(
                        "SQL cannot expose duplicate field '{column}' through a single derived input"
                    );
                }
                return Ok(ast::SelectItem::ExprWithAlias {
                    expr: self.sql_column(slot)?,
                    alias: self.column_alias_to_sql(if duplicate {
                        &slot.name
                    } else {
                        &column.name
                    })?,
                });
            }
            if let Some(mark) = self
                .names
                .as_ref()
                .and_then(|names| names.marks.get(column))
            {
                return Ok(ast::SelectItem::ExprWithAlias {
                    expr: self.col_to_sql(column)?,
                    alias: self.column_alias_to_sql(
                        if output.fields_with_unqualified_name(&column.name).len() > 1 {
                            mark
                        } else {
                            &column.name
                        },
                    )?,
                });
            }
        }
        self.select_item_to_sql(expr)
    }
}
