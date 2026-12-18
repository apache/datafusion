// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! A SELECT resolves each logical input position before it renders the FROM clause.

use super::{Unparser, dialect::Dialect};
use datafusion_common::{
    Column, DFSchema, DFSchemaRef, Result, TableReference, internal_datafusion_err,
    internal_err, not_impl_err,
    tree_node::{TreeNode, TreeNodeRecursion},
};
use datafusion_expr::{
    Expr, Join, JoinType, LogicalPlan, MaterializedCteId, MaterializedCtePlan, Operator,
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
    mark_alias: String,
}

impl PlanNames {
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
        let available = Self::available_cte_names(&relations);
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
        names.mark_alias = available.next().unwrap();
        names.relations = relations;
        names.fields = fields;
        Ok(names)
    }

    fn available_cte_names(relations: &HashSet<String>) -> impl Iterator<Item = String> {
        (1..)
            .map(|n| format!("__cte_{n}"))
            .filter(|name| !relations.contains(name))
    }

    pub(super) fn recursive_cte_name(&self, with: &ast::With) -> String {
        Self::available_cte_names(&self.relations)
            .find(|name| {
                !self.ctes.values().any(|cte| cte.table == *name)
                    && !with
                        .cte_tables
                        .iter()
                        .any(|cte| cte.alias.name.value == *name)
            })
            .expect("unbounded CTE name sequence")
    }
}

/// Each leaf belongs to one occurrence in this SELECT's FROM clause.
/// Two uses of a shared plan can have the same schema and different SQL names.
#[derive(Clone, Default)]
pub(super) enum SelectInputs {
    // The input keeps its SQL spelling. It needs no substitution.
    #[default]
    Inline,
    Join(Arc<[Self; 2]>),
    // ON sees both inputs. Only the retained input is in scope above the join.
    SemiAnti {
        inputs: Arc<[Self; 2]>,
        retain_left: bool,
    },
    Mark(Arc<MarkInput>),
    Passthrough(Arc<Self>),
    Derived(Arc<InputFields>),
    DerivedJoinInput(Arc<InputFields>),
    // A HAVING filter and a WHERE filter can share a SELECT. Only the
    // filter that owns this input should create its derived table.
    FilterInput {
        input: Arc<LogicalPlan>,
        fields: Arc<InputFields>,
    },
    ProjectionInput(Arc<InputFields>),
    Reader(Arc<InputFields>),
}

pub(super) struct InputFields {
    schema: DFSchemaRef,
    alias: InputAlias,
    slots: Vec<Column>,
}

enum InputAlias {
    Unnamed,
    Table(String),
    Columns(String),
}

impl InputFields {
    fn bind(
        schema: &DFSchemaRef,
        alias: InputAlias,
        mut slot: impl FnMut(usize, Column) -> Result<Column>,
    ) -> Result<Self> {
        let slots = schema
            .iter()
            .enumerate()
            .map(|(index, field)| slot(index, Column::from(field)))
            .collect::<Result<Vec<_>>>()?;
        let mut seen = HashSet::with_capacity(slots.len());
        for (index, column) in slots.iter().enumerate() {
            if !seen.insert(column) {
                return internal_err!(
                    "SELECT input at position {} requires '{}', but SQL column '{column}' is already bound",
                    index + 1,
                    Column::from(schema.qualified_field(index))
                );
            }
        }
        Ok(Self {
            schema: Arc::clone(schema),
            alias,
            slots,
        })
    }
}

pub(super) struct MarkInput {
    schema: DFSchemaRef,
    pub(super) retained: SelectInputs,
    pub(super) predicate: ast::Expr,
    pub(super) computed: Option<Column>,
}

pub(super) enum InputField<'a> {
    Column(&'a Column),
    Mark(&'a ast::Expr),
}

impl InputField<'_> {
    pub(super) fn to_sql(&self, unparser: &Unparser) -> Result<ast::Expr> {
        match self {
            Self::Column(column) => unparser.sql_column(column),
            Self::Mark(expr) => Ok((*expr).clone()),
        }
    }
}

// A projection can read a computed Boolean many times or only on
// selected rows. Only a filter that consumes it once can omit that field.
#[derive(Clone, Copy)]
enum MarkUse<'a> {
    Output,
    Filter(&'a Expr),
    Projection(&'a [Expr], Option<&'a Expr>),
    Field,
}

impl MarkUse<'_> {
    fn can_inline(self, join: &Join) -> Result<bool> {
        if matches!(self, Self::Output) {
            return Ok(true);
        }
        let is_mark = |expr: &Expr| match expr {
            Expr::Column(column) | Expr::OuterReferenceColumn(_, column) => {
                join.schema.maybe_index_of_column(column)
                    == Some(join.schema.fields().len() - 1)
            }
            _ => false,
        };
        let Self::Projection(projection, Some(predicate)) = self else {
            return Ok(false);
        };
        for expr in projection {
            if expr.exists(|expr| Ok(is_mark(expr)))? {
                return Ok(false);
            }
        }
        let mut reads = 0;
        predicate.apply(|expr| {
            reads += usize::from(is_mark(expr));
            Ok(TreeNodeRecursion::Continue)
        })?;
        if reads != 1 {
            return Ok(false);
        }

        let mut current = predicate;
        loop {
            current = match current {
                Expr::Not(expr)
                | Expr::IsTrue(expr)
                | Expr::IsFalse(expr)
                | Expr::IsNull(expr)
                | Expr::IsNotNull(expr) => expr,
                Expr::BinaryExpr(expr)
                    if matches!(expr.op, Operator::And | Operator::Or) =>
                {
                    &expr.left
                }
                _ => return Ok(is_mark(current)),
            };
        }
    }
}

impl SelectInputs {
    pub(super) fn join(left: Self, right: Self) -> Self {
        match (&left, &right) {
            (Self::Inline, Self::Inline) => Self::Inline,
            _ => Self::Join(Arc::new([left, right])),
        }
    }

    pub(super) fn derived(&self) -> Option<&InputFields> {
        match self {
            Self::Derived(input) => Some(input),
            _ => None,
        }
    }

    // None means this occurrence supplies no substitution. A sibling or
    // enclosing scope may own the reference, or its name may be unchanged.
    pub(super) fn resolve(&self, column: &Column) -> Result<Option<InputField<'_>>> {
        match self {
            Self::Inline => Ok(None),
            Self::Passthrough(input) => input.resolve(column),
            Self::SemiAnti {
                inputs,
                retain_left,
            } => {
                let [left, right] = inputs.as_ref();
                if *retain_left { left } else { right }.resolve(column)
            }
            Self::Mark(mark) => {
                let Some(slot) = mark.schema.maybe_index_of_column(column) else {
                    return Ok(None);
                };
                if slot + 1 == mark.schema.fields().len() {
                    return Ok(Some(match &mark.computed {
                        Some(column) => InputField::Column(column),
                        None => InputField::Mark(&mark.predicate),
                    }));
                }
                mark.retained.resolve(column)
            }
            Self::Join(inputs) => {
                match (inputs[0].resolve(column)?, inputs[1].resolve(column)?) {
                    (Some(_), Some(_)) => not_impl_err!(
                        "SQL cannot identify the join input for ambiguous column '{column}'"
                    ),
                    (left, right) => Ok(left.or(right)),
                }
            }
            Self::Derived(input)
            | Self::DerivedJoinInput(input)
            | Self::FilterInput { fields: input, .. }
            | Self::ProjectionInput(input)
            | Self::Reader(input) => {
                let Some(slot) = input.schema.maybe_index_of_column(column) else {
                    return Ok(None);
                };
                if column.relation.is_none() {
                    input.schema.field_with_unqualified_name(&column.name)?;
                    if matches!(self, Self::FilterInput { .. } | Self::ProjectionInput(_))
                        && input.slots[slot].name == column.name
                    {
                        return Ok(None);
                    }
                }
                Ok(Some(InputField::Column(&input.slots[slot])))
            }
        }
    }
}

fn duplicate_names(schema: &DFSchema) -> HashSet<&str> {
    let mut seen = HashSet::new();
    schema
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .filter(|name| !seen.insert(*name))
        .collect()
}

pub(super) fn has_multiple_qualifiers(schema: &DFSchema) -> bool {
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
            SelectInputs::Join(inputs) | SelectInputs::SemiAnti { inputs, .. } => {
                // A lateral query on the right may still refer to the left
                // occurrence after that input acquired a derived table alias.
                let mut right = self.with_inputs(&inputs[1]);
                right.outer_inputs.push(inputs[0].clone());
                Some([self.with_inputs(&inputs[0]), right])
            }
            _ => None,
        }
    }

    fn requires_window_subquery(&self, input: &LogicalPlan) -> bool {
        !self.dialect.supports_qualify()
            && matches!(input, LogicalPlan::Projection(p)
                if matches!(p.input.as_ref(), LogicalPlan::Window(_)))
    }

    fn derived_input_alias(&self, plan: &LogicalPlan) -> Option<&'static str> {
        match plan {
            LogicalPlan::Projection(_) => Some("derived_projection"),
            LogicalPlan::Limit(_) => Some("derived_limit"),
            LogicalPlan::Sort(_) => Some("derived_sort"),
            LogicalPlan::Distinct(_) => Some("derived_distinct"),
            LogicalPlan::Filter(filter)
                if self.requires_window_subquery(&filter.input)
                    || super::utils::has_slice_in_select(&filter.input) =>
            {
                None
            }
            LogicalPlan::Filter(filter) => {
                self.derived_input_alias(filter.input.as_ref())
            }
            LogicalPlan::Repartition(repartition) => {
                self.derived_input_alias(repartition.input.as_ref())
            }
            LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(cte)) => {
                self.derived_input_alias(cte.continuation())
            }
            _ => None,
        }
    }

    fn projection_fields(
        &self,
        schema: &DFSchemaRef,
        qualifier: Option<TableReference>,
        fallback: &str,
    ) -> Result<Arc<InputFields>> {
        let alias = qualifier.or_else(|| {
            self.dialect
                .requires_derived_table_alias()
                .then(|| TableReference::bare(fallback.to_owned()))
        });
        // An unnamed SELECT keeps the owners of its projected columns.
        // Removing both qualifiers would turn a.k and b.k into the same k.
        let duplicates = duplicate_names(schema);
        if !duplicates.is_empty()
            && let Some(alias) = &alias
        {
            return self.derived_fields(schema, alias.table().to_owned());
        }
        let table_alias = alias.as_ref().map_or(InputAlias::Unnamed, |q| {
            InputAlias::Table(q.table().to_owned())
        });
        InputFields::bind(schema, table_alias, |_, mut column| {
            if column.relation.is_some() && duplicates.is_empty() {
                column.relation.clone_from(&alias);
            }
            Ok(column)
        })
        .map(Arc::new)
    }

    // SELECT expressions are built before FROM. Stop at each new query
    // boundary so that only this SELECT's inputs can supply its columns.
    pub(super) fn bind_input_columns(&mut self, plan: &LogicalPlan) -> Result<()> {
        self.inputs = self.bind_select_inputs(plan, false, MarkUse::Output)?;
        Ok(())
    }

    #[cfg_attr(feature = "recursive_protection", recursive::recursive)]
    fn bind_select_inputs<'p>(
        &mut self,
        plan: &'p LogicalPlan,
        projected: bool,
        marks: MarkUse<'p>,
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
                // WHERE must read the completed window, even if a projection
                // passes through its result under the same name.
                let window = self.requires_window_subquery(input);
                if window
                    || super::utils::has_slice_in_select(input)
                    || super::utils::filter_uses_projection(filter, input)
                    || (projected
                        && qualifier.is_none()
                        && matches!(input, LogicalPlan::Projection(p) if !has_multiple_qualifiers(&p.schema)))
                {
                    let schema = filter.input.schema();
                    let qualifier = if window && qualifier.is_none() {
                        let alias = match schema.iter().find_map(|(q, _)| q) {
                            Some(q) if !has_multiple_qualifiers(schema) => {
                                q.table().to_owned()
                            }
                            _ => self.next_input_name("__qualify_subquery")?,
                        };
                        Some(TableReference::bare(alias))
                    } else {
                        qualifier
                    };
                    return Ok(SelectInputs::FilterInput {
                        input: Arc::clone(&filter.input),
                        fields: self.projection_fields(
                            schema,
                            qualifier,
                            "derived_projection",
                        )?,
                    });
                }
                let marks = match marks {
                    MarkUse::Output => MarkUse::Filter(&filter.predicate),
                    MarkUse::Projection(exprs, None) => {
                        MarkUse::Projection(exprs, Some(&filter.predicate))
                    }
                    _ => MarkUse::Field,
                };
                return self.bind_select_inputs(&filter.input, projected, marks);
            }
            LogicalPlan::EmptyRelation(empty)
                if !empty.produce_one_row && has_multiple_qualifiers(&empty.schema) =>
            {
                return self.bind_derived_input(&empty.schema);
            }
            LogicalPlan::EmptyRelation(empty)
                if !empty.produce_one_row
                    && self.dialect.requires_derived_table_alias()
                    && empty.schema.iter().all(|(q, _)| q.is_none()) =>
            {
                let alias = self.next_input_name("__empty")?;
                return Ok(SelectInputs::Derived(self.projection_fields(
                    &empty.schema,
                    None,
                    &alias,
                )?));
            }
            LogicalPlan::Sort(sort)
                if !projected
                    && let LogicalPlan::Projection(output) = sort.input.as_ref()
                    && let LogicalPlan::Projection(input) = output.input.as_ref()
                    && super::rewrite::sort_uses_nested_alias(sort, input) =>
            {
                let alias = self.next_input_name("__input")?;
                return Ok(SelectInputs::ProjectionInput(
                    self.derived_fields(&input.schema, alias)?,
                ));
            }
            LogicalPlan::Projection(projection) if projected => {
                // A selection or permutation of qualified inputs does not
                // need a SELECT of its own. Keeping the original relations in
                // scope preserves duplicate output names such as l.id, r.id.
                if Self::is_qualified_passthrough_projection(projection)
                    && matches!(
                        projection.input.as_ref(),
                        LogicalPlan::Join(_)
                            | LogicalPlan::AsOfJoin(_)
                            | LogicalPlan::Filter(_)
                    )
                {
                    let source =
                        self.bind_select_inputs(&projection.input, true, marks)?;
                    return Ok(SelectInputs::Passthrough(Arc::new(source)));
                }
                if has_multiple_qualifiers(&projection.schema) {
                    // A nested join can rename either of its inputs. This
                    // SELECT has one source, so it may reuse a qualifier for
                    // its table alias. Every column still binds by position.
                    let qualifier = projection
                        .schema
                        .iter()
                        .find_map(|(q, _)| q)
                        .expect("multiple input qualifiers");
                    return Ok(SelectInputs::Derived(self.derived_fields(
                        &projection.schema,
                        qualifier.table().to_owned(),
                    )?));
                }
            }
            LogicalPlan::Projection(projection) => {
                if let Some(alias) = self.derived_input_alias(&projection.input)
                    && super::utils::find_unnest_node_within_select(plan).is_none()
                    && (projection.expr.iter().any(|expr| {
                        expr.column_refs().iter().any(|col| col.relation.is_some())
                    }) || (super::utils::has_slice_in_select(&projection.input)
                        && super::utils::find_agg_node_within_select(plan, true)
                            .is_none()))
                {
                    let schema = projection.input.schema();
                    let mut fields = HashSet::new();
                    if schema.fields().iter().all(|f| fields.insert(f.name())) {
                        return Ok(SelectInputs::ProjectionInput(
                            self.projection_fields(schema, None, alias)?,
                        ));
                    }
                    // A derived table hides the qualifiers that distinguish repeated
                    // names. Give its outputs distinct names by position.
                    if matches!(
                        projection.input.as_ref(),
                        LogicalPlan::Limit(_) | LogicalPlan::Sort(_)
                    ) {
                        let alias = self.next_input_name("__input")?;
                        return Ok(SelectInputs::ProjectionInput(
                            self.derived_fields(schema, alias)?,
                        ));
                    }
                }
                let predicate = match marks {
                    MarkUse::Filter(expr) => Some(expr),
                    _ => None,
                };
                return self.bind_select_inputs(
                    &projection.input,
                    true,
                    MarkUse::Projection(&projection.expr, predicate),
                );
            }
            LogicalPlan::Window(window)
                if projected
                    && matches!(window.input.as_ref(), LogicalPlan::Projection(_)) =>
            {
                return Ok(SelectInputs::Derived(self.projection_fields(
                    window.input.schema(),
                    None,
                    "derived_projection",
                )?));
            }
            LogicalPlan::Aggregate(_) | LogicalPlan::Window(_) => {
                if let [input] = plan.inputs().as_slice()
                    && !Self::contains_projection_before_relation(input)
                {
                    return self.bind_select_inputs(input, true, MarkUse::Field);
                }
            }
            LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(cte)) => {
                self.ctes.insert(cte.id());
                let inputs =
                    self.bind_select_inputs(cte.continuation(), projected, marks);
                self.ctes.remove(&cte.id());
                return inputs;
            }
            LogicalPlan::AsOfJoin(join) => {
                let mut bind = |input: &Arc<LogicalPlan>, bounded: bool| {
                    // A bounded lookup keeps its projection inside LATERAL.
                    // Only a join in the same FROM can expose its inputs directly.
                    if !bounded {
                        let source = Self::unwrap_qualified_passthrough_join_projection(
                            Arc::clone(input),
                        );
                        if matches!(
                            source.as_ref(),
                            LogicalPlan::Join(_)
                                | LogicalPlan::AsOfJoin(_)
                                | LogicalPlan::MaterializedCte(
                                    MaterializedCtePlan::Scan(_)
                                )
                        ) {
                            return self.bind_select_inputs(
                                &source,
                                true,
                                MarkUse::Field,
                            );
                        }
                    }
                    if has_multiple_qualifiers(input.schema())
                        && self.dialect.requires_derived_table_alias()
                    {
                        self.bind_derived_input(input.schema())
                    } else {
                        Ok(SelectInputs::Inline)
                    }
                };
                return Ok(SelectInputs::join(
                    bind(&join.left, false)?,
                    bind(&join.right, !join.bounds.is_empty())?,
                ));
            }
            LogicalPlan::Join(join) => {
                if self.use_explicit_join(join) {
                    let retain_left =
                        matches!(join.join_type, JoinType::LeftSemi | JoinType::LeftAnti);
                    let inputs = [
                        self.bind_semi_anti_input(&join.left, &join.right, retain_left)?,
                        self.bind_semi_anti_input(&join.right, &join.left, !retain_left)?,
                    ];
                    return Ok(SelectInputs::SemiAnti {
                        inputs: Arc::new(inputs),
                        retain_left,
                    });
                }
                if let Some((retained, tested)) = Self::existence_inputs(join) {
                    let mark = matches!(
                        join.join_type,
                        JoinType::LeftMark | JoinType::RightMark
                    );
                    let computed = if mark && !marks.can_inline(join)? {
                        if !has_multiple_qualifiers(retained.schema())
                            || self.dialect.requires_derived_table_alias()
                        {
                            return self.bind_derived_input(&join.schema);
                        }
                        // A table alias would hide the owners of a.k and b.k.
                        // Name only the Boolean that this SELECT computes.
                        Some(Column::new_unqualified(self.next_input_name("__mark")?))
                    } else {
                        None
                    };
                    let retained = self.bind_existence_input(retained, true)?;
                    if mark {
                        let predicate = self
                            .with_inputs(&retained)
                            .existence_predicate(join, tested)?;
                        return Ok(SelectInputs::Mark(Arc::new(MarkInput {
                            schema: Arc::clone(&join.schema),
                            retained,
                            predicate,
                            computed,
                        })));
                    }
                    return Ok(SelectInputs::join(retained, SelectInputs::Inline));
                }
                let mut bind = |input: &Arc<LogicalPlan>| {
                    let input = Self::unwrap_qualified_passthrough_join_projection(
                        Arc::clone(input),
                    );
                    // Even a zero-column row needs a FROM item in a join.
                    // A sort or limit also starts a SELECT and hides the
                    // qualifiers of the relations inside it.
                    if input.schema().fields().is_empty()
                        || matches!(
                            input.as_ref(),
                            LogicalPlan::Limit(_) | LogicalPlan::Sort(_)
                        )
                    {
                        let alias = self.next_input_name("__input")?;
                        return Ok(SelectInputs::DerivedJoinInput(
                            self.derived_fields(input.schema(), alias)?,
                        ));
                    }
                    if let LogicalPlan::Projection(p) = input.as_ref()
                        && p.schema.iter().any(|(q, _)| q.is_some())
                    {
                        if join.join_type == JoinType::Inner
                            && Self::is_qualified_passthrough_projection(p)
                            && matches!(
                                p.input.as_ref(),
                                LogicalPlan::Filter(_) | LogicalPlan::TableScan(_)
                            )
                        {
                            let source =
                                self.bind_select_inputs(&p.input, true, MarkUse::Field)?;
                            return Ok(SelectInputs::Passthrough(Arc::new(source)));
                        }
                        self.bind_derived_input(&p.schema)
                    } else {
                        self.bind_select_inputs(&input, true, MarkUse::Field)
                    }
                };
                return Ok(SelectInputs::join(bind(&join.left)?, bind(&join.right)?));
            }
            LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(scan))
                if has_multiple_qualifiers(scan.schema()) =>
            {
                let alias = self.next_input_name("__input")?;
                let name = self
                    .names
                    .as_ref()
                    .and_then(|names| names.ctes.get(&scan.id()))
                    .ok_or_else(|| {
                        internal_datafusion_err!("Missing materialized CTE name")
                    })?;
                let table = TableReference::bare(alias.clone());
                let fields = InputFields::bind(
                    scan.schema(),
                    InputAlias::Table(alias),
                    |index, _| {
                        Ok(Column::new(
                            Some(table.clone()),
                            name.reader_column(scan, index)?,
                        ))
                    },
                )?;
                return Ok(SelectInputs::Reader(Arc::new(fields)));
            }
            _ => {
                if let [input] = plan.inputs().as_slice() {
                    return self.bind_select_inputs(input, projected, MarkUse::Field);
                }
            }
        }
        Ok(SelectInputs::Inline)
    }

    fn bind_semi_anti_input(
        &mut self,
        input: &LogicalPlan,
        other: &LogicalPlan,
        retained: bool,
    ) -> Result<SelectInputs> {
        // Keep the original qualifiers when the output includes both l.k
        // and r.k. A single derived table would hide their owners.
        if matches!(
            input,
            LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(_))
        ) || (retained && has_multiple_qualifiers(input.schema()))
        {
            return self.bind_select_inputs(input, true, MarkUse::Field);
        }
        // A tested-side filter cannot be lifted to WHERE. A retained-side
        // filter in ON would bring rejected rows back in an anti join.
        // An alias alone does not isolate filters pushed into a scan.
        let mut source = input;
        let mut qualifier = None;
        while let LogicalPlan::SubqueryAlias(alias) = source {
            qualifier.get_or_insert(&alias.alias);
            source = &alias.input;
        }
        if let LogicalPlan::TableScan(scan) = source {
            qualifier.get_or_insert(&scan.table_name);
        }
        let alias = if let Some(name) = qualifier
            && !other.schema().iter().any(|(q, _)| q == Some(name))
        {
            if matches!(source, LogicalPlan::TableScan(scan)
                if scan.filters.is_empty() && scan.fetch.is_none() && scan.skip.is_none())
            {
                return Ok(SelectInputs::Inline);
            }
            name.table().to_owned()
        } else {
            self.next_input_name("__input")?
        };
        Ok(SelectInputs::DerivedJoinInput(
            self.derived_fields(input.schema(), alias)?,
        ))
    }

    pub(super) fn bind_tested_input(
        &mut self,
        input: &LogicalPlan,
    ) -> Result<SelectInputs> {
        self.bind_existence_input(input, false)
    }

    fn bind_existence_input(
        &mut self,
        input: &LogicalPlan,
        retained: bool,
    ) -> Result<SelectInputs> {
        // The retained input supplies FROM for the enclosing SELECT. Keep
        // its joins visible so that l.k and r.k still have distinct owners.
        match input {
            LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(cte)) if retained => {
                return self.bind_existence_input(cte.continuation(), retained);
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
                            && matches!(
                                p.input.as_ref(),
                                LogicalPlan::Join(_)
                                    | LogicalPlan::AsOfJoin(_)
                                    | LogicalPlan::Filter(_)
                            ))) => {}
            LogicalPlan::Join(join)
                if retained || Self::existence_inputs(join).is_some() => {}
            _ => return self.bind_derived_input(input.schema()),
        }
        self.bind_select_inputs(input, retained, MarkUse::Field)
    }

    pub(super) fn next_input_name(&mut self, prefix: &str) -> Result<String> {
        let names = self
            .names
            .as_ref()
            .ok_or_else(|| internal_datafusion_err!("Missing join input names"))?;
        loop {
            self.next_alias += 1;
            let alias = format!("{prefix}_{}", self.next_alias);
            if !names.relations.contains(&alias) && !names.fields.contains(&alias) {
                return Ok(alias);
            }
        }
    }

    fn bind_derived_input(&mut self, schema: &DFSchemaRef) -> Result<SelectInputs> {
        let alias = self.next_input_name("__input")?;
        Ok(SelectInputs::Derived(self.derived_fields(schema, alias)?))
    }

    fn derived_fields(
        &self,
        schema: &DFSchemaRef,
        alias: String,
    ) -> Result<Arc<InputFields>> {
        let names = self
            .names
            .as_ref()
            .ok_or_else(|| internal_datafusion_err!("Missing derived input names"))?;
        let table = TableReference::bare(alias.clone());
        let mut private_names = (0..)
            .map(|n| format!("c{n}"))
            .filter(|name| !names.fields.contains(name));
        let duplicates = duplicate_names(schema);
        InputFields::bind(schema, InputAlias::Columns(alias), |_, column| {
            // A computed field can otherwise collide with an unqualified
            // expression in the enclosing query when the plan is rebuilt.
            let duplicate = duplicates.contains(column.name.as_str());
            let name = if (column.relation.is_none() || duplicate)
                && self.dialect.supports_column_alias_in_table_alias()
            {
                private_names.next().unwrap()
            } else if duplicate {
                return not_impl_err!(
                    "This dialect cannot disambiguate duplicate join input names"
                );
            } else {
                column.name
            };
            Ok(Column::new(Some(table.clone()), name))
        })
        .map(Arc::new)
    }

    // Consumers bind before FROM is rendered. Check the actual relation,
    // including order and qualifier, before naming its fields by position.
    pub(super) fn input_alias(
        &self,
        fields: &InputFields,
        source: &DFSchemaRef,
    ) -> Result<Option<ast::TableAlias>> {
        if !Arc::ptr_eq(&fields.schema, source) {
            let mut required = fields.schema.iter();
            let mut actual = source.iter();
            let width = fields.schema.fields().len().max(source.fields().len());
            for index in 0..width {
                let required = required.next();
                let actual = actual.next();
                if required != actual {
                    return internal_err!(
                        "Derived input at position {} requires {required:?}, got {actual:?}",
                        index + 1
                    );
                }
            }
        }
        let (table, columns) = match &fields.alias {
            InputAlias::Unnamed => return Ok(None),
            InputAlias::Columns(table)
                if self.dialect.supports_column_alias_in_table_alias() =>
            {
                let columns = fields
                    .slots
                    .iter()
                    .map(|slot| self.column_alias_to_sql(&slot.name))
                    .collect::<Result<_>>()?;
                (table, columns)
            }
            InputAlias::Columns(table) | InputAlias::Table(table) => (table, vec![]),
        };
        Ok(Some(self.new_table_alias(table.clone(), columns)))
    }

    pub(super) fn input_select_items(
        &self,
        schema: &DFSchema,
    ) -> Result<Vec<ast::SelectItem>> {
        schema
            .columns()
            .into_iter()
            .map(|column| self.input_select_item(&Expr::Column(column), schema))
            .collect()
    }

    pub(super) fn input_select_item(
        &self,
        expr: &Expr,
        output: &DFSchema,
    ) -> Result<ast::SelectItem> {
        if let Expr::Column(column) = expr {
            match self.inputs.resolve(column)? {
                Some(InputField::Column(slot)) => {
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
                Some(InputField::Mark(predicate)) => {
                    let alias =
                        if output.fields_with_unqualified_name(&column.name).len() > 1 {
                            if !self.positional_output {
                                return not_impl_err!(
                                    "SQL cannot expose duplicate mark field '{column}'"
                                );
                            }
                            &self.names.as_ref().unwrap().mark_alias
                        } else {
                            &column.name
                        };
                    return Ok(ast::SelectItem::ExprWithAlias {
                        expr: predicate.clone(),
                        alias: self.column_alias_to_sql(alias)?,
                    });
                }
                None => (),
            }
        }
        self.select_item_to_sql(expr)
    }
}
