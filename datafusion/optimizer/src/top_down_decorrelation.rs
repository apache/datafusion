// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Scoped access analysis and top-down decorrelation.

mod consumer;
mod demand;
mod frontier;
mod table_functions;

use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion_common::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{
    Column, DFSchema, DFSchemaRef, DataFusionError, HashMap, HashSet, Result,
    SchemaError, TableReference, internal_err, schema_datafusion_err,
};
use datafusion_expr::expr::SqlOuterReference;
use datafusion_expr::{
    Expr, LogicalPlan, MaterializedCteId, MaterializedCtePlan, Subquery,
};

use crate::analyzer::AnalyzerRule;
use crate::utils::{set_operation, unalias};

use consumer::{Consumer, ExprContext, ExpressionUse};

#[derive(Debug)]
pub(crate) struct TopDownDecorrelation;

pub(crate) fn inline_correlated_ctes(plan: LogicalPlan) -> Result<LogicalPlan> {
    frontier::sharing::inline_correlated_ctes(plan)
}

impl TopDownDecorrelation {
    pub(crate) fn applies(plan: &LogicalPlan) -> Result<bool> {
        plan.exists(|node| {
            if matches!(node, LogicalPlan::Subquery(_))
                || matches!(node, LogicalPlan::Projection(projection) if projection.sql_bindings().is_some())
            {
                return Ok(true);
            }
            let mut found = false;
            node.apply_expressions(|expr| {
                found = expr.exists(|expr| {
                    Ok(subquery(expr).is_some() || matches!(expr, Expr::OuterReferenceColumn(..)))
                })?;
                Ok(if found { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
            })?;
            Ok(found)
        })
    }

    pub(crate) fn check_legacy_bindings(plan: &LogicalPlan) -> Result<()> {
        // A bound plan can be executed in a different session from the one
        // that planned or decoded it. The legacy rules resolve captures by
        // name, so an intervening scope must not hide the annotated binding.
        let mut has_ancestor_reference = false;
        plan.apply_with_subqueries(|node| {
            if let LogicalPlan::Projection(projection) = node
                && let Some(bindings) = projection.sql_bindings()
                && bindings.references.iter().any(|r| r.levels_out > 1)
            {
                has_ancestor_reference = true;
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        if has_ancestor_reference
            && BindingIndex::build_with_sql(plan, plan)?.shadowed_capture
        {
            return frontier::unsupported_shadowed_capture();
        }
        Ok(())
    }
}

impl AnalyzerRule for TopDownDecorrelation {
    fn name(&self) -> &str {
        "top_down_decorrelation"
    }

    #[cfg_attr(feature = "recursive_protection", recursive::recursive)]
    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        if let LogicalPlan::Analyze(mut analyze) = plan {
            // Admission and binding ownership belong to the query being measured.
            analyze.input =
                Arc::new(self.analyze(Arc::unwrap_or_clone(analyze.input), config)?);
            return Ok(LogicalPlan::Analyze(analyze));
        }
        let pruned = frontier::ordered::prune_zero_fetches(plan.clone())?;
        let pruned = table_functions::lower_lateral_expansions(pruned)?;
        let pruned = consumer::prepare_subquery_inputs(pruned)?;
        let pruned = consumer::prune_unreachable_expressions(pruned, config)?;
        // Folding an empty comparison can prove an enclosing expression non-null.
        // All other field properties must survive pruning.
        let schema = Arc::clone(pruned.schema());
        let original = plan.schema();
        if !Arc::ptr_eq(original, &schema) {
            let same_fields = original.iter().zip(schema.iter()).all(
                |((qualifier, field), (relation, inferred))| {
                    qualifier == relation
                        && field.contains(inferred)
                        && field.metadata() == inferred.metadata()
                        && field.data_type() == inferred.data_type()
                },
            );
            if original.fields().len() != schema.fields().len() || !same_fields {
                return internal_err!("subquery pruning changed the output fields");
            }
        }
        let analysis = BindingIndex::build_with_sql(&pruned, &plan)?;
        log::debug!("{analysis:?}");
        let result = frontier::rewrite(pruned, &analysis, config)?;
        OutputMap::checked(
            &schema,
            result.schema(),
            (0..schema.fields().len()).collect(),
            BTreeMap::new(),
        )?;
        Ok(result)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct OperatorId(usize);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum EvaluationEdge {
    Input,
    Left,
    Right,
    Pair,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct Evaluation {
    operator: OperatorId,
    edge: EvaluationEdge,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct Binding {
    owner: Evaluation,
    slot: BindingSlot,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum BindingSlot {
    Value(usize),
    Occurrence(usize),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum InputEdge {
    Root,
    Child(OperatorId, usize),
    CteBody(OperatorId),
    CteContinuation(OperatorId),
    Dependent(usize),
}

#[derive(Debug)]
struct OperatorOccurrence {
    input: InputEdge,
    end: OperatorId,
    cte_read: Option<MaterializedCteId>,
    work_table_read: bool,
    volatile_join_evaluation: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Access {
    at: Evaluation,
    binding: Binding,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct OutputMap {
    visible: Vec<usize>,
    representatives: BTreeMap<Binding, usize>,
}

impl OutputMap {
    fn checked(
        original: &DFSchema,
        rewritten: &DFSchema,
        visible: Vec<usize>,
        representatives: BTreeMap<Binding, usize>,
    ) -> Result<Self> {
        let mut seen = HashSet::with_capacity(visible.len());
        if visible.len() != original.fields().len()
            || original.iter().zip(&visible).any(|(field, &index)| {
                index >= rewritten.fields().len()
                    || !seen.insert(index)
                    || field != rewritten.qualified_field(index)
            })
            || representatives
                .values()
                .any(|&index| index >= rewritten.fields().len())
        {
            return internal_err!("invalid decorrelation output mapping");
        }
        Ok(Self {
            visible,
            representatives,
        })
    }
}

#[derive(Debug)]
struct RewrittenSubtree {
    plan: Arc<LogicalPlan>,
    output: OutputMap,
}

impl RewrittenSubtree {
    fn unchanged(plan: &Arc<LogicalPlan>) -> Result<Self> {
        let schema = plan.schema();
        let output = OutputMap::checked(
            schema,
            schema,
            (0..schema.fields().len()).collect(),
            BTreeMap::new(),
        )?;
        Ok(Self {
            plan: Arc::clone(plan),
            output,
        })
    }
}

#[derive(Debug)]
struct Dependency {
    owner: Evaluation,
    parent: Option<usize>,
    consumer: Consumer,
    usage: ExpressionUse,
    right: Arc<LogicalPlan>,
    accesses: Vec<Access>,
    nested_capture: bool,
}

impl Dependency {
    fn is_correlated(&self) -> bool {
        self.nested_capture || !self.accesses.is_empty()
    }
}

#[derive(Clone, Copy)]
struct Inputs<'a> {
    left: &'a DFSchemaRef,
    right: Option<&'a DFSchemaRef>,
}

impl<'a> Inputs<'a> {
    fn single(left: &'a DFSchemaRef) -> Self {
        Self { left, right: None }
    }

    fn fields(
        self,
    ) -> impl Iterator<Item = (usize, (Option<&'a TableReference>, &'a FieldRef))> {
        self.left
            .iter()
            .chain(self.right.into_iter().flat_map(|schema| schema.iter()))
            .enumerate()
    }
}

struct Scope {
    owner: Evaluation,
    left: DFSchemaRef,
    right: Option<DFSchemaRef>,
    dependency: usize,
}

impl Scope {
    fn inputs(&self) -> Inputs<'_> {
        Inputs {
            left: &self.left,
            right: self.right.as_ref(),
        }
    }
}

#[derive(Default)]
struct BindingIndex {
    operators: Vec<OperatorOccurrence>,
    dependencies: Vec<Dependency>,
    sql_references: HashMap<*const Field, SqlOuterReference>,
    unresolved: Vec<DataFusionError>,
    references: BTreeMap<OperatorId, HashMap<(*const Field, Column), Binding>>,
    volatile_ctes: BTreeMap<OperatorId, usize>,
    float_captures: Vec<(Binding, Evaluation)>,
    shadowed_capture: bool,
}

impl std::fmt::Debug for BindingIndex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let dependencies = self
            .dependencies
            .iter()
            .map(|dep| (dep.owner, &dep.consumer, &dep.usage, &dep.accesses))
            .collect::<Vec<_>>();
        let operators = self
            .operators
            .iter()
            .map(|node| (node.input, node.end, node.cte_read))
            .collect::<Vec<_>>();
        f.debug_struct("BindingIndex")
            .field("operators", &operators)
            .field("dependencies", &dependencies)
            .field("unresolved", &self.unresolved)
            .finish()
    }
}

impl BindingIndex {
    #[cfg(test)]
    fn build(plan: &LogicalPlan) -> Result<Self> {
        Self::build_with_sql(plan, plan)
    }

    fn build_with_sql(plan: &LogicalPlan, original: &LogicalPlan) -> Result<Self> {
        let mut index = Self::default();
        // A projection can carry annotations for a capture lower in the plan.
        // Index them before resolving references in evaluation order.
        original.apply_with_subqueries(|node| {
            if let LogicalPlan::Projection(projection) = node
                && let Some(sql) = projection.sql_bindings()
            {
                index
                    .sql_references
                    .extend(sql.references.iter().map(|reference| {
                        (Arc::as_ptr(&reference.reference), reference.clone())
                    }));
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        index.visit(plan, InputEdge::Root, &mut vec![])?;
        index
            .volatile_ctes
            .retain(|_, owner| index.dependencies[*owner].is_correlated());
        Ok(index)
    }

    #[cfg_attr(feature = "recursive_protection", recursive::recursive)]
    fn visit(
        &mut self,
        plan: &LogicalPlan,
        incoming: InputEdge,
        scopes: &mut Vec<Scope>,
    ) -> Result<()> {
        let operator = OperatorId(self.operators.len());
        let cte_read = match plan {
            LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(read)) => {
                Some(read.id())
            }
            _ => None,
        };
        if let LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(cte)) = plan
            && let Some(scope) = scopes.last()
            && frontier::sharing::observable_cte(cte)?
        {
            self.volatile_ctes.insert(operator, scope.dependency);
        }
        self.operators.push(OperatorOccurrence {
            input: incoming,
            end: operator,
            cte_read,
            work_table_read: matches!(plan, LogicalPlan::TableScan(scan)
                if scan.source.cte_work_table_name().is_some()),
            volatile_join_evaluation: volatile_join_evaluation(plan)?,
        });
        self.visit_contents(plan, operator, scopes)?;
        self.operators[operator.0].end = OperatorId(self.operators.len());
        Ok(())
    }

    fn visit_contents(
        &mut self,
        plan: &LogicalPlan,
        operator: OperatorId,
        scopes: &mut Vec<Scope>,
    ) -> Result<()> {
        let mut root = 0;
        let mut visit_expr = |index: &mut Self, expr: &Expr, edge, inputs: Inputs<'_>| {
            let mut usage = ExpressionUse {
                root,
                context: ExprContext::root(plan),
                outer_projection: (scopes.is_empty()
                    && matches!(plan, LogicalPlan::Projection(_)))
                .then(|| consumer::ProjectionUse {
                    input_schema: Arc::clone(inputs.left),
                    whole_item: subquery(unalias(expr)).is_some(),
                }),
                ..Default::default()
            };
            root += 1;
            index.expression(
                expr,
                Evaluation { operator, edge },
                inputs,
                scopes,
                &mut usage,
            )
        };
        let children = plan.inputs();
        let local = Inputs::single(
            children
                .first()
                .map_or_else(|| plan.schema(), |child| child.schema()),
        );
        let join_inputs = match plan {
            LogicalPlan::Join(join) => {
                let left = Inputs::single(join.left.schema());
                let right = Inputs::single(join.right.schema());
                for (left_expr, right_expr) in &join.on {
                    visit_expr(self, left_expr, EvaluationEdge::Left, left)?;
                    visit_expr(self, right_expr, EvaluationEdge::Right, right)?;
                }
                if let Some(filter) = &join.filter {
                    visit_expr(
                        self,
                        filter,
                        EvaluationEdge::Pair,
                        Inputs {
                            left: left.left,
                            right: Some(right.left),
                        },
                    )?;
                }
                Some((&join.left, &join.right, Consumer::Apply(join.join_type)))
            }
            LogicalPlan::AsOfJoin(join) => {
                let left = Inputs::single(join.left.schema());
                let right = Inputs::single(join.right.schema());
                for (left_expr, right_expr) in &join.on {
                    visit_expr(self, left_expr, EvaluationEdge::Left, left)?;
                    visit_expr(self, right_expr, EvaluationEdge::Right, right)?;
                }
                for condition in std::iter::once(join.match_condition.as_ref())
                    .chain(join.bounds.iter())
                {
                    visit_expr(self, &condition.left, EvaluationEdge::Left, left)?;
                    visit_expr(self, &condition.right, EvaluationEdge::Right, right)?;
                }
                Some((&join.left, &join.right, Consumer::AsOf))
            }
            _ => {
                plan.apply_expressions(|expr| {
                    visit_expr(self, expr, EvaluationEdge::Input, local)?;
                    Ok(TreeNodeRecursion::Continue)
                })?;
                None
            }
        };
        if let Some((left, right, consumer)) = join_inputs
            && let Some(subquery) = lateral_subquery(right)
        {
            self.visit(left, InputEdge::Child(operator, 0), scopes)?;
            return self.dependent(
                subquery,
                consumer,
                ExpressionUse::default(),
                Evaluation {
                    operator,
                    edge: EvaluationEdge::Left,
                },
                Inputs::single(left.schema()),
                scopes,
            );
        }

        for (ordinal, child) in children.into_iter().enumerate() {
            let edge = match plan {
                LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(_)) => {
                    if ordinal == 0 {
                        InputEdge::CteBody(operator)
                    } else {
                        InputEdge::CteContinuation(operator)
                    }
                }
                _ => InputEdge::Child(operator, ordinal),
            };
            self.visit(child, edge, scopes)?;
        }
        Ok(())
    }

    #[cfg_attr(feature = "recursive_protection", recursive::recursive)]
    fn expression(
        &mut self,
        expr: &Expr,
        evaluation: Evaluation,
        inputs: Inputs<'_>,
        scopes: &mut Vec<Scope>,
        usage: &mut ExpressionUse,
    ) -> Result<()> {
        if let Some((subquery, consumer)) = Consumer::from_expr(expr)? {
            self.dependent(
                subquery,
                consumer,
                usage.clone(),
                evaluation,
                inputs,
                scopes,
            )?;
            // A subquery in the probe of IN or ANY shares its parent's
            // projection slot, but only the comparison spans the whole item.
            if let Some(projection) = &mut usage.outer_projection {
                projection.whole_item = false;
            }
        }
        if let Expr::OuterReferenceColumn(field, column) = expr {
            let annotated = self.sql_references.get(&Arc::as_ptr(field));
            match resolve(field, column, scopes, annotated) {
                Ok((dependency, binding)) => {
                    // Only the owner supplies a slot. Every intervening
                    // consumer must still carry the binding to its use.
                    for scope in scopes
                        .iter()
                        .rev()
                        .take_while(|s| s.dependency != dependency)
                    {
                        self.dependencies[scope.dependency].nested_capture = true;
                        self.dependencies[dependency].nested_capture = true;
                        self.shadowed_capture |=
                            scope.inputs().fields().any(|(_, (qualifier, candidate))| {
                                outer_name_matches(column, qualifier, candidate)
                            });
                    }
                    if field.data_type() == &DataType::Float64
                        && let Some(scope) = scopes.last()
                    {
                        self.float_captures.push((binding, scope.owner));
                    }
                    self.dependencies[dependency].accesses.push(Access {
                        at: evaluation,
                        binding,
                    });
                    self.references
                        .entry(evaluation.operator)
                        .or_default()
                        .insert((Arc::as_ptr(field), column.clone()), binding);
                }
                Err(error) => self.unresolved.push(error),
            }
        }
        let parent = usage.context;
        let context = parent.child_contexts(expr);
        let mut ordinal = 0;
        expr.apply_children(|child| {
            usage.path.push(ordinal);
            usage.context = context(ordinal);
            ordinal += 1;
            self.expression(child, evaluation, inputs, scopes, usage)?;
            usage.path.pop();
            usage.context = parent;
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(())
    }

    fn dependent(
        &mut self,
        subquery: &Subquery,
        consumer: Consumer,
        usage: ExpressionUse,
        owner: Evaluation,
        inputs: Inputs<'_>,
        scopes: &mut Vec<Scope>,
    ) -> Result<()> {
        let dependency = self.dependencies.len();
        self.dependencies.push(Dependency {
            owner,
            parent: scopes.last().map(|scope| scope.dependency),
            consumer,
            usage,
            right: Arc::clone(&subquery.subquery),
            accesses: Vec::new(),
            nested_capture: false,
        });
        scopes.push(Scope {
            owner,
            left: Arc::clone(inputs.left),
            right: inputs.right.map(Arc::clone),
            dependency,
        });
        let result =
            self.visit(&subquery.subquery, InputEdge::Dependent(dependency), scopes);
        scopes.pop();
        result
    }
}

fn volatile_join_evaluation(plan: &LogicalPlan) -> Result<bool> {
    if !matches!(
        plan,
        LogicalPlan::Projection(_) | LogicalPlan::Join(_) | LogicalPlan::AsOfJoin(_)
    ) {
        return Ok(false);
    }
    let mut observed = false;
    plan.apply_expressions(|expr| {
        observed = expr.exists(|node| {
            Ok(matches!(node, Expr::ScalarFunction(_)) && node.is_volatile_node())
        })?;
        Ok(if observed {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    })?;
    Ok(observed)
}

fn subquery(expr: &Expr) -> Option<&Subquery> {
    match expr {
        Expr::Exists(exists) => Some(&exists.subquery),
        Expr::ScalarSubquery(subquery) => Some(subquery),
        Expr::InSubquery(in_subquery) => Some(&in_subquery.subquery),
        Expr::SetComparison(comparison) => Some(&comparison.subquery),
        _ => None,
    }
}

fn has_aggregate(plan: &LogicalPlan) -> Result<bool> {
    plan.exists(|node| Ok(matches!(node, LogicalPlan::Aggregate(_))))
}

fn lateral_subquery(plan: &LogicalPlan) -> Option<&Subquery> {
    match plan {
        LogicalPlan::Subquery(subquery) => Some(subquery),
        LogicalPlan::SubqueryAlias(alias) => match alias.input.as_ref() {
            LogicalPlan::Subquery(subquery) => Some(subquery),
            _ => None,
        },
        _ => None,
    }
}

fn outer_name_matches(
    column: &Column,
    relation: Option<&TableReference>,
    field: &FieldRef,
) -> bool {
    field.name() == &column.name
        && column.relation.as_ref().is_none_or(|expected| {
            relation.is_some_and(|relation| expected.resolved_eq(relation))
        })
}

fn resolve(
    field: &FieldRef,
    column: &Column,
    scopes: &[Scope],
    annotated: Option<&SqlOuterReference>,
) -> Result<(usize, Binding)> {
    let matches_name =
        |relation, field: &FieldRef| outer_name_matches(column, relation, field);
    let ambiguous = || {
        schema_datafusion_err!(SchemaError::AmbiguousReference {
            field: Box::new(column.clone())
        })
    };
    let missing = || {
        datafusion_common::plan_datafusion_err!(
            "unresolved outer reference {}",
            column.quoted_flat_name()
        )
    };
    let select = |scope: &Scope, slot, candidate: &FieldRef| {
        if candidate.data_type() != field.data_type() {
            return datafusion_common::plan_err!(
                "outer reference {} does not match the type of its binding",
                column.quoted_flat_name()
            );
        }
        Ok((
            scope.dependency,
            Binding {
                owner: scope.owner,
                slot: BindingSlot::Value(slot),
            },
        ))
    };
    if let Some(reference) = annotated {
        // A wire reference can distinguish two instances of the same named
        // table even when both expose the same Arrow field pointer.
        if let Some(scope) = reference
            .levels_out
            .checked_sub(1)
            .and_then(|depth| scopes.iter().rev().nth(depth))
        {
            let mut fields =
                scope
                    .inputs()
                    .fields()
                    .filter(|(_, (relation, candidate))| {
                        matches_name(*relation, candidate)
                            && Arc::ptr_eq(candidate, &reference.source)
                    });
            if let Some((slot, (_, candidate))) = fields.next() {
                if fields.next().is_some() {
                    return Err(ambiguous());
                }
                return select(scope, slot, candidate);
            }
        }
        // SQL can merge inherited bindings into the same lateral query frame.
        // The source identifies its provider, and repeated scans with the same
        // qualified source follow the binder's nearest-frame shadowing rule.
        for scope in scopes.iter().rev() {
            let mut fields =
                scope
                    .inputs()
                    .fields()
                    .filter(|(_, (relation, candidate))| {
                        matches_name(*relation, candidate)
                            && Arc::ptr_eq(candidate, &reference.source)
                    });
            if let Some((slot, (_, candidate))) = fields.next() {
                if fields.next().is_some() {
                    return Err(ambiguous());
                }
                return select(scope, slot, candidate);
            }
        }

        let mut providers = scopes.iter().rev();
        let mut scope = providers
            .nth(reference.levels_out.checked_sub(1).ok_or_else(missing)?)
            .ok_or_else(missing)?;
        // SQL appends inherited columns after the local FROM columns in a
        // lateral frame. Coercion can rebuild the fields, so use the bound
        // position to recover the provider before checking the column name.
        let mut slot = reference.slot;
        while scope.owner.edge == EvaluationEdge::Left
            && slot >= scope.left.fields().len()
        {
            slot -= scope.left.fields().len();
            scope = providers.next().ok_or_else(missing)?;
        }
        let mut fields = scope
            .inputs()
            .fields()
            .filter(|(_, (relation, candidate))| matches_name(*relation, candidate));
        let (slot, (_, candidate)) = fields.next().ok_or_else(missing)?;
        if fields.next().is_some() {
            return Err(ambiguous());
        }
        return select(scope, slot, candidate);
    }

    let mut matches = scopes.iter().flat_map(|scope| {
        scope
            .inputs()
            .fields()
            .filter_map(move |(slot, (relation, candidate))| {
                matches_name(relation, candidate).then_some((scope, slot, candidate))
            })
    });
    let (scope, slot, candidate) = matches.next().ok_or_else(missing)?;
    let mut identity = Arc::ptr_eq(field, candidate).then_some((scope, slot, candidate));
    let mut unique_name = true;
    for (scope, slot, candidate) in matches {
        unique_name = false;
        if Arc::ptr_eq(field, candidate)
            && identity.replace((scope, slot, candidate)).is_some()
        {
            return Err(ambiguous());
        }
    }
    if unique_name {
        return select(scope, slot, candidate);
    }
    let (scope, slot, candidate) = identity.ok_or_else(ambiguous)?;
    select(scope, slot, candidate)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion_common::arrow::datatypes::{DataType, Metadata};
    use datafusion_expr::{
        EmptyRelation, Filter, LogicalPlanBuilder, MaterializedCteBuilder, Union, exists,
        lit,
    };

    fn schema(columns: &[(&str, &str)]) -> Result<DFSchemaRef> {
        let fields = columns
            .iter()
            .map(|&(qualifier, name)| {
                (
                    Some(TableReference::bare(qualifier)),
                    Arc::new(Field::new(name, DataType::Int32, false)),
                )
            })
            .collect();
        DFSchema::new_with_metadata(fields, Metadata::default()).map(Arc::new)
    }

    fn relation(schema: DFSchemaRef) -> Arc<LogicalPlan> {
        Arc::new(LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema,
        }))
    }

    #[test]
    fn shared_right_plan_preserves_repeated_reads_per_owner() -> Result<()> {
        let left = schema(&[("t", "k"), ("t", "payload")])?;
        // The fresh field reference models a decoded upstream plan.
        let right_field = Arc::new(left.field(0).as_ref().clone());
        let reference =
            Expr::OuterReferenceColumn(right_field, Column::from_qualified_name("t.k"));
        let rhs = Arc::new(LogicalPlan::Filter(Filter::try_new(
            reference.clone().eq(lit(1)).or(reference.eq(lit(2))),
            relation(Arc::new(DFSchema::empty())),
        )?));
        let first = LogicalPlan::Filter(Filter::try_new(
            exists(Arc::clone(&rhs)),
            relation(Arc::clone(&left)),
        )?);
        let second = LogicalPlan::Filter(Filter::try_new(
            exists(Arc::clone(&rhs)),
            relation(left),
        )?);
        let plan =
            LogicalPlan::Union(Union::try_new(vec![Arc::new(first), Arc::new(second)])?);

        let index = BindingIndex::build(&plan)?;
        assert!(index.unresolved.is_empty(), "{index:?}");
        assert_eq!(index.dependencies.len(), 2);
        let [first, second] = index.dependencies.as_slice() else {
            unreachable!()
        };
        assert!(Arc::ptr_eq(&first.right, &second.right));
        for (id, dependency) in [first, second].into_iter().enumerate() {
            assert!(matches!(
                dependency.consumer,
                Consumer::Exists { negated: false }
            ));
            let accesses = &dependency.accesses;
            assert_eq!(accesses.len(), 2);
            assert_eq!(accesses[0], accesses[1]);
            let access = &accesses[0];
            assert_eq!(
                access.binding,
                Binding {
                    owner: dependency.owner,
                    slot: BindingSlot::Value(0)
                }
            );
            let occurrence = &index.operators[access.at.operator.0];
            assert_eq!(occurrence.input, InputEdge::Dependent(id));
            assert!(access.at.operator < occurrence.end);
        }
        assert_ne!(first.owner, second.owner);
        Ok(())
    }

    #[test]
    fn raw_scope_needs_a_unique_provider() -> Result<()> {
        let outer = schema(&[("same", "k")])?;
        let inner = schema(&[("same", "k")])?;
        let first = Evaluation {
            operator: OperatorId(1),
            edge: EvaluationEdge::Input,
        };
        let second = Evaluation {
            operator: OperatorId(2),
            edge: EvaluationEdge::Input,
        };
        let scopes = [
            Scope {
                owner: first,
                left: Arc::clone(&outer),
                right: None,
                dependency: 0,
            },
            Scope {
                owner: second,
                left: Arc::clone(&inner),
                right: None,
                dependency: 1,
            },
        ];

        let name = Column::from_name("k");
        let raw = Arc::new(Field::new("k", DataType::Int32, false));
        let error = resolve(&raw, &name, &scopes, None).unwrap_err();
        assert!(
            matches!(error, DataFusionError::SchemaError(ref source, _) if matches!(source.as_ref(), SchemaError::AmbiguousReference { .. }))
        );
        assert_eq!(
            resolve(outer.field(0), &name, &scopes, None)?,
            (
                0,
                Binding {
                    owner: first,
                    slot: BindingSlot::Value(0)
                }
            )
        );

        let annotated = SqlOuterReference {
            reference: Arc::clone(&raw),
            source: Arc::clone(inner.field(0)),
            slot: 0,
            levels_out: 1,
        };
        assert_eq!(
            resolve(&raw, &name, &scopes, Some(&annotated))?,
            (
                1,
                Binding {
                    owner: second,
                    slot: BindingSlot::Value(0)
                }
            )
        );
        Ok(())
    }

    #[test]
    fn checked_output_preserves_order_and_representatives() -> Result<()> {
        let original = schema(&[("l", "k"), ("r", "k")])?;
        let rewritten = schema(&[("private", "binding"), ("r", "k"), ("l", "k")])?;
        let left = Binding {
            owner: Evaluation {
                operator: OperatorId(0),
                edge: EvaluationEdge::Input,
            },
            slot: BindingSlot::Value(0),
        };
        let right = Binding {
            slot: BindingSlot::Value(1),
            ..left
        };
        let representatives = BTreeMap::from([(left, 0), (right, 1)]);
        let output = OutputMap::checked(
            &original,
            &rewritten,
            vec![2, 1],
            representatives.clone(),
        )?;
        assert_eq!(output.visible, [2, 1]);
        assert_eq!(output.representatives, representatives);
        assert!(
            OutputMap::checked(&original, &rewritten, vec![1, 2], BTreeMap::new())
                .is_err()
        );

        let repeated = original.with_field_specific_qualified_schema(vec![
            Some(
                TableReference::bare("l")
            );
            2
        ])?;
        assert!(
            OutputMap::checked(&repeated, &rewritten, vec![2, 2], BTreeMap::new())
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn materialized_cte_reads_keep_their_edge_occurrences() -> Result<()> {
        let body = LogicalPlanBuilder::values(vec![vec![lit(1)]])?.build()?;
        let cte = MaterializedCteBuilder::new("shared", body);
        let read = Arc::new(LogicalPlan::from(cte.scan()));
        let twice = LogicalPlan::Union(Union::try_new(vec![Arc::clone(&read), read])?);
        let plan = LogicalPlan::from(cte.build(twice)?);
        let index = BindingIndex::build(&plan)?;
        assert_eq!(index.operators[1].input, InputEdge::CteBody(OperatorId(0)));
        assert_eq!(
            index.operators[2].input,
            InputEdge::CteContinuation(OperatorId(0))
        );
        assert_eq!(index.operators[3].input, InputEdge::Child(OperatorId(2), 0));
        assert_eq!(index.operators[4].input, InputEdge::Child(OperatorId(2), 1));
        assert!(index.operators[3].cte_read.is_some());
        assert_eq!(index.operators[3].cte_read, index.operators[4].cte_read);
        Ok(())
    }
}
