// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::cmp::Ordering;
use std::{fmt, sync::Arc};

use crate::datasource::source_as_provider;
use arrow::array::{Array, BooleanArray, RecordBatch};
use arrow::datatypes::{DataType, Field, FieldRef, Schema};
use datafusion_common::tree_node::{
    Transformed, TransformedResult, TreeNode, TreeNodeRecursion,
};
use datafusion_common::{
    Column, DFSchema, DFSchemaRef, Result, ScalarValue, Spans, internal_err, not_impl_err,
};
use datafusion_datasource::memory::MemorySourceConfig;
use datafusion_datasource::source::DataSourceExec;
use datafusion_execution::TaskContext;
use datafusion_expr::dependent_scalar::ScalarCapture;
use datafusion_expr::execution_props::ExecutionProps;
use datafusion_expr::expr::{BinaryExpr, SetQuantifier};
use datafusion_expr::logical_plan::{
    Extension, FetchType, SkipType, UserDefinedLogicalNodeCore,
};
use datafusion_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion_expr::{
    Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder, MaterializedCteBuilder,
    Operator, Subquery,
};
use datafusion_physical_expr::{
    EquivalenceProperties, Partitioning, PhysicalExpr, create_physical_expr,
};
use datafusion_physical_plan::execution_plan::{
    Boundedness, EmissionType, PlanProperties,
};
use datafusion_physical_plan::filter::FilterExec;
use datafusion_physical_plan::materialized_cte::{
    MaterializedCteBuffer, MaterializedCteExec, MaterializedCteScanExec,
};
use datafusion_physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion_physical_plan::scalar_subquery::{
    ScalarLookupExec, active_scalar_capture,
};
use datafusion_physical_plan::stream::RecordBatchStreamAdapter;
use datafusion_physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties,
    SendableRecordBatchStream, execute_stream,
};
use futures::TryStreamExt;
use parking_lot::Mutex;

type ScalarProducer = (Arc<dyn ExecutionPlan>, Arc<MaterializedCteBuffer>);

#[derive(Debug, Default)]
pub(super) struct ScalarSources {
    producers: Mutex<Vec<ScalarProducer>>,
}

impl ScalarSources {
    pub(super) fn should_share(node: &LogicalPlan) -> Result<bool> {
        // A sort can carry a pushed-down LIMIT.
        if !matches!(node, LogicalPlan::TableScan(_) | LogicalPlan::Limit(_))
            && node.fetch()?.is_none()
        {
            return Ok(false);
        }
        // A LIMIT above a captured predicate must run for each binding.
        // Below that predicate, replay the slice instead of draining its scan.
        let mut needs_replay = false;
        let dependent = node.exists(|input| {
            let per_call = input
                .expressions()
                .iter()
                .any(|expr| expr.is_volatile() || expr.contains_scalar_subquery());
            if let LogicalPlan::TableScan(scan) = input
                && !scan.source.is_bounded_memory_scan()
            {
                if per_call || scan.source.cte_work_table_name().is_some() {
                    return not_impl_err!(
                        "Cannot share binding-dependent scan {} across scalar calls",
                        scan.table_name
                    );
                }
                needs_replay = true;
            }
            Ok(per_call)
        })?;
        Ok(needs_replay && !dependent)
    }

    pub(super) fn share(
        &self,
        node: &LogicalPlan,
        plan: Arc<dyn ExecutionPlan>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // A custom provider can first report an unbounded stream here.
        // A single read can still stop as soon as it finds a match.
        if plan.boundedness().is_unbounded() {
            return Ok(plan);
        }
        let source =
            MaterializedCteBuilder::new("__datafusion_scalar_source", node.clone())
                .scan();
        let id = source.id().as_u64();
        let buffer = Arc::new(MaterializedCteBuffer::new(id, source.name()));
        let read = MaterializedCteScanExec::new(
            id,
            source.name(),
            plan.schema(),
            plan.output_partitioning().partition_count(),
        );
        self.producers.lock().push((plan, buffer));
        Ok(Arc::new(read))
    }

    pub(super) fn attach(self, owner: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        self.producers
            .into_inner()
            .into_iter()
            .fold(owner, |plan, (input, buffer)| {
                Arc::new(MaterializedCteExec::new(input, plan, buffer))
            })
    }
}

fn strip_aliases(mut plan: &LogicalPlan) -> &LogicalPlan {
    while let LogicalPlan::SubqueryAlias(alias) = plan {
        plan = &alias.input;
    }
    plan
}

/// Attaches a lookup only to an independent native snapshot with one exact
/// equality. The optimizer has already proved that all expressions are total.
pub(super) fn plan_scalar_lookup(
    body: &LogicalPlan,
    fallback: Arc<dyn ExecutionPlan>,
    props: &ExecutionProps,
) -> Result<Arc<dyn ExecutionPlan>> {
    let LogicalPlan::Projection(projection) = strip_aliases(body) else {
        return Ok(fallback);
    };
    let [payload] = projection.expr.as_slice() else {
        return Ok(fallback);
    };
    let mut rows = strip_aliases(&projection.input);
    while let LogicalPlan::Projection(empty) = rows
        && empty.expr.is_empty()
    {
        rows = strip_aliases(&empty.input);
    }
    let (input, presence) = match rows {
        LogicalPlan::Limit(limit)
            if matches!(payload.as_literal(), Some(ScalarValue::Boolean(Some(true))))
                && matches!(limit.get_skip_type()?, SkipType::Literal(0))
                && matches!(limit.get_fetch_type()?, FetchType::Literal(Some(1))) =>
        {
            (limit.input.as_ref(), true)
        }
        _ => (projection.input.as_ref(), false),
    };
    let LogicalPlan::Filter(filter) = input else {
        return Ok(fallback);
    };
    let Expr::BinaryExpr(BinaryExpr {
        left,
        op: Operator::Eq,
        right,
    }) = &filter.predicate
    else {
        return Ok(fallback);
    };
    let (key, probe, field) = if let Some((probe, field)) = lookup_probe(left)? {
        (right, probe, field)
    } else if let Some((probe, field)) = lookup_probe(right)? {
        (left, probe, field)
    } else {
        return Ok(fallback);
    };
    if key.contains_scalar_subquery() || payload.contains_scalar_subquery() {
        return Ok(fallback);
    }

    match strip_aliases(&filter.input) {
        LogicalPlan::Values(_) => {}
        LogicalPlan::TableScan(scan)
            if scan.filters.is_empty()
                && scan.fetch.is_none()
                && scan.skip.is_none()
                && source_as_provider(&scan.source).is_ok_and(|provider| {
                    provider.is::<datafusion_catalog::MemTable>()
                }) => {}
        _ => return Ok(fallback),
    }

    // Reuse the scan planned for the bound template. Planning a second scan of
    // a MemTable could observe writes made after the first scan took its snapshot.
    let schema = filter.input.schema();
    let mut snapshots = Vec::new();
    fallback.apply(|node| {
        if node
            .downcast_ref::<DataSourceExec>()
            .is_some_and(|scan| scan.data_source().is::<MemorySourceConfig>())
        {
            snapshots.push(Arc::clone(node));
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    let [snapshot] = snapshots.as_slice() else {
        return Ok(fallback);
    };
    if snapshot.schema().fields() != schema.as_arrow().fields() {
        return Ok(fallback);
    }
    let bindings = Arc::new(DFSchema::from_unqualified_fields(
        vec![field].into(),
        arrow::datatypes::Metadata::default(),
    )?);
    let context = PhysicalPlanningContext::default();
    let probe = create_physical_expr(&probe, &bindings, props, &context)?;
    let key = create_physical_expr(key, schema, props, &context)?;
    let key_type = key.data_type(&snapshot.schema())?;
    if key_type != probe.data_type(bindings.as_arrow())?
        || !(key_type.is_integer()
            || key_type.is_string()
            || matches!(
                key_type,
                DataType::Boolean
                    | DataType::Date32
                    | DataType::Date64
                    | DataType::Decimal128(20, 0)
            ))
    {
        return Ok(fallback);
    }
    let mut columns = vec![ProjectionExpr::new(key, "__scalar_lookup_key")];
    if !presence {
        let payload = create_physical_expr(payload, schema, props, &context)?;
        columns.push(ProjectionExpr::new(payload, "__scalar_lookup_value"));
    }
    let build = ProjectionExec::try_new(columns, Arc::clone(snapshot))?;
    if !presence
        && build.schema().field(1).data_type() != fallback.schema().field(0).data_type()
    {
        return Ok(fallback);
    }
    Ok(Arc::new(ScalarLookupExec::new(
        fallback,
        Arc::new(build),
        probe,
        Arc::clone(bindings.inner()),
    )))
}

fn lookup_probe(expr: &Expr) -> Result<Option<(Expr, FieldRef)>> {
    // An inner column can have the same name as the captured outer column.
    if expr.any_column_refs() || !expr.contains_scalar_subquery() {
        return Ok(None);
    }
    let mut binding = None;
    let probe = expr
        .clone()
        .transform_up(|expr| {
            if let Expr::ScalarSubquery(scalar) = &expr
                && let LogicalPlan::Extension(extension) = strip_aliases(&scalar.subquery)
                && let Some(capture) =
                    extension.node.as_any().downcast_ref::<ScalarCapture>()
                && capture.slot() == Some(0)
            {
                let field = scalar.subquery.schema().field(0);
                if binding.as_ref().is_some_and(|other| other != field) {
                    return Ok(Transformed::no(expr));
                }
                binding = Some(Arc::clone(field));
                return Ok(Transformed::yes(Expr::Column(Column::from_name(
                    field.name(),
                ))));
            }
            Ok(Transformed::no(expr))
        })?
        .data;
    if probe.contains_scalar_subquery() {
        return Ok(None);
    }
    Ok(binding.map(|field| (probe, field)))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Hash)]
enum PrefixTest {
    Exists { negated: bool },
    Comparison { decisive: bool, negated: bool },
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct PrefixSubquery {
    input: Arc<LogicalPlan>,
    test: PrefixTest,
    schema: DFSchemaRef,
}

impl PartialOrd for PrefixSubquery {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        self.test
            .partial_cmp(&other.test)
            .filter(|order| *order != Ordering::Equal)
            .or_else(|| self.input.partial_cmp(&other.input))
            .filter(|order| *order != Ordering::Equal || self == other)
    }
}

impl UserDefinedLogicalNodeCore for PrefixSubquery {
    fn name(&self) -> &'static str {
        "PrefixSubquery"
    }
    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }
    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }
    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "PrefixSubquery: {:?}", self.test)
    }

    fn with_exprs_and_inputs(
        &self,
        exprs: Vec<Expr>,
        mut inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        if !exprs.is_empty() || inputs.len() != 1 {
            return internal_err!("PrefixSubquery expects one input and no expressions");
        }
        Ok(Self {
            input: Arc::new(inputs.remove(0)),
            ..self.clone()
        })
    }

    fn necessary_children_exprs(&self, _: &[usize]) -> Option<Vec<Vec<usize>>> {
        Some(vec![match self.test {
            PrefixTest::Exists { .. } => vec![],
            PrefixTest::Comparison { .. } => vec![0],
        }])
    }
}

#[derive(Debug)]
pub(super) struct PrefixSubqueryExec {
    input: Arc<dyn ExecutionPlan>,
    test: PrefixTest,
    properties: Arc<PlanProperties>,
}

impl PrefixSubqueryExec {
    pub(super) fn try_new(
        logical: &PrefixSubquery,
        input: Arc<dyn ExecutionPlan>,
    ) -> Result<Self> {
        // A buffering filter would withhold the witness on a quiet live source.
        let input = input
            .transform_up(|node| {
                if let Some(filter) = node.downcast_ref::<FilterExec>() {
                    Ok(Transformed::yes(Arc::new(filter.with_batch_size(1)?)))
                } else {
                    Ok(Transformed::no(node))
                }
            })
            .data()?;
        Ok(Self {
            input,
            test: logical.test,
            properties: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(Arc::new(logical.schema.as_arrow().clone())),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )),
        })
    }
}

impl DisplayAs for PrefixSubqueryExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "PrefixSubqueryExec: {:?}", self.test)
    }
}

impl ExecutionPlan for PrefixSubqueryExec {
    fn name(&self) -> &'static str {
        "PrefixSubqueryExec"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self {
            input: children.remove(0),
            test: self.test,
            properties: Arc::clone(&self.properties),
        }))
    }

    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return internal_err!("PrefixSubqueryExec has one output partition");
        }
        let mut input = execute_stream(Arc::clone(&self.input), context)?;
        let test = self.test;
        let schema = self.schema();
        let output_schema = Arc::clone(&schema);
        let stream = futures::stream::once(async move {
            let value = match test {
                PrefixTest::Exists { negated } => {
                    let mut found = false;
                    while let Some(batch) = input.try_next().await? {
                        tokio::task::consume_budget().await;
                        if batch.num_rows() != 0 {
                            found = true;
                            break;
                        }
                    }
                    Some(found ^ negated)
                }
                PrefixTest::Comparison { decisive, negated } => {
                    let mut answer = Some(!decisive ^ negated);
                    while let Some(batch) = input.try_next().await? {
                        tokio::task::consume_budget().await;
                        let comparisons = batch
                            .column(0)
                            .as_any()
                            .downcast_ref::<BooleanArray>()
                            .expect("prefix comparison is boolean");
                        if (decisive && comparisons.has_true())
                            || (!decisive && comparisons.has_false())
                        {
                            answer = Some(decisive ^ negated);
                            break;
                        }
                        if comparisons.null_count() != 0 {
                            answer = None;
                        }
                    }
                    answer
                }
            };
            drop(input);
            Ok(RecordBatch::try_new(
                output_schema,
                vec![Arc::new(BooleanArray::from(vec![value]))],
            )?)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}

fn captured_probe(expr: &Expr) -> bool {
    matches!(expr, Expr::ScalarSubquery(scalar)
        if matches!(scalar.subquery.as_ref(), LogicalPlan::Extension(extension)
            if extension.node.as_any().is::<ScalarCapture>()))
}

fn prefix_comparisons(
    probe: &Expr,
    op: Operator,
    input: &Arc<LogicalPlan>,
) -> Result<Arc<LogicalPlan>> {
    let right = Expr::Column(input.schema().columns()[0].clone());
    let value = Expr::BinaryExpr(BinaryExpr::new(
        Box::new(probe.clone()),
        op,
        Box::new(right),
    ))
    .alias("__prefix_value");
    Ok(Arc::new(
        LogicalPlanBuilder::from(Arc::clone(input))
            .project(vec![value])?
            .build()?,
    ))
}

pub(crate) fn lower_live_prefixes(plan: LogicalPlan) -> Result<LogicalPlan> {
    plan.transform_up_with_subqueries(|plan| {
        plan.map_expressions(|expr| {
            expr.transform_up(|expr| {
                let (input, test) = match &expr {
                    Expr::Exists(exists)
                        if exists.subquery.outer_ref_columns.is_empty()
                            && has_declared_unbounded_stream(
                                &exists.subquery.subquery,
                            )? =>
                    {
                        let input = Arc::clone(&exists.subquery.subquery);
                        (
                            input,
                            PrefixTest::Exists {
                                negated: exists.negated,
                            },
                        )
                    }
                    Expr::SetComparison(comparison)
                        if comparison.subquery.outer_ref_columns.is_empty()
                            && (matches!(
                                comparison.expr.as_ref(),
                                Expr::Literal(..)
                            ) || captured_probe(&comparison.expr))
                            && has_declared_unbounded_stream(
                                &comparison.subquery.subquery,
                            )? =>
                    {
                        (
                            prefix_comparisons(
                                &comparison.expr,
                                comparison.op,
                                &comparison.subquery.subquery,
                            )?,
                            PrefixTest::Comparison {
                                decisive: comparison.quantifier == SetQuantifier::Any,
                                negated: false,
                            },
                        )
                    }
                    Expr::InSubquery(membership)
                        if membership.subquery.outer_ref_columns.is_empty()
                            && captured_probe(&membership.expr)
                            && has_declared_unbounded_stream(
                                &membership.subquery.subquery,
                            )? =>
                    {
                        (
                            prefix_comparisons(
                                &membership.expr,
                                Operator::Eq,
                                &membership.subquery.subquery,
                            )?,
                            PrefixTest::Comparison {
                                decisive: true,
                                negated: membership.negated,
                            },
                        )
                    }
                    _ => return Ok(Transformed::no(expr)),
                };
                let name = expr.schema_name().to_string();
                let schema =
                    Arc::new(DFSchema::try_from(Schema::new(vec![Field::new(
                        name,
                        DataType::Boolean,
                        expr.nullable(&DFSchema::empty())?,
                    )]))?);
                let node = Arc::new(PrefixSubquery {
                    input,
                    test,
                    schema,
                });
                let scalar = Subquery {
                    subquery: Arc::new(LogicalPlan::Extension(Extension { node })),
                    outer_ref_columns: vec![],
                    spans: Spans::new(),
                }
                .with_scalar_occurrence()?;
                Ok(Transformed::yes(Expr::ScalarSubquery(scalar)))
            })
        })
    })
    .data()
}

fn has_declared_unbounded_stream(plan: &LogicalPlan) -> Result<bool> {
    plan.exists(|node| {
        Ok(matches!(node, LogicalPlan::TableScan(scan)
        if scan.source.declares_unbounded_stream()))
    })
}

#[derive(Debug)]
pub(super) struct ScalarCaptureExec {
    slot: usize,
    properties: Arc<PlanProperties>,
}

impl ScalarCaptureExec {
    pub(super) fn new(slot: usize, logical: &ScalarCapture) -> Self {
        Self {
            slot,
            properties: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(Arc::new(logical.schema().as_arrow().clone())),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )),
        }
    }
}

impl DisplayAs for ScalarCaptureExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ScalarCaptureExec: slot={}", self.slot)
    }
}

impl ExecutionPlan for ScalarCaptureExec {
    fn name(&self) -> &'static str {
        "ScalarCaptureExec"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return internal_err!("ScalarCaptureExec is a leaf");
        }
        Ok(self)
    }

    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return internal_err!("ScalarCaptureExec has one output partition");
        }
        let value = active_scalar_capture(&context, self.slot)?.to_array()?;
        let schema = self.schema();
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![value])?;
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            schema,
            futures::stream::iter([Ok(batch)]),
        )))
    }
}
