// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Execution plan for uncorrelated scalar subqueries.
//!
//! [`ScalarSubqueryExec`] wraps a main input plan and a set of subquery plans.
//! At execution time, it runs each subquery exactly once, extracts the scalar
//! result, and populates a shared [`ScalarSubqueryResults`] container that
//! [`ScalarSubqueryExpr`] instances hold directly and read from by index.
//!
//! [`ScalarSubqueryExpr`]: datafusion_physical_expr::scalar_subquery::ScalarSubqueryExpr

use std::fmt;
use std::sync::Arc;

use datafusion_common::HashSet;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{Result, ScalarValue, Statistics, exec_err, internal_err};
use datafusion_execution::TaskContext;
use datafusion_expr::physical_planning_context::{ScalarSubqueryResults, SubqueryIndex};
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::scalar_subquery::ScalarSubqueryExpr;

mod demand;
mod lookup;
#[cfg(not(feature = "proto"))]
use demand::ScalarDemandExec;
#[cfg(feature = "proto")]
#[doc(hidden)]
pub use demand::ScalarDemandExec;
use demand::{DemandCache, with_scope};
pub use demand::{active_scalar_capture, schedule_scalar_demands};
pub use lookup::ScalarLookupExec;

use crate::execution_plan::{CardinalityEffect, ExecutionPlan, PlanProperties};
use crate::statistics::{ChildStats, StatisticsArgs};
use crate::stream::RecordBatchStreamAdapter;
use crate::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ReplaceChildrenOptions,
    SendableRecordBatchStream,
};

use futures::StreamExt;
use futures::TryStreamExt;

/// Links a scalar subquery's execution plan to its index in the shared results
/// container. The [`ScalarSubqueryExec`] that owns these links populates
/// `results[index]` at execution time, and [`ScalarSubqueryExpr`] instances
/// with the same index read from it.
///
/// [`ScalarSubqueryExpr`]: datafusion_physical_expr::scalar_subquery::ScalarSubqueryExpr
#[derive(Debug, Clone)]
pub struct ScalarSubqueryLink {
    /// The physical plan for the subquery.
    pub plan: Arc<dyn ExecutionPlan>,
    /// Index into the shared results container.
    pub index: SubqueryIndex,
}

/// Manages execution of uncorrelated scalar subqueries for a single plan
/// level.
///
/// From a query-results perspective, this node is a pass-through: it yields
/// the same batches as its main input and exists only to populate scalar
/// subquery results as a side effect before those batches are produced.
///
/// The first child node is the **main input plan**, whose batches are passed
/// through unchanged. The remaining children are **subquery plans**, each of
/// which must produce exactly zero or one row. Before any batches from the main
/// input are yielded, all subquery plans are executed and their scalar results
/// are stored in a shared [`ScalarSubqueryResults`] container owned by this
/// node. [`ScalarSubqueryExpr`] nodes embedded in the main input's expressions
/// hold the same container and read from it by index.
///
/// In plans with an asynchronous demand edge, only subqueries referenced
/// outside such an edge run at startup. The edge requests its other scalars
/// using the rows that reach the relevant expression.
///
/// [`ScalarSubqueryExpr`]: datafusion_physical_expr::scalar_subquery::ScalarSubqueryExpr
#[derive(Debug)]
pub struct ScalarSubqueryExec {
    /// The main input plan whose output is passed through.
    input: Arc<dyn ExecutionPlan>,
    /// Subquery plans and their result indexes.
    subqueries: Arc<[ScalarSubqueryLink]>,
    /// Shared execution-local cache of scalar work and results.
    subquery_cache: Arc<DemandCache>,
    /// Shared results container; the corresponding `ScalarSubqueryExpr`
    /// nodes in the input plan hold the same underlying container.
    results: ScalarSubqueryResults,
    /// Cached plan properties (copied from input).
    cache: Arc<PlanProperties>,
    eager: Option<HashSet<SubqueryIndex>>,
}

impl ScalarSubqueryExec {
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        subqueries: Vec<ScalarSubqueryLink>,
        results: ScalarSubqueryResults,
    ) -> Self {
        let cache = Arc::clone(input.properties());
        let subquery_cache = Arc::new(DemandCache::new(subqueries.len()));
        Self {
            input,
            subqueries: subqueries.into(),
            subquery_cache,
            results,
            cache,
            eager: None,
        }
    }

    /// Creates the execution scope for async demand, retaining native evaluation
    /// for links also referenced outside an async expression boundary.
    ///
    /// # Public Only for Internal Use:
    ///
    /// This is not a public API and is for internal use only; see [API policy] for details.
    ///
    /// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
    #[doc(hidden)]
    pub fn with_demand(mut self) -> Result<Self> {
        let mut eager = HashSet::new();
        let mut has_demand = false;
        self.input.apply(|plan| {
            let deferred = plan.is::<ScalarDemandExec>();
            plan.apply_expressions(&mut |expr| {
                expr.apply(|expr| {
                    if let Some(scalar) = expr.downcast_ref::<ScalarSubqueryExpr>()
                        && scalar.results() == &self.results
                    {
                        if scalar.index().as_usize() >= self.subqueries.len() {
                            return internal_err!(
                                "scalar subquery index {} is out of bounds",
                                scalar.index().as_usize()
                            );
                        }
                        if deferred {
                            has_demand = true;
                        } else {
                            eager.insert(scalar.index());
                        }
                    }
                    Ok(TreeNodeRecursion::Continue)
                })
            })?;
            Ok(TreeNodeRecursion::Continue)
        })?;
        if has_demand {
            self.eager = Some(eager);
        }
        Ok(self)
    }

    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }

    pub fn subqueries(&self) -> &[ScalarSubqueryLink] {
        &self.subqueries
    }

    pub fn results(&self) -> &ScalarSubqueryResults {
        &self.results
    }

    /// Returns a per-child bool vec that is `true` for the main input
    /// (child 0) and `false` for every subquery child.
    fn true_for_input_only(&self) -> Vec<bool> {
        std::iter::once(true)
            .chain(std::iter::repeat_n(false, self.subqueries.len()))
            .collect()
    }
}

impl DisplayAs for ScalarSubqueryExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(
                    f,
                    "ScalarSubqueryExec: subqueries={}",
                    self.subqueries.len()
                )
            }
            DisplayFormatType::TreeRender => {
                write!(f, "")
            }
        }
    }
}

impl ExecutionPlan for ScalarSubqueryExec {
    fn name(&self) -> &'static str {
        "ScalarSubqueryExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        let mut children = vec![&self.input];
        for sq in self.subqueries.iter() {
            children.push(&sq.plan);
        }
        children
    }

    fn replace_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
        _: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // First child is the main input, the rest are subquery plans.
        let input = children.remove(0);
        let subqueries = self
            .subqueries
            .iter()
            .zip(children)
            .map(|(sq, new_plan)| ScalarSubqueryLink {
                plan: new_plan,
                index: sq.index,
            })
            .collect();
        let exec = ScalarSubqueryExec::new(input, subqueries, self.results.clone());
        if self.eager.is_some() {
            Ok(Arc::new(exec.with_demand()?))
        } else {
            Ok(Arc::new(exec))
        }
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }

    fn reset_state(self: Arc<Self>) -> Result<Arc<dyn ExecutionPlan>> {
        self.results.clear();
        Ok(Arc::new(ScalarSubqueryExec {
            input: Arc::clone(&self.input),
            subqueries: Arc::clone(&self.subqueries),
            subquery_cache: Arc::new(DemandCache::new(self.subqueries.len())),
            results: self.results.clone(),
            cache: Arc::clone(&self.cache),
            eager: self.eager.clone(),
        }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let results = self.results.clone();
        let subquery_cache = Arc::clone(&self.subquery_cache);
        let mut eager = self.subqueries.to_vec();
        let context = if let Some(indices) = &self.eager {
            eager.retain(|link| indices.contains(&link.index));
            with_scope(
                &context,
                results.clone(),
                &self.subqueries,
                Arc::clone(&subquery_cache),
            )
        } else {
            context
        };

        let input = Arc::clone(&self.input);
        let mut stream: SendableRecordBatchStream = if eager.is_empty() {
            input.execute(partition, context)?
        } else {
            Box::pin(RecordBatchStreamAdapter::new(
                self.schema(),
                futures::stream::once(async move {
                    let futures = eager.iter().map(|link| {
                        subquery_cache.get(
                            link,
                            Arc::clone(&context),
                            Some(results.clone()),
                        )
                    });
                    futures::future::try_join_all(futures).await?;
                    input.execute(partition, context)
                })
                .try_flatten(),
            ))
        };
        if self.eager.is_none() {
            return Ok(stream);
        }
        // A pending CTE read holds its task context. Owning the links here
        // keeps the context from retaining the CTE after cancellation.
        let links = Arc::clone(&self.subqueries);
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            futures::stream::poll_fn(move |cx| {
                let _keep_alive = &links;
                stream.as_mut().poll_next(cx)
            }),
        )))
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        // Only the main input (first child); subquery children don't contribute
        // to ordering.
        self.true_for_input_only()
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        // ScalarSubqueryExec is a pass-through coordinator: it does not
        // benefit from repartitioning any child directly below it.
        vec![false; self.subqueries.len() + 1]
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        // Only `self.input` (child 0) is used; the subqueries are skipped.
        let mut requests = vec![ChildStats::Skip; 1 + self.subqueries.len()];
        requests[0] = ChildStats::At(partition);
        requests
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        Ok(Arc::clone(&input_stats[0]))
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        CardinalityEffect::Equal
    }

    #[cfg(feature = "proto")]
    fn try_to_proto(
        &self,
        ctx: &crate::proto::ExecutionPlanEncodeCtx<'_>,
    ) -> Result<Option<datafusion_proto_models::protobuf::PhysicalPlanNode>> {
        use datafusion_proto_models::protobuf;

        // Destructure exhaustively (no `..`) so that adding a field to
        // `ScalarSubqueryExec` is a compile error here until it is either
        // serialized or explicitly documented as not needing to be.
        let Self {
            input,
            subqueries,
            // Derived from the scalar references in the input on decode.
            eager: _,
            // Execution-time cache, rebuilt empty on decode.
            subquery_cache: _,
            // Runtime results container, rebuilt (empty) on decode and shared
            // with the input's `ScalarSubqueryExpr` nodes.
            results: _,
            // Copied from the input's properties, recomputed on decode.
            cache: _,
        } = self;
        let input = ctx.encode_child(input)?;
        // Subquery indices are positional and recovered during decoding.
        let subqueries = ctx.encode_children(subqueries.iter().map(
            |ScalarSubqueryLink {
                 plan,
                 // Positional: recovered from the element's position on decode.
                 index: _,
             }| plan,
        ))?;
        Ok(Some(protobuf::PhysicalPlanNode {
            physical_plan_type: Some(
                protobuf::physical_plan_node::PhysicalPlanType::ScalarSubquery(Box::new(
                    protobuf::ScalarSubqueryExecNode {
                        input: Some(Box::new(input)),
                        subqueries,
                    },
                )),
            ),
        }))
    }
}

#[cfg(feature = "proto")]
impl ScalarSubqueryExec {
    /// Reconstruct a [`ScalarSubqueryExec`] from its protobuf representation.
    pub fn try_from_proto(
        node: &datafusion_proto_models::protobuf::PhysicalPlanNode,
        ctx: &crate::proto::ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        use datafusion_proto_models::protobuf;

        let scalar_subquery = crate::expect_plan_variant!(
            node,
            protobuf::physical_plan_node::PhysicalPlanType::ScalarSubquery,
            "ScalarSubqueryExec",
        );
        // Destructure exhaustively so that a new field on
        // `ScalarSubqueryExecNode` is a compile error here rather than a
        // silently dropped field.
        let protobuf::ScalarSubqueryExecNode { input, subqueries } = &**scalar_subquery;
        let results = ScalarSubqueryResults::new(subqueries.len());
        let input_node = input.as_deref().ok_or_else(|| {
            datafusion_common::internal_datafusion_err!(
                "ScalarSubqueryExec is missing required field 'input'"
            )
        })?;
        // The input's ScalarSubqueryExpr nodes must share this results container.
        let input =
            ctx.decode_child_with_scalar_subquery_results(input_node, results.clone())?;
        let subqueries = subqueries
            .iter()
            .enumerate()
            .map(|(index, plan)| {
                Ok(ScalarSubqueryLink {
                    plan: ctx.decode_child(plan)?,
                    index: SubqueryIndex::new(index),
                })
            })
            .collect::<Result<Vec<_>>>()?;

        let has_demand = input.exists(|plan| Ok(plan.is::<ScalarDemandExec>()))?;
        let exec = Self::new(input, subqueries, results);
        Ok(Arc::new(if has_demand {
            exec.with_demand()?
        } else {
            exec
        }))
    }
}

/// Execute a single subquery plan and extract the scalar value.
/// Returns NULL for 0 rows, the scalar value for exactly 1 row,
/// or an error for >1 rows.
async fn execute_scalar_subquery(
    plan: Arc<dyn ExecutionPlan>,
    context: Arc<TaskContext>,
) -> Result<ScalarValue> {
    let schema = plan.schema();
    if schema.fields().len() != 1 {
        // Should be enforced by the physical planner.
        return internal_err!(
            "Scalar subquery must return exactly one column, got {}",
            schema.fields().len()
        );
    }

    let mut stream = crate::execute_stream(plan, context)?;
    let mut result: Option<ScalarValue> = None;

    while let Some(batch) = stream.next().await.transpose()? {
        if batch.num_rows() == 0 {
            continue;
        }
        if result.is_some() || batch.num_rows() > 1 {
            return exec_err!("Scalar subquery returned more than one row");
        }
        result = Some(ScalarValue::try_from_array(batch.column(0), 0)?);
    }

    // 0 rows → typed NULL per SQL semantics
    match result {
        Some(v) => Ok(v),
        None => ScalarValue::try_from(schema.field(0).data_type()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test::{self, TestMemoryExec};
    use crate::{
        execution_plan::reset_plan_states,
        projection::{ProjectionExec, ProjectionExpr},
    };

    use std::sync::atomic::{AtomicUsize, Ordering};

    use crate::test::exec::ErrorExec;
    use arrow::array::{Int32Array, Int64Array};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use datafusion_physical_expr::scalar_subquery::ScalarSubqueryExpr;
    use futures::StreamExt;
    use tokio::sync::Notify;

    enum ExpectedSubqueryResult {
        Value(ScalarValue),
        Error(&'static str),
    }

    #[derive(Debug)]
    struct CountingExec {
        inner: Arc<dyn ExecutionPlan>,
        execute_calls: Arc<AtomicUsize>,
        gate: Option<Arc<Notify>>,
    }

    impl CountingExec {
        fn new(inner: Arc<dyn ExecutionPlan>, execute_calls: Arc<AtomicUsize>) -> Self {
            Self {
                inner,
                execute_calls,
                gate: None,
            }
        }

        fn gated(mut self, gate: Arc<Notify>) -> Self {
            self.gate = Some(gate);
            self
        }
    }

    impl DisplayAs for CountingExec {
        fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
            match t {
                DisplayFormatType::Default | DisplayFormatType::Verbose => {
                    write!(f, "CountingExec")
                }
                DisplayFormatType::TreeRender => write!(f, ""),
            }
        }
    }

    impl ExecutionPlan for CountingExec {
        fn name(&self) -> &'static str {
            "CountingExec"
        }

        fn properties(&self) -> &Arc<PlanProperties> {
            self.inner.properties()
        }

        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![&self.inner]
        }

        fn replace_children(
            self: Arc<Self>,
            mut children: Vec<Arc<dyn ExecutionPlan>>,
            _: ReplaceChildrenOptions,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            Ok(Arc::new(Self {
                inner: children.remove(0),
                execute_calls: Arc::clone(&self.execute_calls),
                gate: self.gate.clone(),
            }))
        }

        fn apply_expressions(
            &self,
            _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
        ) -> Result<TreeNodeRecursion> {
            Ok(TreeNodeRecursion::Continue)
        }

        fn with_new_children(
            self: Arc<Self>,
            children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            self.replace_children(
                children,
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )
        }

        fn execute(
            &self,
            partition: usize,
            context: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            self.execute_calls.fetch_add(1, Ordering::SeqCst);
            let stream = self.inner.execute(partition, context)?;
            let Some(gate) = &self.gate else {
                return Ok(stream);
            };
            let gate = Arc::clone(gate);
            let schema = stream.schema();
            let delayed = futures::stream::once(async move {
                gate.notified().await;
                stream
            })
            .flatten();
            Ok(Box::pin(RecordBatchStreamAdapter::new(schema, delayed)))
        }
    }

    fn make_subquery_plan(batches: Vec<RecordBatch>) -> Arc<dyn ExecutionPlan> {
        let schema = batches[0].schema();
        TestMemoryExec::try_new_exec(&[batches], schema, None).unwrap()
    }

    fn int32_batch(values: Vec<i32>) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(values))]).unwrap()
    }

    fn empty_int64_batch() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]));
        RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![] as Vec<i64>))])
            .unwrap()
    }

    fn placeholder_input() -> Arc<dyn ExecutionPlan> {
        Arc::new(crate::placeholder_row::PlaceholderRowExec::new(
            test::aggr_test_schema(),
        ))
    }

    fn single_subquery_exec(
        input: Arc<dyn ExecutionPlan>,
        subquery_plan: Arc<dyn ExecutionPlan>,
        results: ScalarSubqueryResults,
    ) -> ScalarSubqueryExec {
        ScalarSubqueryExec::new(
            input,
            vec![ScalarSubqueryLink {
                plan: subquery_plan,
                index: SubqueryIndex::new(0),
            }],
            results,
        )
    }

    fn scalar_subquery_projection_input(
        results: ScalarSubqueryResults,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(ProjectionExec::try_new(
            vec![ProjectionExpr {
                expr: Arc::new(ScalarSubqueryExpr::new(
                    DataType::Int32,
                    false,
                    SubqueryIndex::new(0),
                    results,
                )),
                alias: "sq".to_string(),
            }],
            placeholder_input(),
        )?))
    }

    fn extract_single_int32_value(batches: &[RecordBatch]) -> i32 {
        assert_eq!(batches.len(), 1);
        let values = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(values.len(), 1);
        values.value(0)
    }

    #[tokio::test]
    async fn test_execute_scalar_subquery_row_count_semantics() -> Result<()> {
        for (name, plan, expected) in [
            (
                "single_row",
                make_subquery_plan(vec![int32_batch(vec![42])]),
                ExpectedSubqueryResult::Value(ScalarValue::Int32(Some(42))),
            ),
            (
                "zero_rows",
                make_subquery_plan(vec![empty_int64_batch()]),
                ExpectedSubqueryResult::Value(ScalarValue::Int64(None)),
            ),
            (
                "multiple_rows",
                make_subquery_plan(vec![int32_batch(vec![1, 2, 3])]),
                ExpectedSubqueryResult::Error("more than one row"),
            ),
        ] {
            let actual =
                execute_scalar_subquery(plan, Arc::new(TaskContext::default())).await;
            match expected {
                ExpectedSubqueryResult::Value(expected) => {
                    assert_eq!(actual?, expected, "{name}");
                }
                ExpectedSubqueryResult::Error(expected) => {
                    let err = actual.expect_err(name);
                    assert!(
                        err.to_string().contains(expected),
                        "{name}: expected error containing '{expected}', got {err}"
                    );
                }
            }
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_failed_subquery_is_not_retried() -> Result<()> {
        let execute_calls = Arc::new(AtomicUsize::new(0));
        let subquery_plan = Arc::new(CountingExec::new(
            Arc::new(ErrorExec::new()),
            Arc::clone(&execute_calls),
        ));
        let exec = single_subquery_exec(
            placeholder_input(),
            subquery_plan,
            ScalarSubqueryResults::new(1),
        );

        let ctx = Arc::new(TaskContext::default());
        let stream = exec.execute(0, Arc::clone(&ctx))?;
        assert!(crate::common::collect(stream).await.is_err());

        let stream = exec.execute(0, ctx)?;
        assert!(crate::common::collect(stream).await.is_err());

        assert_eq!(execute_calls.load(Ordering::SeqCst), 1);
        Ok(())
    }

    fn legacy_eager_context() -> Arc<TaskContext> {
        let context = TaskContext::default();
        let mut config = context.session_config().clone();
        config.options_mut().optimizer.enable_top_down_decorrelation = false;
        Arc::new(context.with_session_config(config))
    }

    #[tokio::test]
    async fn eager_subquery_resumes_after_first_stream_drops() -> Result<()> {
        let execute_calls = Arc::new(AtomicUsize::new(0));
        let gate = Arc::new(Notify::new());
        let results = ScalarSubqueryResults::new(1);
        let subquery = Arc::new(
            CountingExec::new(
                make_subquery_plan(vec![int32_batch(vec![42])]),
                Arc::clone(&execute_calls),
            )
            .gated(Arc::clone(&gate)),
        );
        let exec = single_subquery_exec(
            scalar_subquery_projection_input(results.clone())?,
            subquery,
            results,
        );
        let context = legacy_eager_context();
        let mut first = exec.execute(0, Arc::clone(&context))?;
        assert!(futures::poll!(first.next()).is_pending());
        assert_eq!(execute_calls.load(Ordering::SeqCst), 1);
        drop(first);

        let second = exec.execute(0, context)?;
        gate.notify_one();
        let batches = crate::common::collect(second).await?;
        assert_eq!(extract_single_int32_value(&batches), 42);
        assert_eq!(execute_calls.load(Ordering::SeqCst), 1);
        Ok(())
    }

    #[tokio::test]
    async fn scoped_eager_subquery_does_not_retain_its_plan() -> Result<()> {
        let results = ScalarSubqueryResults::new(1);
        let subquery = Arc::new(
            CountingExec::new(
                make_subquery_plan(vec![int32_batch(vec![42])]),
                Arc::default(),
            )
            .gated(Arc::default()),
        );
        let exec: Arc<dyn ExecutionPlan> = Arc::new(single_subquery_exec(
            scalar_subquery_projection_input(results.clone())?,
            subquery,
            results.clone(),
        ));
        let weak = Arc::downgrade(&exec);
        let links = Arc::from([ScalarSubqueryLink {
            plan: Arc::clone(&exec),
            index: SubqueryIndex::new(0),
        }]);
        let context = with_scope(
            &legacy_eager_context(),
            results,
            &links,
            Arc::new(DemandCache::new(1)),
        );
        let mut stream = exec.execute(0, Arc::clone(&context))?;
        assert!(futures::poll!(stream.next()).is_pending());
        drop(stream);
        drop(links);
        drop(exec);
        assert!(weak.upgrade().is_none());
        Ok(())
    }

    #[tokio::test]
    async fn test_reset_state_clears_results_and_reexecutes_subqueries() -> Result<()> {
        let execute_calls = Arc::new(AtomicUsize::new(0));
        let results = ScalarSubqueryResults::new(1);
        let subquery_plan = Arc::new(CountingExec::new(
            make_subquery_plan(vec![int32_batch(vec![42])]),
            Arc::clone(&execute_calls),
        ));
        let exec: Arc<dyn ExecutionPlan> = Arc::new(single_subquery_exec(
            scalar_subquery_projection_input(results.clone())?,
            subquery_plan,
            results.clone(),
        ));

        let batches =
            crate::common::collect(exec.execute(0, Arc::new(TaskContext::default()))?)
                .await?;
        assert_eq!(extract_single_int32_value(&batches), 42);
        assert_eq!(
            results.get(SubqueryIndex::new(0)),
            Some(ScalarValue::Int32(Some(42)))
        );

        let reset_exec = reset_plan_states(Arc::clone(&exec))?;
        assert_eq!(results.get(SubqueryIndex::new(0)), None);

        let reset_batches = crate::common::collect(
            reset_exec.execute(0, Arc::new(TaskContext::default()))?,
        )
        .await?;
        assert_eq!(extract_single_int32_value(&reset_batches), 42);
        assert_eq!(
            results.get(SubqueryIndex::new(0)),
            Some(ScalarValue::Int32(Some(42)))
        );
        assert_eq!(execute_calls.load(Ordering::SeqCst), 2);

        Ok(())
    }
}
