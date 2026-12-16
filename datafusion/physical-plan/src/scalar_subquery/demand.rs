// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::fmt;
use std::mem::size_of;
use std::sync::{Arc, Mutex, Weak};

use arrow::array::{Array, ArrayRef, BooleanArray, RecordBatch, Scalar, new_null_array};
use arrow::compute::kernels::zip::zip;
use arrow::compute::{and, and_kleene, filter_record_batch, is_not_null, not, or_kleene};
use arrow::datatypes::Schema;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::utils::get_row_at_idx;
use datafusion_common::utils::memory::estimate_memory_size;
use datafusion_common::{
    DataFusionError, HashMap, Result, ScalarValue, internal_datafusion_err, not_impl_err,
};
use datafusion_execution::TaskContext;
use datafusion_execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion_expr::dependent_scalar::DependentScalar;
use datafusion_expr::physical_planning_context::ScalarSubqueryResults;
use datafusion_expr::{ColumnarValue, Operator};
use datafusion_physical_expr::equivalence::ProjectionMapping;
use datafusion_physical_expr::expressions::{BinaryExpr, CaseExpr, Column};
use datafusion_physical_expr::scalar_subquery::ScalarSubqueryExpr;
use datafusion_physical_expr::{
    AcrossPartitions, ConstExpr, PhysicalExpr, ScalarFunctionExpr,
};
use datafusion_physical_expr_common::utils::scatter;
use futures::TryStreamExt;
use futures::future::{BoxFuture, FutureExt, Shared, WeakShared};

use super::lookup::{ScalarLookup, ScalarLookupExec};
use super::{ScalarSubqueryLink, execute_scalar_subquery};
use crate::execution_plan::{
    CardinalityEffect, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
    SchedulingType, reset_plan_states,
};
use crate::filter::FilterExec;
use crate::stream::RecordBatchStreamAdapter;
use crate::{DisplayAs, DisplayFormatType, SendableRecordBatchStream};

type Expr = Arc<dyn PhysicalExpr>;
type SharedValue = std::result::Result<ScalarValue, Arc<DataFusionError>>;
type Computation = BoxFuture<'static, SharedValue>;

#[derive(Debug, Default)]
struct BoundExecution {
    memo: BoundMemo,
    has_unbounded_input: Option<bool>,
}

#[derive(Debug, Default)]
struct BoundMemo {
    entries: HashMap<Vec<ScalarValue>, ScalarValue>,
    reservation: Option<MemoryReservation>,
    table_bytes: usize,
    disabled: bool,
}

impl BoundMemo {
    fn disable(&mut self) {
        self.entries = HashMap::default();
        self.reservation = None;
        self.table_bytes = 0;
        self.disabled = true;
    }

    fn insert(
        &mut self,
        binding: Vec<ScalarValue>,
        value: &ScalarValue,
        context: &TaskContext,
    ) {
        const MAX_CACHED_BINDINGS: usize = 4096;
        const MAX_MEMO_SIZE: usize = 32 * 1024 * 1024;
        if self.disabled || self.entries.len() >= MAX_CACHED_BINDINGS {
            return;
        }

        let Some(entry_bytes) = binding
            .capacity()
            .checked_mul(size_of::<ScalarValue>())
            .and_then(|bytes| bytes.checked_add(value.size() - size_of::<ScalarValue>()))
            .and_then(|bytes| {
                binding.iter().try_fold(bytes, |bytes, scalar| {
                    bytes.checked_add(scalar.size() - size_of::<ScalarValue>())
                })
            })
        else {
            self.disable();
            return;
        };
        let grows = self.entries.len() + 1 > self.entries.capacity();
        let table_bytes = if grows {
            // Round past the load-factor boundary before accounting for a new table.
            match estimate_memory_size::<(Vec<ScalarValue>, ScalarValue)>(
                (self.entries.len() + 2).max(3),
                64,
            ) {
                Ok(bytes) => bytes,
                Err(_) => {
                    self.disable();
                    return;
                }
            }
        } else {
            self.table_bytes
        };
        let Some(bytes) = entry_bytes.checked_add(if grows { table_bytes } else { 0 })
        else {
            self.disable();
            return;
        };
        let reservation = self.reservation.get_or_insert_with(|| {
            MemoryConsumer::new("DependentScalarMemo").register(context.memory_pool())
        });
        if bytes > MAX_MEMO_SIZE.saturating_sub(reservation.size())
            || reservation.try_grow(bytes).is_err()
            || self.entries.try_reserve(1).is_err()
        {
            self.disable();
            return;
        }
        if grows {
            reservation.shrink(self.table_bytes);
            self.table_bytes = table_bytes;
        }
        self.entries.insert(binding, value.clone());
    }
}

#[derive(Debug, Default)]
struct SlotState {
    pending: Option<Pending>,
    completed: Option<SharedValue>,
}

#[derive(Debug)]
enum Pending {
    Retained(Shared<Computation>),
    Cancelable(WeakShared<Computation>),
}

#[derive(Debug, Default)]
pub(super) struct DemandCache {
    slots: Vec<Arc<Mutex<SlotState>>>,
    dependent: Vec<tokio::sync::Mutex<BoundExecution>>,
    lookups: Vec<tokio::sync::OnceCell<Option<ScalarLookup>>>,
}

impl DemandCache {
    pub(super) fn new(size: usize) -> Self {
        Self {
            slots: (0..size).map(|_| Arc::default()).collect(),
            dependent: (0..size).map(|_| tokio::sync::Mutex::default()).collect(),
            lookups: (0..size).map(|_| tokio::sync::OnceCell::new()).collect(),
        }
    }

    pub(super) async fn get(
        &self,
        link: &ScalarSubqueryLink,
        context: Arc<TaskContext>,
        publish: Option<ScalarSubqueryResults>,
    ) -> Result<ScalarValue> {
        let slot = &self.slots[link.index.as_usize()];
        let future = {
            let mut state = slot.lock().unwrap();
            if let Some(value) = &state.completed {
                return value.clone().map_err(DataFusionError::Shared);
            }
            let pending = match &state.pending {
                Some(Pending::Retained(future)) => Some(future.clone()),
                Some(Pending::Cancelable(future)) => future.upgrade(),
                None => None,
            };
            if let Some(pending) = pending {
                pending
            } else {
                // Preserve the legacy eager lifetime across canceled partitions.
                // The top-down path must release abandoned live inputs, and its
                // demand scopes can own the plans they evaluate.
                let config = context.session_config();
                let retain = !config.options().optimizer.enable_top_down_decorrelation
                    && config.get_extension::<DemandScopes>().is_none();
                let slot = Arc::downgrade(slot);
                let plan = Arc::clone(&link.plan);
                let index = link.index;
                let future: Shared<Computation> = async move {
                    let result = async {
                        let value = execute_scalar_subquery(plan, context).await?;
                        if let Some(results) = publish {
                            results.set(index, value.clone())?;
                        }
                        Ok(value)
                    }
                    .await
                    .map_err(Arc::new);
                    if let Some(slot) = slot.upgrade() {
                        let mut state = slot.lock().unwrap();
                        state.completed = Some(result.clone());
                        state.pending = None;
                    }
                    result
                }
                .boxed()
                .shared();
                state.pending = if retain {
                    Some(Pending::Retained(future.clone()))
                } else {
                    future.downgrade().map(Pending::Cancelable)
                };
                future
            }
        };
        future.await.map_err(DataFusionError::Shared)
    }

    async fn get_bound(
        &self,
        link: &ScalarSubqueryLink,
        args: &[ArrayRef],
        rows: usize,
        allow_memoization: bool,
        context: &Arc<TaskContext>,
    ) -> Result<ArrayRef> {
        let index = link.index.as_usize();
        let mut template = &link.plan;
        if let Some(lookup) = template.downcast_ref::<ScalarLookupExec>() {
            let cached = &self.lookups[index];
            template = lookup.fallback();
            if let Some(Some(built)) = cached.get() {
                let keys = lookup.keys(&args[0])?;
                return lookup.probe(built, keys.as_ref());
            }
            if cached.get().is_none() {
                let keys = lookup.keys(&args[0])?;
                let first = keys
                    .nulls()
                    .map_or(Some(0), |nulls| nulls.valid_indices().next());
                let data_type = template.schema().field(0).data_type().clone();
                let Some(first) = first else {
                    return Ok(new_null_array(&data_type, rows));
                };
                let first_key = Scalar::new(keys.slice(first, 1));
                if !arrow::compute::kernels::cmp::neq(&keys, &first_key)?.has_true() {
                    let binding = vec![ScalarValue::try_from_array(&args[0], first)?];
                    let value = self
                        .get_bound_value(
                            template,
                            index,
                            binding,
                            allow_memoization,
                            context,
                        )
                        .await?;
                    return if keys.null_count() == 0 {
                        value.to_array_of_size(rows)
                    } else {
                        let valid = is_not_null(keys.as_ref())?;
                        zip(
                            &valid,
                            &value.to_scalar()?,
                            &new_null_array(&data_type, rows),
                        )
                        .map_err(Into::into)
                    };
                }
                let built = cached
                    .get_or_try_init(|| async {
                        match lookup.build(Arc::clone(context)).await {
                            Err(err)
                                if matches!(
                                    err.find_root(),
                                    DataFusionError::ResourcesExhausted(_)
                                ) =>
                            {
                                Ok(None)
                            }
                            result => result,
                        }
                    })
                    .await?;
                if let Some(built) = built {
                    return lookup.probe(built, keys.as_ref());
                }
            }
        }

        let mut values = Vec::with_capacity(rows);
        for row in 0..rows {
            let binding = get_row_at_idx(args, row)?;
            values.push(
                self.get_bound_value(
                    template,
                    index,
                    binding,
                    allow_memoization,
                    context,
                )
                .await?,
            );
        }
        ScalarValue::iter_to_array(values)
    }

    async fn get_bound_value(
        &self,
        template: &Arc<dyn ExecutionPlan>,
        index: usize,
        binding: Vec<ScalarValue>,
        allow_memoization: bool,
        context: &TaskContext,
    ) -> Result<ScalarValue> {
        // Reset mutates the native scalar result slots in this RHS template.
        // Serialize uses of the template even when upstream partitions overlap.
        let BoundExecution {
            memo,
            has_unbounded_input,
        } = &mut *self.dependent[index].lock().await;
        let lookup_rejected = || matches!(self.lookups[index].get(), Some(None));
        if lookup_rejected() && !memo.disabled {
            memo.disable();
        }
        if allow_memoization && let Some(value) = memo.entries.get(&binding) {
            return Ok(value.clone());
        }
        // A LIMIT can hide an unbounded scan. Only a second selected call
        // would need to reopen the stream that supplied the first answer.
        if *has_unbounded_input == Some(true) {
            return not_impl_err!(
                "A repeated dependent subquery cannot reopen an unbounded input"
            );
        }
        if has_unbounded_input.is_none() {
            *has_unbounded_input =
                Some(template.exists(|input| Ok(input.boundedness().is_unbounded()))?);
        }
        let bound_context = Arc::new(
            context.clone().with_session_config(
                context
                    .session_config()
                    .clone()
                    .with_extension(Arc::new(ActiveBinding(binding.clone()))),
            ),
        );
        let execute = || async {
            let mut plan = reset_plan_states(Arc::clone(template))?;
            if *has_unbounded_input == Some(true) {
                // The first two matches can land in different partitions.
                // Waiting for either filter to fill a batch can hide a
                // decisive row indefinitely on an open stream.
                plan = plan
                    .transform_up(|node| {
                        if let Some(filter) = node.downcast_ref::<FilterExec>()
                            && filter.input().boundedness().is_unbounded()
                        {
                            return Ok(Transformed::yes(Arc::new(
                                filter.with_batch_size(1)?,
                            )));
                        }
                        Ok(Transformed::no(node))
                    })?
                    .data;
            }
            execute_scalar_subquery(plan, Arc::clone(&bound_context))
                .await
                .map_err(|error| DataFusionError::Shared(Arc::new(error)))
        };
        let mut result = execute().await;
        if !memo.entries.is_empty()
            && result.as_ref().is_err_and(|error| {
                matches!(error.find_root(), DataFusionError::ResourcesExhausted(_))
            })
        {
            // Memoized templates are repeatable. An optional memo must yield
            // its memory before a required execution reports exhaustion.
            memo.disable();
            result = execute().await;
        }
        // A bounded snapshot can be probed by an unbounded outer input. A
        // rejected lookup also disables memoization of potentially large values.
        if allow_memoization
            && !lookup_rejected()
            && let Ok(value) = &result
        {
            memo.insert(binding, value, context);
        }
        result
    }
}

#[derive(Clone)]
struct Scope {
    cache: Arc<DemandCache>,
    links: Weak<[ScalarSubqueryLink]>,
}

#[derive(Clone, Default)]
struct DemandScopes(HashMap<ScalarSubqueryResults, Scope>);

struct ActiveBinding(Vec<ScalarValue>);

/// Returns a parameter of the current dependent scalar call.
///
/// # Public Only for Internal Use:
///
/// This is not a public API and is for internal use only; see [API policy] for details.
///
/// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
#[doc(hidden)]
pub fn active_scalar_capture(context: &TaskContext, slot: usize) -> Result<ScalarValue> {
    context
        .session_config()
        .get_extension::<ActiveBinding>()
        .and_then(|binding| binding.0.get(slot).cloned())
        .ok_or_else(|| {
            internal_datafusion_err!("no active scalar binding at slot {slot}")
        })
}

fn scalar_link(
    scalar: &ScalarSubqueryExpr,
    context: &TaskContext,
) -> Result<(Arc<DemandCache>, ScalarSubqueryLink)> {
    context
        .session_config()
        .get_extension::<DemandScopes>()
        .and_then(|scopes| {
            let scope = scopes.0.get(scalar.results())?;
            let links = scope.links.upgrade()?;
            Some((
                Arc::clone(&scope.cache),
                links[scalar.index().as_usize()].clone(),
            ))
        })
        .ok_or_else(|| {
            internal_datafusion_err!("missing execution scope for scalar subquery")
        })
}

pub(super) fn with_scope(
    context: &Arc<TaskContext>,
    results: ScalarSubqueryResults,
    links: &Arc<[ScalarSubqueryLink]>,
    cache: Arc<DemandCache>,
) -> Arc<TaskContext> {
    let config = context.session_config();
    let mut scopes = config
        .get_extension::<DemandScopes>()
        .map_or_else(DemandScopes::default, Arc::unwrap_or_clone);
    scopes.0.insert(
        results,
        Scope {
            cache,
            links: Arc::downgrade(links),
        },
    );
    Arc::new(
        context
            .as_ref()
            .clone()
            .with_session_config(config.clone().with_extension(Arc::new(scopes))),
    )
}

/// Evaluates expressions that can request a scalar on a subset of input rows.
///
/// # Public Only for Internal Use:
///
/// This is not a public API and is for internal use only; see [API policy] for details.
///
/// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
#[doc(hidden)]
#[derive(Debug)]
pub struct ScalarDemandExec {
    input: Arc<dyn ExecutionPlan>,
    exprs: Vec<Expr>,
    properties: Arc<PlanProperties>,
}

impl ScalarDemandExec {
    fn try_new(input: Arc<dyn ExecutionPlan>, exprs: Vec<Expr>) -> Result<Self> {
        let input_schema = input.schema();
        let fields = exprs
            .iter()
            .enumerate()
            .map(|(i, expr)| {
                let field = expr.return_field(&input_schema)?;
                Ok(Arc::new(
                    field
                        .as_ref()
                        .clone()
                        .with_name(format!("__scalar_demand_{i}")),
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        let width = input_schema.fields().len();
        let constants = exprs
            .iter()
            .enumerate()
            .filter(|(_, expr)| expr.is::<ScalarSubqueryExpr>())
            .map(|(i, _)| {
                let column = Column::new(fields[i].name(), width + i);
                ConstExpr::new(Arc::new(column), AcrossPartitions::Uniform(None))
            })
            .collect::<Vec<_>>();
        let fields = input_schema
            .fields()
            .iter()
            .cloned()
            .chain(fields)
            .collect::<Vec<_>>();
        let schema = Arc::new(Schema::new_with_metadata(
            fields,
            input_schema.metadata().clone(),
        ));
        let passthrough = input_schema.fields().iter().enumerate().map(|(i, field)| {
            let name = field.name();
            (Arc::new(Column::new(name, i)) as Expr, name.clone())
        });
        let mapping = ProjectionMapping::try_new(passthrough, &input_schema)?;
        let mut equivalences = input.equivalence_properties().project(&mapping, schema);
        equivalences.add_constants(constants)?;
        let properties = input
            .properties()
            .as_ref()
            .clone()
            .with_eq_properties(equivalences)
            .with_scheduling_type(SchedulingType::Cooperative);
        Ok(Self {
            input,
            exprs,
            properties: Arc::new(properties),
        })
    }
}

impl DisplayAs for ScalarDemandExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ScalarDemandExec: exprs={}", self.exprs.len())
    }
}

impl ExecutionPlan for ScalarDemandExec {
    fn name(&self) -> &'static str {
        "ScalarDemandExec"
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
        Ok(Arc::new(Self::try_new(
            children.remove(0),
            self.exprs.clone(),
        )?))
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Expr) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        crate::apply_expression_roots(self.exprs.iter().cloned(), f)
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        CardinalityEffect::Equal
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let input = self.input.execute(partition, Arc::clone(&context))?;
        let schema = self.schema();
        let fields = Arc::clone(&schema);
        let exprs = self.exprs.clone();
        let stream = input
            .try_filter(|batch| futures::future::ready(batch.num_rows() != 0))
            .and_then(move |batch| {
                let exprs = exprs.clone();
                let context = Arc::clone(&context);
                let fields = Arc::clone(&fields);
                async move {
                    let mut columns = batch.columns().to_vec();
                    for expr in &exprs {
                        columns.push(
                            evaluate(expr, &batch, &context)
                                .await?
                                .into_array(batch.num_rows())?,
                        );
                    }
                    Ok(RecordBatch::try_new(fields, columns)?)
                }
            });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }

    #[cfg(feature = "proto")]
    fn try_to_proto(
        &self,
        ctx: &crate::proto::ExecutionPlanEncodeCtx<'_>,
    ) -> Result<Option<datafusion_proto_models::protobuf::PhysicalPlanNode>> {
        use datafusion_proto_models::protobuf;

        let Self {
            input,
            exprs,
            properties: _,
        } = self;
        for expr in exprs {
            if expr.exists(|expr| {
                Ok(expr
                    .downcast_ref::<ScalarFunctionExpr>()
                    .is_some_and(|call| {
                        call.fun()
                            .inner()
                            .downcast_ref::<DependentScalar>()
                            .is_some()
                    }))
            })? {
                return not_impl_err!("serialization of dependent scalar demand");
            }
        }
        let input = ctx.encode_child(input)?;
        let exprs = ctx.encode_expressions(exprs)?;
        Ok(Some(protobuf::PhysicalPlanNode {
            physical_plan_type: Some(
                protobuf::physical_plan_node::PhysicalPlanType::ScalarDemand(Box::new(
                    protobuf::ScalarDemandExecNode {
                        input: Some(Box::new(input)),
                        exprs,
                    },
                )),
            ),
        }))
    }
}

#[cfg(feature = "proto")]
impl ScalarDemandExec {
    /// Reconstructs the demand edge and its expressions in the current scalar scope.
    #[doc(hidden)]
    pub fn try_from_proto(
        node: &datafusion_proto_models::protobuf::PhysicalPlanNode,
        ctx: &crate::proto::ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        use datafusion_proto_models::protobuf;

        let scalar_demand = crate::expect_plan_variant!(
            node,
            protobuf::physical_plan_node::PhysicalPlanType::ScalarDemand,
            "ScalarDemandExec",
        );
        let protobuf::ScalarDemandExecNode { input, exprs } = scalar_demand.as_ref();
        let input =
            ctx.decode_required_child(input.as_deref(), "ScalarDemandExec", "input")?;
        let schema = input.schema();
        let exprs = exprs
            .iter()
            .map(|expr| ctx.decode_expr(expr, schema.as_ref()))
            .collect::<Result<Vec<_>>>()?;
        Ok(Arc::new(Self::try_new(input, exprs)?))
    }
}

/// Move complete scalar-bearing expressions to the input edge that demands them.
///
/// # Public Only for Internal Use:
///
/// This is not a public API and is for internal use only; see [API policy] for details.
///
/// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
#[doc(hidden)]
pub fn schedule_scalar_demands(
    input: Arc<dyn ExecutionPlan>,
    exprs: &mut [Expr],
    input_may_be_empty: bool,
) -> Result<Arc<dyn ExecutionPlan>> {
    let mut demands = Vec::new();
    let width = input.schema().fields().len();
    for expr in exprs {
        let guarded = expr.exists(|node| {
            Ok((node.short_circuits()
                || node.is::<datafusion_physical_expr::HigherOrderFunctionExpr>())
                && contains_scalar(node)?)
        })?;
        if guarded || (input_may_be_empty && contains_scalar(expr)?) {
            let index = demands.len();
            let column = Arc::new(Column::new(
                &format!("__scalar_demand_{index}"),
                width + index,
            ));
            demands.push(std::mem::replace(expr, column));
        }
    }
    if demands.is_empty() {
        return Ok(input);
    }
    Ok(Arc::new(ScalarDemandExec::try_new(input, demands)?))
}

fn contains_scalar(expr: &Expr) -> Result<bool> {
    expr.exists(|expr| Ok(expr.is::<ScalarSubqueryExpr>()))
}

fn evaluate<'a>(
    expr: &'a Expr,
    batch: &'a RecordBatch,
    context: &'a Arc<TaskContext>,
) -> BoxFuture<'a, Result<ColumnarValue>> {
    async move {
        if let Some(scalar) = expr.downcast_ref::<ScalarSubqueryExpr>() {
            if let Some(value) = scalar.results().get(scalar.index()) {
                return Ok(ColumnarValue::Scalar(value));
            }
            let (cache, link) = scalar_link(scalar, context)?;
            return cache
                .get(&link, Arc::clone(context), None)
                .await
                .map(ColumnarValue::Scalar);
        }
        if !contains_scalar(expr)? {
            return expr.evaluate(batch);
        }
        if let Some(case) = expr.downcast_ref::<CaseExpr>() {
            return evaluate_case(case, batch, context).await;
        }
        if let Some(function) = expr.downcast_ref::<ScalarFunctionExpr>()
            && let Some(dependent) =
                function.fun().inner().downcast_ref::<DependentScalar>()
        {
            let [scalar, captures @ ..] = function.args() else {
                return datafusion_common::internal_err!(
                    "missing dependent scalar input"
                );
            };
            let scalar =
                scalar.downcast_ref::<ScalarSubqueryExpr>().ok_or_else(|| {
                    internal_datafusion_err!("invalid dependent scalar input")
                })?;
            let (cache, link) = scalar_link(scalar, context)?;
            let mut args = Vec::with_capacity(captures.len());
            for capture in captures {
                args.push(
                    evaluate(capture, batch, context)
                        .await?
                        .into_array(batch.num_rows())?,
                );
            }
            return cache
                .get_bound(
                    &link,
                    &args,
                    batch.num_rows(),
                    dependent.allows_memoization(),
                    context,
                )
                .await
                .map(ColumnarValue::Array);
        }
        if let Some(function) = expr.downcast_ref::<ScalarFunctionExpr>()
            && function.fun().evaluates_until_non_null()
        {
            return evaluate_coalesce(function, batch, context).await;
        }
        if let Some(binary) = expr.downcast_ref::<BinaryExpr>()
            && matches!(binary.op(), Operator::And | Operator::Or)
        {
            let and = *binary.op() == Operator::And;
            let lhs = evaluate(binary.left(), batch, context)
                .await?
                .into_array(batch.num_rows())?;
            let lhs = lhs
                .as_any()
                .downcast_ref::<BooleanArray>()
                .expect("boolean operator");
            let active = BooleanArray::from_iter(
                lhs.iter().map(|value| Some(value != Some(!and))),
            );
            let rhs = on_rows(binary.right(), batch, &active, context).await?;
            let rhs = rhs
                .as_any()
                .downcast_ref::<BooleanArray>()
                .expect("boolean operator");
            return Ok(ColumnarValue::Array(Arc::new(if and {
                and_kleene(lhs, rhs)?
            } else {
                or_kleene(lhs, rhs)?
            })));
        }
        if expr.short_circuits()
            || expr.is::<datafusion_physical_expr::HigherOrderFunctionExpr>()
        {
            return not_impl_err!("scalar subquery demand in opaque expression {expr}");
        }

        let mut columns = batch.columns().to_vec();
        let mut fields = batch.schema().fields().to_vec();
        let children = expr.children();
        let mut prepared = Vec::with_capacity(children.len());
        for child in children {
            // Preserve scalars, field metadata and argument ordering for the native kernel.
            let value = evaluate(child, batch, context).await?;
            match value {
                ColumnarValue::Scalar(value) => {
                    let metadata = datafusion_common::metadata::FieldMetadata::from(
                        child.return_field(batch.schema_ref())?.as_ref(),
                    );
                    prepared.push(Arc::new(
                        datafusion_physical_expr::expressions::Literal::new_with_metadata(
                            value,
                            (!metadata.is_empty()).then_some(metadata),
                        ),
                    ) as Expr);
                }
                ColumnarValue::Array(array) => {
                    let field = child.return_field(batch.schema_ref())?;
                    prepared
                        .push(Arc::new(Column::new(field.name(), columns.len())) as Expr);
                    fields.push(field);
                    columns.push(array);
                }
            }
        }
        let prepared_batch = RecordBatch::try_new_with_options(
            Arc::new(Schema::new(fields)),
            columns,
            &arrow::array::RecordBatchOptions::new()
                .with_row_count(Some(batch.num_rows())),
        )?;
        Arc::clone(expr)
            .with_new_children(prepared)?
            .evaluate(&prepared_batch)
    }
    .boxed()
}

async fn on_rows(
    expr: &Expr,
    batch: &RecordBatch,
    active: &BooleanArray,
    context: &Arc<TaskContext>,
) -> Result<ArrayRef> {
    let count = active.true_count();
    if count == 0 {
        return Ok(new_null_array(
            &expr.data_type(batch.schema_ref())?,
            batch.num_rows(),
        ));
    }
    if count == batch.num_rows() {
        return evaluate(expr, batch, context).await?.into_array(count);
    }
    let selected = filter_record_batch(batch, active)?;
    let value = evaluate(expr, &selected, context)
        .await?
        .into_array(count)?;
    scatter(active, value.as_ref())
}

async fn evaluate_case(
    case: &CaseExpr,
    batch: &RecordBatch,
    context: &Arc<TaskContext>,
) -> Result<ColumnarValue> {
    let len = batch.num_rows();
    let mut remaining = BooleanArray::from(vec![true; len]);
    let base = if let Some(expr) = case.expr() {
        let base = evaluate(expr, batch, context).await?.into_array(len)?;
        remaining = is_not_null(base.as_ref())?;
        Some(base)
    } else {
        None
    };
    let mut result = new_null_array(&case.data_type(batch.schema_ref())?, len);
    let unmatched = case.expr().map(|_| not(&remaining)).transpose()?;
    for (when, then) in case.when_then_expr() {
        if remaining.true_count() == 0 {
            break;
        }
        let predicate = on_rows(when, batch, &remaining, context).await?;
        let compared;
        let predicate = if let Some(base) = &base {
            compared = arrow::compute::kernels::cmp::eq(&base, &predicate)?;
            &compared
        } else {
            predicate
                .as_any()
                .downcast_ref::<BooleanArray>()
                .expect("CASE WHEN predicate")
        };
        let selected = BooleanArray::from_iter(
            remaining
                .values()
                .iter()
                .zip(predicate.iter())
                .map(|(active, value)| Some(active && value == Some(true))),
        );
        let value = on_rows(then, batch, &selected, context).await?;
        result = zip(&selected, &value, &result)?;
        remaining = and(&remaining, &not(&selected)?)?;
    }
    if let Some(otherwise) = case.else_expr() {
        if let Some(null_base) = unmatched {
            remaining = arrow::compute::or(&remaining, &null_base)?;
        }
        let value = on_rows(otherwise, batch, &remaining, context).await?;
        result = zip(&remaining, &value, &result)?;
    }
    Ok(ColumnarValue::Array(result))
}

async fn evaluate_coalesce(
    function: &ScalarFunctionExpr,
    batch: &RecordBatch,
    context: &Arc<TaskContext>,
) -> Result<ColumnarValue> {
    let len = batch.num_rows();
    let mut remaining = BooleanArray::from(vec![true; len]);
    let mut result = new_null_array(&function.data_type(batch.schema_ref())?, len);
    for arg in function.args() {
        if remaining.true_count() == 0 {
            break;
        }
        let value = on_rows(arg, batch, &remaining, context).await?;
        let selected = and(&remaining, &is_not_null(value.as_ref())?)?;
        result = zip(&selected, &value, &result)?;
        remaining = and(&remaining, &not(&selected)?)?;
    }
    Ok(ColumnarValue::Array(result))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::streaming::{PartitionStream, StreamingTableExec};
    use arrow::array::Int64Array;
    use arrow::datatypes::{DataType, Field, SchemaRef};
    use datafusion_execution::memory_pool::{GreedyMemoryPool, MemoryPool};
    use datafusion_execution::runtime_env::RuntimeEnvBuilder;

    fn limited_context() -> Result<(TaskContext, Arc<GreedyMemoryPool>)> {
        let pool = Arc::new(GreedyMemoryPool::new(4096));
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::<GreedyMemoryPool>::clone(&pool))
            .build_arc()?;
        Ok((TaskContext::default().with_runtime(runtime), pool))
    }

    #[test]
    fn bound_memo_releases_memory_on_refusal() -> Result<()> {
        let (context, pool) = limited_context()?;
        let mut memo = BoundMemo::default();
        memo.insert(
            vec![ScalarValue::Utf8(Some("key".into()))],
            &ScalarValue::Int64(Some(1)),
            &context,
        );
        assert!(pool.reserved() > 0);

        memo.insert(
            vec![ScalarValue::Utf8(Some("k".repeat(8192)))],
            &ScalarValue::Int64(Some(2)),
            &context,
        );
        assert!(memo.disabled);
        assert_eq!(pool.reserved(), 0);

        let mut reset_memo = BoundMemo::default();
        reset_memo.insert(
            vec![ScalarValue::Int64(Some(1))],
            &ScalarValue::Int64(Some(2)),
            &context,
        );
        assert!(pool.reserved() > 0);
        drop(reset_memo);
        assert_eq!(pool.reserved(), 0);
        Ok(())
    }

    #[derive(Debug)]
    struct ReservedPartition(RecordBatch);

    impl PartitionStream for ReservedPartition {
        fn schema(&self) -> &SchemaRef {
            self.0.schema_ref()
        }

        fn execute(&self, context: Arc<TaskContext>) -> SendableRecordBatchStream {
            let batch = self.0.clone();
            Box::pin(RecordBatchStreamAdapter::new(
                batch.schema(),
                futures::stream::once(async move {
                    let reservation =
                        MemoryConsumer::new("BoundInput").register(context.memory_pool());
                    reservation.try_grow(2048)?;
                    Ok(batch)
                }),
            ))
        }
    }

    #[tokio::test]
    async fn bound_memo_yields_memory_to_next_binding() -> Result<()> {
        let (context, pool) = limited_context()?;
        let cache = DemandCache::new(1);
        cache.dependent[0].lock().await.memo.insert(
            vec![ScalarValue::Int64(Some(1))],
            &ScalarValue::Utf8(Some("x".repeat(2500))),
            &context,
        );
        assert!(pool.reserved() > 2048);

        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![42]))],
        )?;
        let template: Arc<dyn ExecutionPlan> = Arc::new(StreamingTableExec::try_new(
            schema,
            vec![Arc::new(ReservedPartition(batch))],
            None,
            [],
            false,
            None,
        )?);
        let result = cache
            .get_bound_value(
                &template,
                0,
                vec![ScalarValue::Int64(Some(2))],
                true,
                &context,
            )
            .await?;
        assert_eq!(result, ScalarValue::Int64(Some(42)));
        assert_eq!(pool.reserved(), 0);
        Ok(())
    }
}
