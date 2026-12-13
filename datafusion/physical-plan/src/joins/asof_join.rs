// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Broadcast, left-preserving ASOF join execution.
//!
//! An ASOF join emits exactly one output row for every left row. Within an
//! optional equality-key group, it selects the closest right row that satisfies
//! the ordered match condition. This follows Snowflake's [ASOF JOIN] semantics:
//!
//! ```text
//! left.ts >= right.ts  => greatest eligible right.ts
//! left.ts <= right.ts  => smallest eligible right.ts
//! ```
//!
//! A lateral filter can also require `left.limit > right.value`, for example.
//! For each left row, reduce the tests to the tightest lower and upper
//! limits. A strict comparison wins a tie. A NULL on either
//! side prevents a match. Ties in time among eligible rows have no specified order.
//!
//! The first partition with a left row starts the shared right input. Each
//! left partition performs an independent monotonic scan over the collected
//! right batches. Empty left partitions can finish without waiting for the build.
//!
//! [`AsOfJoinExec::input_distribution_requirements`] requires a single right
//! partition but leaves the left distribution unrestricted.
//! [`AsOfJoinExec::required_input_ordering`] requires both inputs to be ordered.
//! The physical optimizer satisfies these contracts by inserting operators such
//! as `RepartitionExec`, `SortExec`, `CoalescePartitionsExec`, or
//! `SortPreservingMergeExec`, depending on the input properties. The inserted
//! plan shape is therefore not fixed by this operator.
//!
//! Both inputs must be ordered by their equality keys followed by the match
//! key. For `<` and `<=`, the match ordering is reversed so all directions use
//! the same forward-only state machine. For example:
//!
//! ```text
//! ON left.symbol = right.symbol MATCH_CONDITION(left.ts >= right.ts)
//!   left:  [left.symbol ASC NULLS FIRST, left.ts ASC NULLS FIRST]
//!   right: [right.symbol ASC NULLS FIRST, right.ts ASC NULLS FIRST]
//!
//! ON left.symbol = right.symbol MATCH_CONDITION(left.ts <= right.ts)
//!   left:  [left.symbol ASC NULLS FIRST, left.ts DESC NULLS FIRST]
//!   right: [right.symbol ASC NULLS FIRST, right.ts DESC NULLS FIRST]
//! ```
//!
//! Each left partition owns its cursors, equality-group state, and current
//! candidate, while the collected right batches are immutable and shared.
//! The key state-machine entry point is [`AsOfJoinStream::poll_next_impl`].
//!
//! This mode preserves probe-side parallelism when there are no equality keys
//! or when equality keys have low cardinality or skew. It retains the complete
//! right input in the memory pool and may scan it once per left partition.
//! Alternative strategies, including broadcasting the other side or
//! repartitioning both inputs, remain future work for other input-size and
//! key-distribution profiles.
//!
//! [ASOF JOIN]: https://docs.snowflake.com/en/sql-reference/constructs/asof-join

use std::cmp::Ordering;
use std::collections::HashMap;
use std::fmt::Formatter;
use std::num::NonZeroUsize;
use std::ops::{Index, IndexMut};
use std::sync::Arc;
use std::task::{Context, Poll};

use arrow::array::{
    Array, ArrayRef, AsArray, DynComparator, RecordBatch, RecordBatchOptions,
    downcast_integer, downcast_temporal, make_comparator, new_null_array,
};
use arrow::buffer::NullBuffer;
use arrow::compute::{SortOptions, interleave};
use arrow::datatypes::{
    DataType, Decimal32Type, Decimal64Type, Decimal128Type, DurationMicrosecondType,
    DurationMillisecondType, DurationNanosecondType, DurationSecondType, Schema,
    SchemaRef, TimeUnit,
};
use datafusion_common::float_semantics;
use datafusion_common::stats::Precision;
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::utils::memory::{
    RecordBatchMemoryCounter, RecordBatchMemoryTracker,
};
use datafusion_common::{
    ColumnStatistics, JoinSide, JoinType, NullEquality, Result, Statistics,
    assert_eq_or_internal_err, internal_err, plan_err, project_schema, resources_err,
};
use datafusion_execution::TaskContext;
use datafusion_execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion_expr::{AsOfBoundShape, Operator};
use datafusion_physical_expr::PhysicalSortExpr;
use datafusion_physical_expr::expressions::Column as PhysicalColumn;
use datafusion_physical_expr::projection::{ProjectionMapping, ProjectionRef};
use datafusion_physical_expr::utils::collect_columns;
use datafusion_physical_expr_common::physical_expr::{
    PhysicalExprRef, fmt_sql, is_volatile,
};
use datafusion_physical_expr_common::sort_expr::{LexOrdering, OrderingRequirements};
use futures::{StreamExt, TryStreamExt, future::poll_fn, ready, stream};

use parking_lot::Mutex;

use crate::execution_plan::{Boundedness, EmissionType};
use crate::joins::utils::{
    ColumnIndex, JoinKeyComparator, JoinOn, OnceAsync, build_join_schema,
    matchable_join_keys,
};
use crate::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, Gauge, MetricBuilder, MetricsSet,
    RecordOutput, ScopedTimerGuard,
};
use crate::projection::{EmbeddedProjection, ProjectionExec, try_embed_projection};
use crate::statistics::{ChildStats, StatisticsArgs};
use crate::stream::{EmptyRecordBatchStream, RecordBatchStreamAdapter};
use crate::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, Distribution, ExecutionPlan,
    ExecutionPlanProperties, InputDistributionRequirements, PlanProperties,
    ReplaceChildrenOptions, SendableRecordBatchStream, validate_child_count,
};

/// Physical ordered comparison for an ASOF join.
#[derive(Debug, Clone)]
pub struct AsOfMatchExpr {
    /// Expression evaluated against the left input.
    pub left: PhysicalExprRef,
    /// Ordered comparison operator.
    pub op: Operator,
    /// Expression evaluated against the right input.
    pub right: PhysicalExprRef,
}

impl AsOfMatchExpr {
    /// Creates a physical ASOF match expression.
    pub fn new(left: PhysicalExprRef, op: Operator, right: PhysicalExprRef) -> Self {
        Self { left, op, right }
    }
}

/// A broadcast sort-merge ASOF join that emits one row for every left row.
#[derive(Debug)]
pub struct AsOfJoinExec {
    left: Arc<dyn ExecutionPlan>,
    right: Arc<dyn ExecutionPlan>,
    on: JoinOn,
    match_condition: AsOfMatchExpr,
    bounds: Arc<[AsOfMatchExpr]>,
    bound_plan: Option<Arc<BoundPlan>>,
    /// Unprojected left-join schema used to interpret `projection`.
    join_schema: SchemaRef,
    /// Information of index and left/right placement of columns.
    column_indices: Vec<ColumnIndex>,
    /// Optional indices into the full left-then-right join schema.
    projection: Option<ProjectionRef>,
    metrics: ExecutionPlanMetricsSet,
    /// Required ordering for each left partition.
    left_ordering: LexOrdering,
    /// Required global ordering for the single right partition.
    right_ordering: LexOrdering,
    /// Shared collection future that materializes the right input only once.
    right_fut: Arc<OnceAsync<BroadcastRightInput>>,
    cache: Arc<PlanProperties>,
}

impl AsOfJoinExec {
    /// Creates a bounded ASOF join over sorted inputs.
    ///
    /// The match operator must be `<`, `<=`, `>`, or `>=`. Equality and match
    /// expressions must be deterministic, reference only their corresponding
    /// input, and have matching input types. Equality types must support hashing;
    /// floating-point equality keys are not supported because Arrow sorting
    /// distinguishes signed zero while SQL equality does not. Projection indices
    /// refer to the full left-then-right join schema.
    ///
    /// The logical ASOF constructor validates the corresponding pre-coercion
    /// contract. Keep the shared operator, side-ownership, and determinism checks
    /// aligned across both public entry points.
    pub fn try_new(
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
        on: JoinOn,
        match_condition: AsOfMatchExpr,
        projection: Option<Vec<usize>>,
    ) -> Result<Self> {
        validate_asof_join(left.as_ref(), right.as_ref(), &on, &match_condition)?;
        let left_schema = left.schema();
        let right_schema = right.schema();
        let (join_schema, column_indices) =
            build_join_schema(&left_schema, &right_schema, &JoinType::Left);
        let join_schema = Arc::new(join_schema);
        let projection: Option<ProjectionRef> = projection.map(Into::into);
        let descending = matches!(match_condition.op, Operator::Lt | Operator::LtEq);
        let equality_options = SortOptions {
            descending: false,
            nulls_first: true,
        };
        let match_options = SortOptions {
            descending,
            nulls_first: true,
        };
        let mut left_sort_exprs = on
            .iter()
            .map(|(left, _)| PhysicalSortExpr {
                expr: Arc::clone(left),
                options: equality_options,
            })
            .collect::<Vec<_>>();
        left_sort_exprs.push(PhysicalSortExpr {
            expr: Arc::clone(&match_condition.left),
            options: match_options,
        });
        let mut right_sort_exprs = on
            .iter()
            .map(|(_, right)| PhysicalSortExpr {
                expr: Arc::clone(right),
                options: equality_options,
            })
            .collect::<Vec<_>>();
        right_sort_exprs.push(PhysicalSortExpr {
            expr: Arc::clone(&match_condition.right),
            options: match_options,
        });
        let left_ordering = LexOrdering::new(left_sort_exprs).ok_or_else(|| {
            datafusion_common::internal_datafusion_err!(
                "ASOF left ordering must not be empty"
            )
        })?;
        let right_ordering = LexOrdering::new(right_sort_exprs).ok_or_else(|| {
            datafusion_common::internal_datafusion_err!(
                "ASOF right ordering must not be empty"
            )
        })?;
        let cache = Arc::new(Self::compute_properties(
            &left,
            &join_schema,
            projection.as_deref(),
        )?);

        Ok(Self {
            left,
            right,
            on,
            match_condition,
            bounds: Arc::from([]),
            bound_plan: None,
            join_schema,
            column_indices,
            projection,
            metrics: ExecutionPlanMetricsSet::new(),
            left_ordering,
            right_ordering,
            right_fut: Default::default(),
            cache,
        })
    }

    /// Restricts eligible rows with `left.limit op right.value` without changing
    /// the required sort order. Both columns must satisfy
    /// [`datafusion_expr::AsOfJoin::supports_bound`]. A NULL operand never matches.
    ///
    /// # Public Only for Internal Use:
    ///
    /// This is not a public API and is for internal use only; see [API policy] for details.
    ///
    /// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
    #[doc(hidden)]
    pub fn with_bound(self, bound: Option<AsOfMatchExpr>) -> Result<Self> {
        self.with_bounds(bound.into_iter().collect())
    }

    /// Replaces the eligibility tests with any combination of upper and lower
    /// limits on one right column.
    ///
    /// # Public Only for Internal Use:
    ///
    /// This is not a public API and is for internal use only; see [API policy] for details.
    ///
    /// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
    #[doc(hidden)]
    pub fn with_bounds(mut self, bounds: Arc<[AsOfMatchExpr]>) -> Result<Self> {
        let left = self.left.schema();
        let right = self.right.schema();
        let mut lower = vec![];
        let mut upper = vec![];
        let resolved = bounds.iter().map(|expr| {
            let (Some(limit), Some(value)) = (
                expr.left.downcast_ref::<PhysicalColumn>(),
                expr.right.downcast_ref::<PhysicalColumn>(),
            ) else {
                return plan_err!("AsOfJoinExec bound operands must be columns");
            };
            validate_expr_side(&expr.left, &left, "left bound")?;
            validate_expr_side(&expr.right, &right, "right bound")?;
            let limits = if matches!(expr.op, Operator::Gt | Operator::GtEq) {
                &mut upper
            } else {
                &mut lower
            };
            limits.push((limit.index(), expr.op));
            Ok((limit.index(), expr.op, value.index()))
        });
        let shape = AsOfBoundShape::classify(&left, &right, resolved)?;
        self.bound_plan = match shape {
            AsOfBoundShape::Ordinary => None,
            AsOfBoundShape::Upper(right)
            | AsOfBoundShape::Lower(right)
            | AsOfBoundShape::Interval(right) => Some(Arc::new(BoundPlan {
                right,
                lower,
                upper,
            })),
            AsOfBoundShape::MultipleColumns => {
                return plan_err!("AsOfJoinExec bounds require one right column");
            }
        };
        self.bounds = bounds;
        Ok(self)
    }

    /// Returns this join emitting only the columns in `projection`, in that order.
    /// The indices address the join's own schema, before any projection.
    pub fn with_projection(&self, projection: Option<Vec<usize>>) -> Result<Self> {
        Self::try_new(
            Arc::clone(&self.left),
            Arc::clone(&self.right),
            self.on.clone(),
            self.match_condition.clone(),
            projection,
        )?
        .with_bounds(Arc::clone(&self.bounds))
    }

    fn compute_properties(
        left: &Arc<dyn ExecutionPlan>,
        join_schema: &SchemaRef,
        projection: Option<&[usize]>,
    ) -> Result<PlanProperties> {
        let left_schema = left.schema();
        let mapping = ProjectionMapping::try_new(
            left_schema
                .fields()
                .iter()
                .enumerate()
                .map(|(index, field)| {
                    (
                        Arc::new(PhysicalColumn::new(field.name(), index))
                            as PhysicalExprRef,
                        field.name().to_string(),
                    )
                }),
            &left_schema,
        )?;
        let input_eq_properties = left.equivalence_properties();
        let mut eq_properties =
            input_eq_properties.project(&mapping, Arc::clone(join_schema));
        let mut output_partitioning = left
            .output_partitioning()
            .project(&mapping, input_eq_properties);
        if let Some(projection) = projection {
            let output_schema = project_schema(join_schema, Some(&projection))?;
            let projection_mapping =
                ProjectionMapping::from_indices(projection, join_schema)?;
            output_partitioning =
                output_partitioning.project(&projection_mapping, &eq_properties);
            eq_properties = eq_properties.project(&projection_mapping, output_schema);
        }
        Ok(PlanProperties::new(
            eq_properties,
            output_partitioning,
            EmissionType::Incremental,
            Boundedness::Bounded,
        ))
    }
}

impl EmbeddedProjection for AsOfJoinExec {
    fn with_projection(&self, projection: Option<Vec<usize>>) -> Result<Self> {
        self.with_projection(projection)
    }
}

impl DisplayAs for AsOfJoinExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut Formatter<'_>) -> std::fmt::Result {
        let on = self
            .on
            .iter()
            .map(|(left, right)| {
                format!("({} = {})", fmt_sql(left.as_ref()), fmt_sql(right.as_ref()))
            })
            .collect::<Vec<_>>()
            .join(", ");
        let comparison = |expr: &AsOfMatchExpr| {
            format!(
                "{} {} {}",
                fmt_sql(expr.left.as_ref()),
                expr.op,
                fmt_sql(expr.right.as_ref())
            )
        };
        let match_condition = comparison(&self.match_condition);
        let bounds = self
            .bounds
            .iter()
            .map(comparison)
            .collect::<Vec<_>>()
            .join(", ");
        let projection = self
            .projection
            .as_ref()
            .map(|projection| {
                format!(
                    ", projection=[{}]",
                    projection
                        .iter()
                        .map(|index| format!(
                            "{}@{}",
                            self.join_schema.field(*index).name(),
                            index
                        ))
                        .collect::<Vec<_>>()
                        .join(", ")
                )
            })
            .unwrap_or_default();
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => write!(
                f,
                "{}: on=[{}], match=[{}]{}{}",
                Self::static_name(),
                on,
                match_condition,
                if bounds.is_empty() {
                    String::new()
                } else {
                    format!(", bound=[{bounds}]")
                },
                projection
            ),
            DisplayFormatType::TreeRender => {
                writeln!(f, "on={on}")?;
                writeln!(f, "match={match_condition}")?;
                if !bounds.is_empty() {
                    writeln!(f, "bound={bounds}")?;
                }
                Ok(())
            }
        }
    }
}

impl ExecutionPlan for AsOfJoinExec {
    fn name(&self) -> &'static str {
        "AsOfJoinExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        self.input_distribution_requirements().into_per_child()
    }

    fn input_distribution_requirements(&self) -> InputDistributionRequirements {
        // Every left partition scans the complete broadcast right input, so
        // equality keys do not require the inputs to be co-partitioned.
        // `UnspecifiedDistribution` imposes no layout requirement; because this
        // operator uses the default `benefits_from_input_partitioning`, the
        // optimizer may still add round-robin repartitioning when it is useful.
        InputDistributionRequirements::new(vec![
            Distribution::UnspecifiedDistribution,
            Distribution::SinglePartition,
        ])
    }

    fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
        vec![
            Some(OrderingRequirements::from(self.left_ordering.clone())),
            Some(OrderingRequirements::from(self.right_ordering.clone())),
        ]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        // ASOF emits exactly one row for each left row and never reorders the
        // left input. The right input is scanned independently.
        vec![true, false]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.left, &self.right]
    }

    fn try_swapping_with_projection(
        &self,
        projection: &ProjectionExec,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        if self.projection.is_some() {
            return Ok(None);
        }
        try_embed_projection(projection, self)
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn crate::PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        let join_keys = self.on.iter().flat_map(|(left, right)| [left, right]);
        let comparisons = std::iter::once(&self.match_condition)
            .chain(self.bounds.iter())
            .flat_map(|expr| [&expr.left, &expr.right]);
        crate::apply_expression_roots(join_keys.chain(comparisons), f)
    }

    fn replace_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
        options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        validate_child_count!(self, children);
        let left = children.swap_remove(0);
        let right = children.swap_remove(0);
        match options.children_properties {
            ChildrenPropertiesMode::Keep => Ok(Arc::new(Self {
                left,
                right,
                on: self.on.clone(),
                match_condition: self.match_condition.clone(),
                bounds: Arc::clone(&self.bounds),
                bound_plan: self.bound_plan.clone(),
                join_schema: Arc::clone(&self.join_schema),
                column_indices: self.column_indices.clone(),
                projection: self.projection.clone(),
                metrics: ExecutionPlanMetricsSet::new(),
                left_ordering: self.left_ordering.clone(),
                right_ordering: self.right_ordering.clone(),
                right_fut: Default::default(),
                cache: Arc::clone(&self.cache),
            })),
            ChildrenPropertiesMode::Recompute => Ok(Arc::new(
                Self::try_new(
                    left,
                    right,
                    self.on.clone(),
                    self.match_condition.clone(),
                    self.projection.as_deref().map(<[usize]>::to_vec),
                )?
                .with_bounds(Arc::clone(&self.bounds))?,
            )),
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

    fn with_new_children_and_same_properties(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Keep),
        )
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let right_partitions = self.right.output_partitioning().partition_count();
        assert_eq_or_internal_err!(
            right_partitions,
            1,
            "AsOfJoinExec requires one right partition, found {right_partitions}"
        );
        let left_stream = self.left.execute(partition, Arc::clone(&context))?;
        let metrics = AsOfJoinMetrics::new(partition, &self.metrics);
        let parallel = self.left.output_partitioning().partition_count() > 1;
        let build = Arc::clone(&self.right_fut);
        let right = Arc::clone(&self.right);
        let (left_keys, right_keys) = self.on.iter().cloned().unzip();
        let output_schema = self.schema();
        let stream_schema = Arc::clone(&output_schema);
        let left_match = Arc::clone(&self.match_condition.left);
        let right_match = Arc::clone(&self.match_condition.right);
        let match_op = self.match_condition.op;
        let column_indices = match self.projection.as_ref() {
            Some(projection) => projection
                .iter()
                .map(|index| self.column_indices[*index].clone())
                .collect(),
            None => self.column_indices.clone(),
        };
        let bound = self
            .bound_plan
            .as_ref()
            .filter(|_| {
                column_indices
                    .iter()
                    .any(|column| column.side == JoinSide::Right)
            })
            .map(|plan| {
                BoundSearch::new(
                    Arc::clone(plan),
                    &right.schema(),
                    &context,
                    partition,
                    &self.metrics,
                )
            });
        let batch_size = context.session_config().batch_size();
        let interval = bound.as_ref().is_some_and(|b| b.plan.is_interval());
        let cursor_memory = interval.then(|| {
            Box::new(CursorMemory {
                reservation: MemoryConsumer::new("AsOfJoinCursor")
                    .register(context.memory_pool()),
                buffers: RecordBatchMemoryTracker::new(),
                peak: MetricBuilder::new(&self.metrics)
                    .peak_memory_usage("cursor_mem_used", partition),
            })
        });
        let stream = stream::once(async move {
            let mut left = InputCursor::new(
                InputBatches::Left(left_stream, cursor_memory),
                left_keys,
                left_match,
            );
            if !poll_fn(|cx| {
                left.poll_ensure_row(cx, &mut metrics.baseline.elapsed_compute().timer())
            })
            .await?
            {
                metrics.baseline.done();
                return Ok(Box::pin(EmptyRecordBatchStream::new(stream_schema))
                    as SendableRecordBatchStream);
            }
            let mut yield_after_build = false;
            let mut right_fut = build.try_once(|| {
                yield_after_build = parallel;
                let right_stream = right.execute(0, Arc::clone(&context))?;
                let reservation =
                    MemoryConsumer::new("AsOfJoinInput").register(context.memory_pool());
                Ok(collect_right_input(
                    right_stream,
                    reservation,
                    metrics.clone(),
                ))
            })?;
            let right_input = poll_fn(|cx| -> Poll<Result<_>> {
                let input = ready!(right_fut.get_shared(cx))?;
                // When the build completes synchronously, the partition that
                // started it can starve a newly woken peer while consuming its
                // buffered rows. Give that peer a chance to run.
                if yield_after_build {
                    yield_after_build = false;
                    cx.waker().wake_by_ref();
                    return Poll::Pending;
                }
                Poll::Ready(Ok(input))
            })
            .await?;
            let stream = AsOfJoinStream::new(
                Arc::clone(&stream_schema),
                left,
                InputCursor::new(
                    InputBatches::Right(Arc::clone(&right_input), interval),
                    right_keys,
                    right_match,
                ),
                match_op,
                bound,
                column_indices,
                batch_size,
                metrics,
                right_input,
            );
            // Drop the partition's reservations on error even if a caller
            // retains the failed stream.
            let batches = stream::try_unfold(stream, |mut state| async move {
                let batch = poll_fn(|cx| state.poll_next_impl(cx)).await.transpose()?;
                Ok(batch.map(|batch| (batch, state)))
            });
            Ok::<SendableRecordBatchStream, datafusion_common::DataFusionError>(Box::pin(
                RecordBatchStreamAdapter::new(stream_schema, batches),
            ))
        })
        .try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            output_schema,
            stream,
        )))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition), ChildStats::Skip]
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        // The default is fully unknown, but ASOF emits exactly one output row
        // per left row and preserves statistics for unmodified left columns.
        let left = &input_stats[0];
        let column_indices_after_projection = match self.projection.as_ref() {
            Some(projection) => projection
                .iter()
                .map(|index| self.column_indices[*index].clone())
                .collect(),
            None => self.column_indices.clone(),
        };
        let column_statistics = column_indices_after_projection
            .iter()
            .map(|column| match column.side {
                JoinSide::Left => left
                    .column_statistics
                    .get(column.index)
                    .cloned()
                    .unwrap_or_else(ColumnStatistics::new_unknown),
                JoinSide::Right | JoinSide::None => ColumnStatistics::new_unknown(),
            })
            .collect();
        Ok(Arc::new(Statistics {
            num_rows: left.num_rows,
            total_byte_size: Precision::Absent,
            column_statistics,
        }))
    }
    #[cfg(feature = "proto")]
    fn try_to_proto(
        &self,
        ctx: &crate::proto::ExecutionPlanEncodeCtx<'_>,
    ) -> Result<Option<datafusion_proto_models::protobuf::PhysicalPlanNode>> {
        use datafusion_proto_models::protobuf;
        use protobuf::physical_plan_node::PhysicalPlanType;

        // Destructure exhaustively (no `..`) so that a newly added field is a
        // compile error here instead of being silently left out of the proto.
        let Self {
            left,
            right,
            on,
            match_condition,
            bounds,
            bound_plan: _,
            projection,
            // derived from the children's schemas by `try_new` on decode
            join_schema: _,
            // derived from the children's schemas by `try_new` on decode
            column_indices: _,
            // runtime metrics, not part of the plan
            metrics: _,
            // recomputed from `on` and `match_condition.op` by `try_new`
            left_ordering: _,
            // recomputed from `on` and `match_condition.op` by `try_new`
            right_ordering: _,
            // right input collected at execution time, not part of the plan
            right_fut: _,
            // recomputed by `try_new` on decode
            cache: _,
        } = self;

        let left = ctx.encode_child(left)?;
        let right = ctx.encode_child(right)?;
        let on = on
            .iter()
            .map(|(left, right)| {
                Ok(protobuf::JoinOn {
                    left: Some(ctx.encode_expr(left)?),
                    right: Some(ctx.encode_expr(right)?),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let encode_operator = |op| -> Result<i32> {
            Ok(match op {
                Operator::Lt => protobuf::AsOfMatchOperator::Lt,
                Operator::LtEq => protobuf::AsOfMatchOperator::LtEq,
                Operator::Gt => protobuf::AsOfMatchOperator::Gt,
                Operator::GtEq => protobuf::AsOfMatchOperator::GtEq,
                op => {
                    return internal_err!(
                        "AsOfJoinExec cannot serialize unsupported match operator {op}"
                    );
                }
            }
            .into())
        };
        let join = Box::new(protobuf::AsOfJoinExecNode {
            left: Some(Box::new(left)),
            right: Some(Box::new(right)),
            on,
            left_match_expr: Some(ctx.encode_expr(&match_condition.left)?),
            right_match_expr: Some(ctx.encode_expr(&match_condition.right)?),
            match_operator: encode_operator(match_condition.op)?,
            // Proto3 repeated fields collapse an empty projection into no projection.
            projection: match projection.as_ref() {
                None => Vec::new(),
                Some(projection) if projection.is_empty() => vec![u32::MAX],
                Some(projection) => {
                    projection.iter().map(|index| *index as u32).collect()
                }
            },
        });
        let plan = match bounds.as_ref() {
            [] => PhysicalPlanType::AsOfJoin(join),
            [bound] => PhysicalPlanType::AsOfJoinWithBound(Box::new(
                protobuf::AsOfJoinWithBoundExecNode {
                    join: Some(join),
                    left_bound_expr: Some(ctx.encode_expr(&bound.left)?),
                    right_bound_expr: Some(ctx.encode_expr(&bound.right)?),
                    bound_operator: encode_operator(bound.op)?,
                },
            )),
            bounds => PhysicalPlanType::AsOfJoinWithBounds(Box::new(
                protobuf::AsOfJoinWithBoundsExecNode {
                    join: Some(join),
                    bounds: bounds
                        .iter()
                        .map(|bound| {
                            Ok(protobuf::AsOfBoundExecNode {
                                left: Some(ctx.encode_expr(&bound.left)?),
                                right: Some(ctx.encode_expr(&bound.right)?),
                                op: encode_operator(bound.op)?,
                            })
                        })
                        .collect::<Result<_>>()?,
                },
            )),
        };
        Ok(Some(protobuf::PhysicalPlanNode {
            physical_plan_type: Some(plan),
        }))
    }
}

#[cfg(feature = "proto")]
impl AsOfJoinExec {
    /// Reconstruct an [`AsOfJoinExec`] from its protobuf representation.
    pub fn try_from_proto(
        node: &datafusion_proto_models::protobuf::PhysicalPlanNode,
        ctx: &crate::proto::ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        use datafusion_proto_models::protobuf;
        use protobuf::physical_plan_node::PhysicalPlanType;

        let (asof_join, bounds) = match &node.physical_plan_type {
            Some(PhysicalPlanType::AsOfJoin(join)) => (join, vec![]),
            Some(PhysicalPlanType::AsOfJoinWithBound(node)) => {
                let protobuf::AsOfJoinWithBoundExecNode {
                    join,
                    left_bound_expr,
                    right_bound_expr,
                    bound_operator,
                } = &**node;
                let Some(join) = join else {
                    return internal_err!("AsOfJoinWithBoundExecNode requires a join");
                };
                (
                    join,
                    vec![(left_bound_expr, right_bound_expr, *bound_operator)],
                )
            }
            Some(PhysicalPlanType::AsOfJoinWithBounds(node)) => {
                let protobuf::AsOfJoinWithBoundsExecNode { join, bounds } = &**node;
                let Some(join) = join else {
                    return internal_err!("AsOfJoinWithBoundsExecNode requires a join");
                };
                if bounds.len() < 2 {
                    return internal_err!(
                        "AsOfJoinWithBoundsExecNode requires at least two bounds"
                    );
                }
                (
                    join,
                    bounds.iter().map(|b| (&b.left, &b.right, b.op)).collect(),
                )
            }
            _ => return internal_err!("PhysicalPlanNode is not an AsOfJoinExec"),
        };
        // Destructure exhaustively (no `..`) so that a newly added proto field
        // is a compile error here instead of being silently ignored.
        let protobuf::AsOfJoinExecNode {
            left,
            right,
            on,
            left_match_expr,
            right_match_expr,
            match_operator,
            projection,
        } = &**asof_join;

        let left = ctx.decode_required_child(left.as_deref(), "AsOfJoinExec", "left")?;
        let right =
            ctx.decode_required_child(right.as_deref(), "AsOfJoinExec", "right")?;
        let left_schema = left.schema();
        let right_schema = right.schema();
        let on = on
            .iter()
            .map(|pair| {
                let left = ctx.decode_required_expr(
                    pair.left.as_ref(),
                    left_schema.as_ref(),
                    "AsOfJoinExec",
                    "on.left",
                )?;
                let right = ctx.decode_required_expr(
                    pair.right.as_ref(),
                    right_schema.as_ref(),
                    "AsOfJoinExec",
                    "on.right",
                )?;
                Ok((left, right))
            })
            .collect::<Result<_>>()?;
        let left_match = ctx.decode_required_expr(
            left_match_expr.as_ref(),
            left_schema.as_ref(),
            "AsOfJoinExec",
            "left_match_expr",
        )?;
        let right_match = ctx.decode_required_expr(
            right_match_expr.as_ref(),
            right_schema.as_ref(),
            "AsOfJoinExec",
            "right_match_expr",
        )?;
        let decode_operator = |value: i32| -> Result<Operator> {
            let operator =
                protobuf::AsOfMatchOperator::try_from(value).map_err(|_| {
                    datafusion_common::internal_datafusion_err!(
                        "AsOfJoinExec: unknown AsOfMatchOperator {value}"
                    )
                })?;
            Ok(match operator {
                protobuf::AsOfMatchOperator::Lt => Operator::Lt,
                protobuf::AsOfMatchOperator::LtEq => Operator::LtEq,
                protobuf::AsOfMatchOperator::Gt => Operator::Gt,
                protobuf::AsOfMatchOperator::GtEq => Operator::GtEq,
                protobuf::AsOfMatchOperator::Unspecified => {
                    return internal_err!(
                        "AsOfJoinExec match operator must be specified"
                    );
                }
            })
        };
        let bounds = bounds
            .into_iter()
            .map(|(left, right, op)| -> Result<_> {
                Ok(AsOfMatchExpr::new(
                    ctx.decode_required_expr(
                        left.as_ref(),
                        &left_schema,
                        "AsOfJoinExec",
                        "left_bound_expr",
                    )?,
                    decode_operator(op)?,
                    ctx.decode_required_expr(
                        right.as_ref(),
                        &right_schema,
                        "AsOfJoinExec",
                        "right_bound_expr",
                    )?,
                ))
            })
            .collect::<Result<_>>()?;

        // Preserve the empty-projection sentinel written by `try_to_proto`.
        let projection = match projection.as_slice() {
            [] => None,
            [u32::MAX] => Some(Vec::new()),
            indices => Some(indices.iter().map(|index| *index as usize).collect()),
        };

        Ok(Arc::new(
            Self::try_new(
                left,
                right,
                on,
                AsOfMatchExpr::new(
                    left_match,
                    decode_operator(*match_operator)?,
                    right_match,
                ),
                projection,
            )?
            .with_bounds(bounds)?,
        ))
    }
}

type CachedKeys = Result<Arc<[ArrayRef]>, Arc<datafusion_common::DataFusionError>>;

/// Materialized right input shared by every left output partition.
struct BroadcastRightInput {
    batches: Vec<Arc<RecordBatch>>,
    interval_keys: Mutex<Vec<CachedKeys>>,
    reservation: MemoryReservation,
    peak: Gauge,
}

impl BroadcastRightInput {
    /// Interval cursors share both the result and its reservation. Only
    /// a cursor that reaches this batch needs to evaluate the keys.
    fn keys(&self, index: usize, expressions: &[PhysicalExprRef]) -> Result<CachedKeys> {
        let mut keys = self.interval_keys.lock();
        if let Some(cached) = keys.get(index) {
            return Ok(cached.clone());
        }
        assert_eq_or_internal_err!(
            keys.len(),
            index,
            "ASOF skipped an equality-key batch"
        );
        if keys.len() == keys.capacity() {
            let additional = keys.capacity().max(4);
            self.reservation
                .try_grow(additional * size_of::<CachedKeys>())?;
            keys.reserve_exact(additional);
        }
        let batch = &self.batches[index];
        let key_bytes = expressions.len() * size_of::<ArrayRef>();
        self.reservation.try_grow(key_bytes)?;
        let arrays = evaluate_keys(expressions, batch).map_err(Arc::new);
        if let Ok(arrays) = &arrays {
            let mut counter = RecordBatchMemoryCounter::new();
            counter.count_batch(batch);
            let extra = arrays
                .iter()
                .map(|array| counter.count_array(array.as_ref()))
                .sum::<usize>();
            if let Err(error) = self.reservation.try_grow(extra) {
                self.reservation.shrink(key_bytes);
                return Err(error);
            }
        } else {
            self.reservation.shrink(key_bytes);
        }
        self.peak.set_max(self.reservation.size());
        keys.push(arrays.clone());
        Ok(arrays)
    }
}

async fn collect_right_input(
    mut input: SendableRecordBatchStream,
    reservation: MemoryReservation,
    metrics: AsOfJoinMetrics,
) -> Result<BroadcastRightInput> {
    let mut memory_counter = RecordBatchMemoryCounter::new();
    let mut batches = Vec::new();
    while let Some(batch) = input.try_next().await? {
        if batch.num_rows() == 0 {
            continue;
        }
        reservation.try_grow(memory_counter.count_batch(&batch))?;
        metrics.build_mem_used.set_max(reservation.size());
        batches.push(Arc::new(batch));
    }
    Ok(BroadcastRightInput {
        batches,
        interval_keys: Mutex::default(),
        reservation,
        peak: metrics.build_mem_used,
    })
}

/// Last eligible right row for the current left equality group.
///
/// The row and its evaluated keys survive right batch changes and output
/// flushes. It belongs to the join state rather than `InputCursor` because its
/// validity also depends on the current left equality group.
struct Candidate {
    position: RightPosition,
    /// Evaluated equality keys retained when the right cursor changes batches.
    key_arrays: Arc<[ArrayRef]>,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct RightPosition {
    batch_index: usize,
    row: usize,
}

impl RightPosition {
    fn rows_through(self, end: Self, batches: &[Arc<RecordBatch>]) -> usize {
        batches[self.batch_index..end.batch_index]
            .iter()
            .map(|batch| batch.num_rows())
            .sum::<usize>()
            + end.row
            + 1
            - self.row
    }

    fn through(
        self,
        end: Self,
        batches: &[Arc<RecordBatch>],
    ) -> impl Iterator<Item = Self> + '_ {
        (self.batch_index..=end.batch_index).flat_map(move |batch_index| {
            let start = if batch_index == self.batch_index {
                self.row
            } else {
                0
            };
            let stop = if batch_index == end.batch_index {
                end.row + 1
            } else {
                batches[batch_index].num_rows()
            };
            (start..stop).map(move |row| Self { batch_index, row })
        })
    }

    fn compare_bytes(
        self,
        batches: &[Arc<RecordBatch>],
        column: usize,
        other: &dyn Array,
        row: usize,
    ) -> Ordering {
        compare_bytes(
            batches[self.batch_index].column(column),
            self.row,
            other,
            row,
        )
    }
}

fn exact_bound(array: &dyn Array, row: usize) -> i128 {
    macro_rules! value {
        ($ty:ty) => {
            i128::from(array.as_primitive::<$ty>().value(row))
        };
    }
    downcast_integer! {
        array.data_type() => (value),
        DataType::Boolean => i128::from(array.as_boolean().value(row)),
        DataType::Duration(TimeUnit::Second) => value!(DurationSecondType),
        DataType::Duration(TimeUnit::Millisecond) => value!(DurationMillisecondType),
        DataType::Duration(TimeUnit::Microsecond) => value!(DurationMicrosecondType),
        DataType::Duration(TimeUnit::Nanosecond) => value!(DurationNanosecondType),
        DataType::Decimal32(_, _) => value!(Decimal32Type),
        DataType::Decimal64(_, _) => value!(Decimal64Type),
        DataType::Decimal128(_, _) => value!(Decimal128Type),
        ty => downcast_temporal! {
            ty => (value),
            _ => unreachable!("with_bound validated {ty}"),
        },
    }
}

fn compare_bytes(
    array: &dyn Array,
    index: usize,
    other: &dyn Array,
    row: usize,
) -> Ordering {
    use arrow::compute::kernels::cmp::compare_byte_view;

    match array.data_type() {
        DataType::Utf8 => array
            .as_string::<i32>()
            .value(index)
            .cmp(other.as_string::<i32>().value(row)),
        DataType::LargeUtf8 => array
            .as_string::<i64>()
            .value(index)
            .cmp(other.as_string::<i64>().value(row)),
        DataType::Binary => array
            .as_binary::<i32>()
            .value(index)
            .cmp(other.as_binary::<i32>().value(row)),
        DataType::LargeBinary => array
            .as_binary::<i64>()
            .value(index)
            .cmp(other.as_binary::<i64>().value(row)),
        DataType::FixedSizeBinary(_) => array
            .as_fixed_size_binary()
            .value(index)
            .cmp(other.as_fixed_size_binary().value(row)),
        DataType::Utf8View => {
            compare_byte_view(array.as_string_view(), index, other.as_string_view(), row)
        }
        DataType::BinaryView => {
            compare_byte_view(array.as_binary_view(), index, other.as_binary_view(), row)
        }
        ty => unreachable!("expected a byte column, found {ty}"),
    }
}

// The broadcast input owns the byte buffers even after the cursor advances.
// A partition only needs to reserve space for the row positions.
enum BoundCandidates {
    Exact(CandidateList<(i128, RightPosition)>),
    Bytes(CandidateList<RightPosition>),
    Interval(Box<IntervalSearch>),
}

struct CandidateList<T> {
    rows: Vec<T>,
    reservation: MemoryReservation,
    peak_memory: Gauge,
}

impl<T> CandidateList<T> {
    fn new(reservation: MemoryReservation, peak_memory: Gauge) -> Self {
        Self {
            rows: Vec::new(),
            reservation,
            peak_memory,
        }
    }

    fn insert(&mut self, row: T, superseded: impl Fn(&T) -> bool) -> Result<()> {
        while self.rows.last().is_some_and(&superseded) {
            self.rows.pop();
        }
        self.push(row)
    }

    fn grow(&mut self, additional: usize) -> Result<()> {
        debug_assert_eq!(self.rows.len(), self.rows.capacity());
        if self.rows.len().saturating_add(additional)
            > isize::MAX as usize / size_of::<T>()
        {
            return resources_err!("ASOF candidate list exceeds the allocation limit");
        }
        self.reservation.try_grow(additional * size_of::<T>())?;
        self.rows.reserve_exact(additional);
        self.peak_memory.set_max(self.reservation.size());
        Ok(())
    }

    fn push(&mut self, row: T) -> Result<()> {
        if self.rows.len() == self.rows.capacity() {
            self.grow(self.rows.capacity().max(4))?;
        }
        self.rows.push(row);
        Ok(())
    }

    fn nearest(&self, eligible: impl Fn(&T) -> bool) -> Option<&T> {
        let end = self.rows.partition_point(eligible);
        self.rows[..end].last()
    }
}

/// All partitions use the same resolved endpoints. Only candidate rows vary.
#[derive(Debug)]
struct BoundPlan {
    right: usize,
    lower: Vec<(usize, Operator)>,
    upper: Vec<(usize, Operator)>,
}

impl BoundPlan {
    fn is_interval(&self) -> bool {
        !self.lower.is_empty() && !self.upper.is_empty()
    }

    fn one_sided(&self) -> &[(usize, Operator)] {
        if self.upper.is_empty() {
            &self.lower
        } else {
            &self.upper
        }
    }
}

/// For `left.limit > right.value`, a newer value of 3 supersedes every older
/// value >= 3. Any request that accepts the older row also accepts the newer
/// one. The surviving values increase strictly in scan order, so the last
/// eligible row is at the end of a prefix. Lower bounds reverse the value order.
///
/// Each row enters and leaves the list at most once. With two endpoints
/// neither value can supersede the other. See [`IntervalIndex`].
struct BoundSearch {
    plan: Arc<BoundPlan>,
    candidates: BoundCandidates,
}

impl BoundSearch {
    fn new(
        plan: Arc<BoundPlan>,
        schema: &Schema,
        context: &TaskContext,
        partition: usize,
        metrics: &ExecutionPlanMetricsSet,
    ) -> Self {
        let ty = schema.field(plan.right).data_type();
        let reservation =
            MemoryConsumer::new("AsOfJoinCandidates").register(context.memory_pool());
        let peak = MetricBuilder::new(metrics)
            .peak_memory_usage("candidate_mem_used", partition);
        let candidates = if plan.is_interval() {
            BoundCandidates::Interval(Box::new(IntervalSearch {
                first_unindexed: None,
                repeated: None,
                rescan_savings: 0,
                index: IntervalIndex {
                    nodes: CandidateList::new(reservation, peak),
                    root: None,
                    scratch_peak: MetricBuilder::new(metrics)
                        .peak_memory_usage("interval_sort_mem_used", partition),
                },
            }))
        } else if ty.is_string() || ty.is_binary() {
            BoundCandidates::Bytes(CandidateList::new(reservation, peak))
        } else {
            BoundCandidates::Exact(CandidateList::new(reservation, peak))
        };
        Self { plan, candidates }
    }

    fn clear(&mut self, left: &mut InputCursor) {
        match &mut self.candidates {
            BoundCandidates::Exact(list) => list.rows.clear(),
            BoundCandidates::Bytes(list) => list.rows.clear(),
            BoundCandidates::Interval(index) => index.clear(left),
        }
    }

    fn insert(
        &mut self,
        right: &InputCursor,
        candidate: RightPosition,
        input: &BroadcastRightInput,
    ) -> Result<()> {
        let Some(array) = right.bound_column(self.plan.right) else {
            return Ok(());
        };
        let superseded = |order: Ordering| {
            if !self.plan.upper.is_empty() {
                order.is_ge()
            } else {
                order.is_le()
            }
        };
        match &mut self.candidates {
            BoundCandidates::Exact(list) => {
                let value = exact_bound(array, right.row);
                list.insert((value, candidate), |(older, _)| {
                    superseded(older.cmp(&value))
                })
            }
            BoundCandidates::Bytes(list) => list.insert(candidate, |older| {
                superseded(older.compare_bytes(
                    &input.batches,
                    self.plan.right,
                    array,
                    right.row,
                ))
            }),
            BoundCandidates::Interval(index) => {
                index.observe(candidate, array);
                Ok(())
            }
        }
    }

    fn tightest<T>(
        limits: &[(usize, Operator)],
        value: impl Fn(usize) -> Option<T>,
        compare: impl Fn(&T, &T) -> Ordering,
    ) -> Option<(T, Operator)> {
        let (&(column, mut op), rest) = limits.split_first()?;
        let mut limit = value(column)?;
        for &(column, next_op) in rest {
            let next = value(column)?;
            // The current endpoint fails the new test exactly when the new
            // limit is tighter or the values tie and the new test is strict.
            if !is_eligible(next_op, compare(&limit, &next)) {
                limit = next;
                op = next_op;
            }
        }
        Some((limit, op))
    }

    fn nearest(
        &mut self,
        left: &mut InputCursor,
        last: RightPosition,
        input: &BroadcastRightInput,
    ) -> Result<Option<RightPosition>> {
        match &mut self.candidates {
            BoundCandidates::Exact(list) => {
                let Some((limit, op)) = Self::tightest(
                    self.plan.one_sided(),
                    |column| Some(exact_bound(left.bound_column(column)?, left.row)),
                    i128::cmp,
                ) else {
                    return Ok(None);
                };
                Ok(list
                    .nearest(|(v, _)| is_eligible(op, v.cmp(&limit)))
                    .map(|(_, row)| *row))
            }
            BoundCandidates::Bytes(list) => {
                let Some((array, op)) = Self::tightest(
                    self.plan.one_sided(),
                    |column| left.bound_column(column),
                    |a, b| compare_bytes(*a, left.row, *b, left.row),
                ) else {
                    return Ok(None);
                };
                Ok(list
                    .nearest(|row| {
                        is_eligible(
                            op,
                            row.compare_bytes(
                                &input.batches,
                                self.plan.right,
                                array,
                                left.row,
                            ),
                        )
                    })
                    .copied())
            }
            BoundCandidates::Interval(index) => {
                index.search(left, last, &self.plan, &input.batches)
            }
        }
    }
}

fn compare_bounds(a: &dyn Array, i: usize, b: &dyn Array, j: usize) -> Ordering {
    if a.data_type().is_string() || a.data_type().is_binary() {
        compare_bytes(a, i, b, j)
    } else {
        exact_bound(a, i).cmp(&exact_bound(b, j))
    }
}

/// A fixed interval needs only its latest eligible row. Keep the request
/// batch alive so byte limits can refer to its buffers across output batches.
struct RepeatedInterval {
    batch: Arc<RecordBatch>,
    row: usize,
    endpoints: [(usize, Operator); 2],
    winner: Option<RightPosition>,
}

impl RepeatedInterval {
    fn contains(&self, reading: &dyn Array, row: usize) -> bool {
        self.endpoints.iter().all(|&(column, op)| {
            is_eligible(
                op,
                compare_bounds(reading, row, self.batch.column(column), self.row),
            )
        })
    }

    fn matches(
        &self,
        batch: &RecordBatch,
        row: usize,
        endpoints: [(usize, Operator); 2],
    ) -> bool {
        self.endpoints
            .iter()
            .zip(endpoints)
            .all(|(&(previous, op), (next, next_op))| {
                op == next_op
                    && compare_bounds(
                        self.batch.column(previous),
                        self.row,
                        batch.column(next),
                        row,
                    )
                    .is_eq()
            })
    }
}

/// A changed interval may admit a row the previous one rejected.
/// The index covers a prefix of the time-eligible rows. Newer rows
/// update the winner but stay outside the index until rescanning them
/// would cost more than indexing them.
struct IntervalSearch {
    first_unindexed: Option<RightPosition>,
    repeated: Option<RepeatedInterval>,
    rescan_savings: usize,
    index: IntervalIndex,
}

/// An AVL tree ordered by reading, with one entry per distinct value. The
/// latest scan position in a subtree wins over all its earlier rows, even
/// for descending time or tied timestamps.
struct IntervalIndex {
    nodes: CandidateList<IntervalNode>,
    scratch_peak: Gauge,
    root: Option<NonZeroUsize>,
}

struct IntervalNode {
    row: RightPosition,
    latest: RightPosition,
    children: [Option<NonZeroUsize>; 2],
    height: usize,
}

// One-based links keep each optional child in one machine word.
impl Index<NonZeroUsize> for IntervalIndex {
    type Output = IntervalNode;

    fn index(&self, link: NonZeroUsize) -> &Self::Output {
        &self.nodes.rows[link.get() - 1]
    }
}

impl IndexMut<NonZeroUsize> for IntervalIndex {
    fn index_mut(&mut self, link: NonZeroUsize) -> &mut Self::Output {
        &mut self.nodes.rows[link.get() - 1]
    }
}

impl IntervalIndex {
    fn clear(&mut self) {
        self.root = None;
        self.nodes.rows = Vec::new();
        self.nodes.reservation.free();
    }

    fn extend(
        &mut self,
        first: RightPosition,
        last: RightPosition,
        column: usize,
        batches: &[Arc<RecordBatch>],
    ) -> Result<()> {
        let positions = first.through(last, batches).filter(|position| {
            batches[position.batch_index]
                .column(column)
                .is_valid(position.row)
        });
        let compare = |a: &RightPosition, b: &RightPosition| {
            compare_bounds(
                batches[a.batch_index].column(column),
                a.row,
                batches[b.batch_index].column(column),
                b.row,
            )
        };
        if self.root.is_some() {
            for position in positions {
                self.insert(position, |other| compare(&position, &other))?;
            }
            return Ok(());
        }

        // The first build can construct a balanced tree directly.
        let mut sorted = CandidateList::new(
            self.nodes.reservation.new_empty(),
            self.scratch_peak.clone(),
        );
        for position in positions {
            sorted.push(position)?;
        }
        // Dedup keeps the first position for a value. The latest row wins.
        sorted
            .rows
            .sort_unstable_by(|a, b| compare(a, b).then_with(|| b.cmp(a)));
        sorted.rows.dedup_by(|a, b| compare(a, b).is_eq());
        self.nodes.grow(sorted.rows.len())?;
        self.root = self.build_balanced(&sorted.rows)?;
        Ok(())
    }

    fn append(
        &mut self,
        row: RightPosition,
        children: [Option<NonZeroUsize>; 2],
    ) -> Result<NonZeroUsize> {
        if self.nodes.rows.len() == self.nodes.rows.capacity() {
            // Limit spare capacity to the cost of one sort position per
            // distinct value. Large groups can grow after a small build.
            let spare = self.nodes.rows.len() * size_of::<RightPosition>();
            self.nodes
                .grow((spare / size_of::<IntervalNode>()).max(1))?;
        }
        self.nodes.rows.push(IntervalNode {
            row,
            latest: row,
            children,
            height: 1,
        });
        Ok(NonZeroUsize::new(self.nodes.rows.len()).expect("just appended a node"))
    }

    fn height(&self, root: Option<NonZeroUsize>) -> usize {
        root.map_or(0, |i| self[i].height)
    }

    fn refresh(&mut self, root: NonZeroUsize) {
        let [left, right] = self[root].children;
        let height = 1 + self.height(left).max(self.height(right));
        let latest = [left, right]
            .into_iter()
            .flatten()
            .map(|i| self[i].latest)
            .fold(self[root].row, RightPosition::max);
        self[root].height = height;
        self[root].latest = latest;
    }

    fn rotate(&mut self, root: NonZeroUsize, side: usize) -> NonZeroUsize {
        let child = self[root].children[side].expect("taller child");
        self[root].children[side] = self[child].children[1 - side];
        self[child].children[1 - side] = Some(root);
        self.refresh(root);
        self.refresh(child);
        child
    }

    fn insert(
        &mut self,
        row: RightPosition,
        compare: impl Fn(RightPosition) -> Ordering,
    ) -> Result<()> {
        self.root = Some(self.insert_at(self.root, row, &compare)?);
        Ok(())
    }

    fn insert_at(
        &mut self,
        root: Option<NonZeroUsize>,
        row: RightPosition,
        compare: &impl Fn(RightPosition) -> Ordering,
    ) -> Result<NonZeroUsize> {
        let Some(root) = root else {
            return self.append(row, [None; 2]);
        };
        // Every update arrives later than both subtrees.
        self[root].latest = row;
        let side = match compare(self[root].row) {
            Ordering::Less => 0,
            Ordering::Greater => 1,
            Ordering::Equal => {
                self[root].row = row;
                return Ok(root);
            }
        };
        let children = self[root].children;
        let child = self.insert_at(children[side], row, compare)?;
        self[root].children[side] = Some(child);
        let height = self[child].height;
        if height > self.height(children[1 - side]) + 1 {
            let grandchildren = self[child].children;
            if self.height(grandchildren[1 - side]) > self.height(grandchildren[side]) {
                self[root].children[side] = Some(self.rotate(child, 1 - side));
            }
            return Ok(self.rotate(root, side));
        }
        self[root].height = self[root].height.max(height + 1);
        Ok(root)
    }

    fn build_balanced(
        &mut self,
        sorted: &[RightPosition],
    ) -> Result<Option<NonZeroUsize>> {
        if sorted.is_empty() {
            return Ok(None);
        }
        let mid = sorted.len() / 2;
        let row = sorted[mid];
        let left = self.build_balanced(&sorted[..mid])?;
        let right = self.build_balanced(&sorted[mid + 1..])?;
        let root = self.append(row, [left, right])?;
        self.refresh(root);
        Ok(Some(root))
    }

    fn nearest(
        &self,
        endpoints: [(usize, Operator); 2],
        eligible: impl Fn(RightPosition, (usize, Operator)) -> bool,
    ) -> Option<RightPosition> {
        let mut current = self.root;
        while let Some(i) = current {
            let node = &self[i];
            if !eligible(node.row, endpoints[0]) {
                current = node.children[1];
            } else if !eligible(node.row, endpoints[1]) {
                current = node.children[0];
            } else {
                // Below this split, only one endpoint can exclude a row.
                // A passing node includes its whole subtree toward the split.
                let mut best = node.row;
                for (side, limit) in endpoints.into_iter().enumerate() {
                    let mut child = node.children[side];
                    while let Some(i) = child {
                        let next = &self[i];
                        if eligible(next.row, limit) {
                            best = best.max(next.row);
                            if let Some(inner) = next.children[1 - side] {
                                best = best.max(self[inner].latest);
                            }
                            child = next.children[side];
                        } else {
                            child = next.children[1 - side];
                        }
                    }
                }
                return Some(best);
            }
        }
        None
    }
}

impl IntervalSearch {
    fn release_request(&mut self, left: &mut InputCursor) {
        if let Some(interval) = self.repeated.take()
            && let InputBatches::Left(_, Some(memory)) = &mut left.input
        {
            memory
                .reservation
                .shrink(memory.buffers.uncount_batch(&interval.batch));
        }
    }

    fn clear(&mut self, left: &mut InputCursor) {
        self.release_request(left);
        self.first_unindexed = None;
        self.rescan_savings = 0;
        self.index.clear();
    }

    fn observe(&mut self, position: RightPosition, value: &dyn Array) {
        self.first_unindexed.get_or_insert(position);
        if let Some(interval) = &mut self.repeated
            && interval.contains(value, position.row)
        {
            interval.winner = Some(position);
        }
    }

    fn search(
        &mut self,
        left: &mut InputCursor,
        last: RightPosition,
        plan: &BoundPlan,
        batches: &[Arc<RecordBatch>],
    ) -> Result<Option<RightPosition>> {
        if self.first_unindexed.is_none() && self.index.root.is_none() {
            return Ok(None);
        }
        let batch = left.batch.as_ref().expect("request is present");
        let endpoint = |limits: &[(usize, Operator)]| {
            BoundSearch::tightest(
                limits,
                |column| left.bound_column(column).map(|_| column),
                |a, b| {
                    compare_bounds(batch.column(*a), left.row, batch.column(*b), left.row)
                },
            )
        };
        let (Some(lo), Some(hi)) = (endpoint(&plan.lower), endpoint(&plan.upper)) else {
            return Ok(None);
        };
        if let Some(previous) = &self.repeated {
            if previous.matches(batch, left.row, [lo, hi]) {
                return Ok(previous.winner);
            }
            if let Some(first) = self.first_unindexed {
                // Each endpoint would still need a search path. Count
                // only the visits saved by indexing the suffix, allowing
                // for the extra depth of a larger tree.
                let suffix = first.rows_through(last, batches);
                let indexed = self.index.nodes.rows.len();
                let rows = indexed + suffix;
                let path = |n: usize| (usize::BITS - n.leading_zeros()) as usize;
                let extra_depth = path(rows) - path(indexed);
                self.rescan_savings =
                    self.rescan_savings.saturating_add(suffix - extra_depth);
                // Budget about log2(rows) comparisons per new reading
                // for the initial sort or subsequent insertions.
                if self.rescan_savings > suffix.saturating_mul(path(rows) - 1) {
                    self.index.extend(first, last, plan.right, batches)?;
                    self.first_unindexed = None;
                    self.rescan_savings = 0;
                }
            }
        }
        let winner = self.index.nearest([lo, hi], |row, (column, op)| {
            is_eligible(
                op,
                compare_bounds(
                    batches[row.batch_index].column(plan.right),
                    row.row,
                    batch.column(column),
                    left.row,
                ),
            )
        });
        if let Some(interval) = &mut self.repeated
            && Arc::ptr_eq(&interval.batch, batch)
        {
            interval.row = left.row;
            interval.endpoints = [lo, hi];
            interval.winner = winner;
        } else {
            self.release_request(left);
            let batch = left.batch.as_ref().expect("request is present");
            if let InputBatches::Left(_, Some(memory)) = &mut left.input {
                memory.buffers.count_batch(batch);
            }
            self.repeated = Some(RepeatedInterval {
                batch: Arc::clone(batch),
                row: left.row,
                endpoints: [lo, hi],
                winner,
            });
        }
        let Some(first) = self.first_unindexed else {
            return Ok(winner);
        };
        // A match in the suffix is later in scan order than every
        // indexed position, including ties and descending time.
        let interval = self.repeated.as_mut().expect("saved request");
        for position in first.through(last, batches) {
            let value = batches[position.batch_index].column(plan.right);
            if value.is_valid(position.row) && interval.contains(value, position.row) {
                interval.winner = Some(position);
            }
        }
        Ok(interval.winner)
    }
}

fn evaluate_keys(
    keys: &[PhysicalExprRef],
    batch: &RecordBatch,
) -> Result<Arc<[ArrayRef]>> {
    keys.iter()
        .map(|expr| expr.evaluate(batch)?.into_array(batch.num_rows()))
        .collect()
}

struct CursorMemory {
    reservation: MemoryReservation,
    buffers: RecordBatchMemoryTracker,
    peak: Gauge,
}

enum InputBatches {
    Left(SendableRecordBatchStream, Option<Box<CursorMemory>>),
    Right(Arc<BroadcastRightInput>, bool),
}

/// Cursor over one ordered input stream.
///
/// Expressions are evaluated once per non-empty batch. `batch_index` changes
/// whenever a new batch is loaded so comparators cannot retain stale arrays.
struct InputCursor {
    /// Remaining input batches.
    input: InputBatches,
    /// Equality expressions evaluated for each batch.
    key_exprs: Vec<PhysicalExprRef>,
    /// Ordered match expression evaluated for each batch.
    match_expr: PhysicalExprRef,
    /// Current non-empty batch.
    batch: Option<Arc<RecordBatch>>,
    /// Evaluated equality-key arrays for `batch`.
    key_arrays: Arc<[ArrayRef]>,
    /// Rows whose equality keys are all non-NULL.
    key_validity: Option<NullBuffer>,
    /// Evaluated and normalized match values for `batch`.
    match_array: Option<ArrayRef>,
    /// Logical NULLs cached separately so row checks avoid constructing
    /// `ScalarValue`s and still handle nested representations such as dictionaries.
    match_validity: Option<NullBuffer>,
    /// On the right this indexes the shared batches directly.
    batch_index: usize,
    next_batch: usize,
    /// Current row within `batch`.
    row: usize,
    /// Whether the input stream has returned EOF.
    eof: bool,
}

impl InputCursor {
    fn new(
        input: InputBatches,
        key_exprs: Vec<PhysicalExprRef>,
        match_expr: PhysicalExprRef,
    ) -> Self {
        Self {
            input,
            key_exprs,
            match_expr,
            batch: None,
            key_arrays: Arc::from([]),
            key_validity: None,
            match_array: None,
            match_validity: None,
            batch_index: 0,
            next_batch: 0,
            row: 0,
            eof: false,
        }
    }

    fn poll_ensure_row(
        &mut self,
        cx: &mut Context<'_>,
        timer: &mut ScopedTimerGuard<'_>,
    ) -> Poll<Result<bool>> {
        loop {
            if let Some(batch) = &self.batch
                && self.row < batch.num_rows()
            {
                return Poll::Ready(Ok(true));
            }
            if let InputBatches::Left(_, Some(memory)) = &mut self.input
                && let Some(batch) = &self.batch
            {
                memory
                    .reservation
                    .shrink(memory.buffers.uncount_batch(batch));
            }
            self.batch = None;
            self.key_arrays = Arc::from([]);
            self.key_validity = None;
            self.match_array = None;
            self.match_validity = None;
            self.row = 0;
            if self.eof {
                return Poll::Ready(Ok(false));
            }
            let batch = match &mut self.input {
                InputBatches::Left(stream, memory) => {
                    timer.stop();
                    let next = ready!(stream.poll_next_unpin(cx));
                    timer.restart();
                    let Some(batch) = next.transpose()? else {
                        self.eof = true;
                        return Poll::Ready(Ok(false));
                    };
                    if batch.num_rows() == 0 {
                        continue;
                    }
                    if let Some(memory) = memory {
                        memory
                            .reservation
                            .try_grow(memory.buffers.count_batch(&batch))?;
                        memory.peak.set_max(memory.reservation.size());
                    }
                    Arc::new(batch)
                }
                InputBatches::Right(input, _) => {
                    let Some(batch) = input.batches.get(self.next_batch) else {
                        self.eof = true;
                        return Poll::Ready(Ok(false));
                    };
                    Arc::clone(batch)
                }
            };
            self.batch_index = self.next_batch;
            self.next_batch += 1;
            let key_arrays = match &self.input {
                InputBatches::Right(input, true) if !self.key_exprs.is_empty() => input
                    .keys(self.batch_index, &self.key_exprs)?
                    .map_err(datafusion_common::DataFusionError::Shared)?,
                _ => evaluate_keys(&self.key_exprs, &batch)?,
            };
            self.key_validity =
                matchable_join_keys(&key_arrays, NullEquality::NullEqualsNothing);
            self.key_arrays = key_arrays;
            let match_array = self
                .match_expr
                .evaluate(&batch)?
                .into_array(batch.num_rows())?;
            self.match_validity = match_array.logical_nulls();
            // Arrow's comparator distinguishes -0.0 from +0.0, while SQL does
            // not. Normalizing once here is cheaper than fixing every row-level
            // comparison and lets the cached comparator use the arrays directly.
            self.match_array = Some(float_semantics::normalize(match_array));
            self.batch = Some(batch);
        }
    }

    fn group_has_null(&self) -> bool {
        self.key_validity
            .as_ref()
            .is_some_and(|validity| validity.is_null(self.row))
    }

    fn match_is_null(&self) -> bool {
        self.match_validity
            .as_ref()
            .is_some_and(|validity| validity.is_null(self.row))
    }

    fn bound_column(&self, column: usize) -> Option<&dyn Array> {
        let array = self.batch.as_ref()?.column(column);
        array.is_valid(self.row).then_some(array.as_ref())
    }

    fn advance(&mut self) {
        self.row += 1;
    }
}

#[derive(Clone)]
struct AsOfJoinMetrics {
    /// Standard output-row and elapsed-compute metrics.
    baseline: BaselineMetrics,
    /// Peak bytes retained for the shared right input.
    ///
    /// `peak_memory_usage` records this as `MetricValue::PeakMemoryUsage`; `Gauge`
    /// is the handle used to update that metric.
    build_mem_used: Gauge,
}

impl AsOfJoinMetrics {
    fn new(partition: usize, metrics: &ExecutionPlanMetricsSet) -> Self {
        Self {
            baseline: BaselineMetrics::new(metrics, partition),
            build_mem_used: MetricBuilder::new(metrics)
                .peak_memory_usage("build_mem_used", partition),
        }
    }
}

/// Row references accumulated for the next output batch.
///
/// For right output, `None` represents NULL padding for an unmatched left row.
/// For example, indices `[Some((0, 2)), None, Some((1, 0))]` select row 2 from
/// the first source batch, a NULL, and row 0 from the second source batch.
#[derive(Default)]
struct PendingRows {
    /// Distinct source batches referenced by `indices`. `Arc` keeps per-row
    /// clones O(1) and provides stable identity for deduplication.
    sources: Vec<Arc<RecordBatch>>,
    /// Each side numbers non-empty batches in scan order.
    source_by_id: HashMap<usize, usize>,
    /// Per-output-row `(source, row)` references or NULL padding.
    indices: Vec<Option<(usize, usize)>>,
}

impl PendingRows {
    fn len(&self) -> usize {
        self.indices.len()
    }

    fn is_empty(&self) -> bool {
        self.indices.is_empty()
    }

    fn push_source(
        &mut self,
        id: usize,
        row: usize,
        batch: impl FnOnce() -> Arc<RecordBatch>,
    ) {
        let source = *self.source_by_id.entry(id).or_insert_with(|| {
            let source = self.sources.len();
            self.sources.push(batch());
            source
        });
        self.indices.push(Some((source, row)));
    }

    fn push_null(&mut self) {
        self.indices.push(None);
    }

    fn materialize_column(
        &self,
        source_column: usize,
        data_type: &DataType,
        interleave_indices: &mut Vec<(usize, usize)>,
    ) -> Result<ArrayRef> {
        if self.indices.is_empty() {
            return internal_err!("ASOF output materialization has no pending rows");
        }

        if self.sources.len() == 1
            && self.indices.iter().all(Option::is_some)
            && let Some((0, first_row)) = self.indices[0]
            && self
                .indices
                .iter()
                .enumerate()
                .all(|(offset, index)| *index == Some((0, first_row + offset)))
        {
            return Ok(self.sources[0]
                .column(source_column)
                .slice(first_row, self.indices.len()));
        }

        let has_null = self.indices.iter().any(Option::is_none);
        let null_array = has_null.then(|| new_null_array(data_type, 1));
        let mut source_arrays: Vec<&dyn Array> =
            Vec::with_capacity(self.sources.len() + usize::from(has_null));
        if let Some(null_array) = &null_array {
            source_arrays.push(null_array.as_ref());
        }
        source_arrays.extend(
            self.sources
                .iter()
                .map(|batch| batch.column(source_column).as_ref()),
        );
        let source_offset = usize::from(has_null);
        interleave_indices.clear();
        interleave_indices.extend(self.indices.iter().map(|index| match index {
            Some((source, row)) => (source + source_offset, *row),
            None => (0, 0),
        }));
        interleave(&source_arrays, interleave_indices).map_err(Into::into)
    }

    fn clear(&mut self) {
        self.sources.clear();
        self.source_by_id.clear();
        self.indices.clear();
    }
}

/// Per-left-partition state for the monotonic ASOF scan.
///
/// For left rows `(A, 4), (A, 7)` and right rows `(A, 2), (A, 6)`, the
/// candidate advances from `(A, 2)` to `(A, 6)` without rewinding the right
/// cursor. Cursors and the candidate survive input batch changes and output
/// flushes; a change of equality group clears the candidate before reuse.
///
/// The hot path avoids materializing scalar values: expressions are evaluated
/// once per batch, comparators are cached by batch identity, and both cursors
/// only move forward. Input batches and evaluated arrays remain shared through
/// `Arc`; output can therefore use a zero-copy slice when its rows are contiguous.
struct AsOfJoinStream {
    /// Output schema used when pending row references are materialized.
    schema: SchemaRef,
    /// Cursor over the current left partition.
    left: InputCursor,
    /// Independent cursor over the shared, ordered right input.
    right: InputCursor,
    /// Retains the shared right batches and their memory reservation.
    right_input: Arc<BroadcastRightInput>,
    /// Validated ordered match operator.
    op: Operator,
    /// Projected output columns and their input sides.
    column_indices: Vec<ColumnIndex>,
    /// Whether any projected column needs a right row reference.
    projects_right: bool,
    /// Last time-eligible row, also used to detect equality-group changes.
    candidate: Option<Candidate>,
    bound: Option<BoundSearch>,
    /// Equality-key ordering shared by the comparator caches.
    group_sort_options: Vec<SortOptions>,
    /// Cached comparator for the current right and left input batches.
    input_group_comparator: Option<(usize, usize, JoinKeyComparator)>,
    /// Cached comparator for the candidate and current left batches.
    candidate_group_comparator: Option<(usize, usize, JoinKeyComparator)>,
    /// Cached match-key comparator for the current right and left batches.
    /// Building it performs type dispatch, so doing so once per batch pair avoids
    /// repeating that work for every candidate comparison.
    input_match_comparator: Option<(usize, usize, DynComparator)>,
    /// Left row references accumulated for the next output batch.
    pending_left: PendingRows,
    /// Matched right row references, aligned with `pending_left`.
    pending_right: PendingRows,
    /// Maximum number of pending rows before an output flush.
    batch_size: usize,
    metrics: AsOfJoinMetrics,
}

impl AsOfJoinStream {
    #[expect(clippy::too_many_arguments)]
    fn new(
        schema: SchemaRef,
        left: InputCursor,
        right: InputCursor,
        op: Operator,
        bound: Option<BoundSearch>,
        column_indices: Vec<ColumnIndex>,
        batch_size: usize,
        metrics: AsOfJoinMetrics,
        right_input: Arc<BroadcastRightInput>,
    ) -> Self {
        let group_sort_options = vec![
            SortOptions {
                descending: false,
                nulls_first: true,
            };
            left.key_exprs.len()
        ];
        Self {
            pending_left: PendingRows::default(),
            pending_right: PendingRows::default(),
            schema,
            left,
            right,
            right_input,
            op,
            projects_right: column_indices
                .iter()
                .any(|column| column.side == JoinSide::Right),
            column_indices,
            candidate: None,
            bound,
            group_sort_options,
            input_group_comparator: None,
            candidate_group_comparator: None,
            input_match_comparator: None,
            batch_size: batch_size.max(1),
            metrics,
        }
    }

    fn compare_input_groups(&mut self) -> Result<Ordering> {
        if self.group_sort_options.is_empty() {
            return Ok(Ordering::Equal);
        }
        let right_batch_id = self.right.batch_index;
        let left_batch_id = self.left.batch_index;
        if self
            .input_group_comparator
            .as_ref()
            .is_none_or(|(right, left, _)| {
                *right != right_batch_id || *left != left_batch_id
            })
        {
            let comparator = JoinKeyComparator::new(
                self.right.key_arrays.as_ref(),
                self.left.key_arrays.as_ref(),
                &self.group_sort_options,
                NullEquality::NullEqualsNothing,
            )?;
            self.input_group_comparator =
                Some((right_batch_id, left_batch_id, comparator));
        }
        let (_, _, comparator) = self
            .input_group_comparator
            .as_ref()
            .expect("ASOF input group comparator must be initialized");
        Ok(comparator.compare(self.right.row, self.left.row))
    }

    fn candidate_is_other_group(&mut self) -> Result<bool> {
        let Some(candidate) = &self.candidate else {
            return Ok(false);
        };
        if self.group_sort_options.is_empty() {
            return Ok(false);
        }
        let candidate_batch_id = candidate.position.batch_index;
        let left_batch_id = self.left.batch_index;
        if self
            .candidate_group_comparator
            .as_ref()
            .is_none_or(|(candidate, left, _)| {
                *candidate != candidate_batch_id || *left != left_batch_id
            })
        {
            let comparator = JoinKeyComparator::new(
                candidate.key_arrays.as_ref(),
                self.left.key_arrays.as_ref(),
                &self.group_sort_options,
                NullEquality::NullEqualsNothing,
            )?;
            self.candidate_group_comparator =
                Some((candidate_batch_id, left_batch_id, comparator));
        }
        let (_, _, comparator) = self
            .candidate_group_comparator
            .as_ref()
            .expect("ASOF candidate group comparator must be initialized");
        Ok(comparator.compare(candidate.position.row, self.left.row) != Ordering::Equal)
    }

    /// Compares the current right match value with the current left match value.
    ///
    /// This always returns natural ascending order (`right.cmp(left)`), regardless
    /// of scan direction. [`is_eligible`] interprets that order for the four ASOF
    /// operators, keeping direction-specific logic out of the comparator cache.
    fn compare_input_matches(&mut self) -> Result<Ordering> {
        let right_batch_id = self.right.batch_index;
        let left_batch_id = self.left.batch_index;
        if self
            .input_match_comparator
            .as_ref()
            .is_none_or(|(right, left, _)| {
                *right != right_batch_id || *left != left_batch_id
            })
        {
            let right = self.right.match_array.as_ref().ok_or_else(|| {
                datafusion_common::internal_datafusion_err!(
                    "ASOF right match array is missing"
                )
            })?;
            let left = self.left.match_array.as_ref().ok_or_else(|| {
                datafusion_common::internal_datafusion_err!(
                    "ASOF left match array is missing"
                )
            })?;
            let comparator = make_comparator(
                right.as_ref(),
                left.as_ref(),
                SortOptions {
                    descending: false,
                    nulls_first: true,
                },
            )?;
            self.input_match_comparator =
                Some((right_batch_id, left_batch_id, comparator));
        }
        let (_, _, comparator) = self
            .input_match_comparator
            .as_ref()
            .expect("ASOF input match comparator must be initialized");
        Ok(comparator(self.right.row, self.left.row))
    }

    /// Produces the next output batch without resetting the merge state.
    ///
    /// Each left row first validates its equality group, then advances the right
    /// cursor while right groups sort before it or right match values remain
    /// eligible. A bound can select an earlier row from the same group. Empty input
    /// batches are skipped. Right EOF preserves that candidate for later left
    /// rows in the same group; left EOF flushes the final pending rows. NULL keys
    /// and group changes clear the candidate, while output flushes only clear
    /// pending row references.
    ///
    /// ```text
    /// while the output batch is not full:
    ///   load the current left row, or flush/finish at left EOF
    ///   if its match or equality key is NULL, emit it unmatched and advance left
    ///   clear the candidate if the left equality group changed
    ///   while the current right row is before the left group or is eligible:
    ///     update candidates and advance right
    ///   emit the nearest row satisfying the bound (or NULLs), then advance left
    /// flush pending rows without resetting either cursor or the candidate
    /// ```
    fn poll_next_impl(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<RecordBatch>>> {
        // Pause only for the upstream poll. Timing individual comparisons
        // adds several clock reads to every request and misses index construction.
        let elapsed_compute = self.metrics.baseline.elapsed_compute().clone();
        let mut timer = elapsed_compute.timer();
        loop {
            if self.pending_left.len() >= self.batch_size {
                return Poll::Ready(Some(self.flush()));
            }
            if self
                .left
                .batch
                .as_ref()
                .is_some_and(|batch| self.left.row == batch.num_rows())
            {
                self.input_group_comparator = None;
                self.input_match_comparator = None;
                self.candidate_group_comparator = None;
            }
            if !ready!(self.left.poll_ensure_row(cx, &mut timer))? {
                if !self.pending_left.is_empty() {
                    return Poll::Ready(Some(self.flush()));
                }
                self.metrics.baseline.done();
                return Poll::Ready(None);
            }

            let null_key = self.left.match_is_null() || self.left.group_has_null();
            if null_key || self.candidate_is_other_group()? {
                self.candidate = None;
                self.candidate_group_comparator = None;
                if let Some(bound) = &mut self.bound {
                    bound.clear(&mut self.left);
                }
            }
            if null_key {
                self.push_current_left()?;
                self.left.advance();
                continue;
            }

            loop {
                if !ready!(self.right.poll_ensure_row(cx, &mut timer))? {
                    break;
                }
                if self.right.group_has_null() {
                    self.right.advance();
                    continue;
                }
                match self.compare_input_groups()? {
                    Ordering::Less => {
                        self.right.advance();
                        continue;
                    }
                    Ordering::Greater => break,
                    Ordering::Equal => {}
                }
                if self.right.match_is_null() {
                    self.right.advance();
                    continue;
                }
                if !is_eligible(self.op, self.compare_input_matches()?) {
                    break;
                }
                let position = RightPosition {
                    batch_index: self.right.batch_index,
                    row: self.right.row,
                };
                if let Some(bound) = &mut self.bound {
                    bound.insert(&self.right, position, &self.right_input)?;
                }
                // A NULL bound value cannot win, but the row still identifies
                // the group after the right cursor moves into the next batch.
                if let Some(candidate) = &mut self.candidate
                    && candidate.position.batch_index == position.batch_index
                {
                    candidate.position = position;
                } else {
                    self.candidate = Some(Candidate {
                        position,
                        key_arrays: Arc::clone(&self.right.key_arrays),
                    });
                }
                self.right.advance();
            }

            self.push_current_left()?;
            self.left.advance();
        }
    }

    fn push_current_left(&mut self) -> Result<()> {
        let left_row = self.left.row;
        let left_batch = self.left.batch.as_ref().ok_or_else(|| {
            datafusion_common::internal_datafusion_err!("ASOF input batch is missing")
        })?;
        if let InputBatches::Left(_, Some(memory)) = &mut self.left.input
            && (left_row == 0 || self.pending_left.is_empty())
        {
            // Pending rows keep the source alive across cursor advances.
            memory.buffers.count_batch(left_batch);
        }
        self.pending_left
            .push_source(self.left.batch_index, left_row, || Arc::clone(left_batch));
        if !self.projects_right {
            return Ok(());
        }
        let position = match (&mut self.bound, &self.candidate) {
            (_, None) => None,
            (None, Some(candidate)) => Some(candidate.position),
            (Some(bound), Some(candidate)) => {
                bound.nearest(&mut self.left, candidate.position, &self.right_input)?
            }
        };
        if let Some(RightPosition { batch_index, row }) = position {
            self.pending_right.push_source(batch_index, row, || {
                Arc::clone(&self.right_input.batches[batch_index])
            });
        } else {
            self.pending_right.push_null();
        }
        Ok(())
    }

    /// Materializes pending row references while preserving both cursors and the
    /// current equality-group candidate for the next output batch.
    fn flush(&mut self) -> Result<RecordBatch> {
        let row_count = self.pending_left.len();
        let mut arrays = Vec::with_capacity(self.schema.fields().len());
        let mut interleave_indices = Vec::new();
        for (field, column) in self.schema.fields().iter().zip(&self.column_indices) {
            let pending = match column.side {
                JoinSide::Left => &self.pending_left,
                JoinSide::Right => &self.pending_right,
                JoinSide::None => {
                    return internal_err!("ASOF projection cannot contain a mark column");
                }
            };
            arrays.push(pending.materialize_column(
                column.index,
                field.data_type(),
                &mut interleave_indices,
            )?);
        }
        if let InputBatches::Left(_, Some(memory)) = &mut self.left.input {
            for batch in &self.pending_left.sources {
                memory
                    .reservation
                    .shrink(memory.buffers.uncount_batch(batch));
            }
        }
        self.pending_left.clear();
        self.pending_right.clear();
        let options = RecordBatchOptions::new().with_row_count(Some(row_count));
        let batch = RecordBatch::try_new_with_options(
            Arc::clone(&self.schema),
            arrays,
            &options,
        )?;
        (&batch).record_output(&self.metrics.baseline);
        Ok(batch)
    }
}

fn validate_operator(op: Operator) -> Result<()> {
    if !matches!(
        op,
        Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq
    ) {
        return plan_err!("AsOfJoinExec requires <, <=, >, or >=, found {op}");
    }
    Ok(())
}

/// Validates all invariants required by the forward-only ASOF state machine.
fn validate_asof_join(
    left: &dyn ExecutionPlan,
    right: &dyn ExecutionPlan,
    on: &JoinOn,
    match_condition: &AsOfMatchExpr,
) -> Result<()> {
    validate_operator(match_condition.op)?;
    if left.boundedness().is_unbounded() || right.boundedness().is_unbounded() {
        return plan_err!("AsOfJoinExec requires bounded inputs");
    }
    if is_volatile(&match_condition.left) || is_volatile(&match_condition.right) {
        return plan_err!("AsOfJoinExec match expression must be deterministic");
    }
    if on
        .iter()
        .any(|(left, right)| is_volatile(left) || is_volatile(right))
    {
        return plan_err!("AsOfJoinExec equality expressions must be deterministic");
    }

    let left_schema = left.schema();
    let right_schema = right.schema();
    validate_expr_side(&match_condition.left, &left_schema, "left match")?;
    validate_expr_side(&match_condition.right, &right_schema, "right match")?;
    for (left_expr, right_expr) in on {
        validate_expr_side(left_expr, &left_schema, "left equality")?;
        validate_expr_side(right_expr, &right_schema, "right equality")?;
        let left_type = left_expr.data_type(&left_schema)?;
        let right_type = right_expr.data_type(&right_schema)?;
        if left_type != right_type {
            return plan_err!(
                "AsOfJoinExec equality expression types differ: {left_type} and {right_type}"
            );
        }
        if !datafusion_expr::utils::can_hash(&left_type) {
            return plan_err!(
                "AsOfJoinExec equality expressions have unsupported hash type {left_type}"
            );
        }
        if left_type.is_floating() {
            return plan_err!(
                "AsOfJoinExec equality expressions do not support floating-point type {left_type}"
            );
        }
    }
    let left_match_type = match_condition.left.data_type(&left_schema)?;
    let right_match_type = match_condition.right.data_type(&right_schema)?;
    if left_match_type != right_match_type {
        return plan_err!(
            "AsOfJoinExec match expression types differ: {left_match_type} and {right_match_type}"
        );
    }
    Ok(())
}

fn validate_expr_side(expr: &PhysicalExprRef, schema: &Schema, name: &str) -> Result<()> {
    let columns = collect_columns(expr);
    if columns.is_empty() {
        return plan_err!("AsOfJoinExec {name} expression must reference its input");
    }
    if let Some(column) = columns.iter().find(|column| {
        schema
            .fields()
            .get(column.index())
            .is_none_or(|field| field.name() != column.name())
    }) {
        return plan_err!(
            "AsOfJoinExec {name} expression references column {column} outside its input"
        );
    }
    Ok(())
}

fn is_eligible(op: Operator, right_vs_left: Ordering) -> bool {
    match op {
        Operator::Gt => right_vs_left == Ordering::Less,
        Operator::GtEq => right_vs_left != Ordering::Greater,
        Operator::Lt => right_vs_left == Ordering::Greater,
        Operator::LtEq => right_vs_left != Ordering::Less,
        _ => unreachable!("ASOF match operator is validated by try_new"),
    }
}

#[cfg(test)]
mod tests {
    // Keep physical tests focused on basic executor results, batch-boundary
    // state, shared build memory, and constructor/statistics contracts.

    use super::*;
    use crate::collect;
    use crate::test::TestMemoryExec;
    use crate::test::exec::{BlockingExec, ErrorExec, MockExec};
    use arrow::array::{
        BinaryViewArray, BooleanArray, Date32Array, Float64Array, Int32Array, Int64Array,
        StringArray, StringViewArray, UInt64Array,
    };
    use arrow::datatypes::{Field, Int64Type};
    use datafusion_common::test_util::batches_to_sort_string;
    use datafusion_common::{DataFusionError, ScalarValue};
    use datafusion_execution::config::SessionConfig;
    use datafusion_execution::runtime_env::RuntimeEnvBuilder;
    use datafusion_expr::ColumnarValue;
    use datafusion_physical_expr::expressions::{BinaryExpr, CastExpr};
    use datafusion_physical_expr::projection::ProjectionExpr;
    use datafusion_physical_expr_common::physical_expr::PhysicalExpr;
    use insta::assert_snapshot;

    mod interval;

    #[derive(Debug, Clone, PartialEq, Eq, Hash)]
    struct VolatileExpr;

    impl std::fmt::Display for VolatileExpr {
        fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
            write!(f, "volatile")
        }
    }

    impl PhysicalExpr for VolatileExpr {
        fn data_type(&self, _input_schema: &Schema) -> Result<DataType> {
            Ok(DataType::Int64)
        }

        fn nullable(&self, _input_schema: &Schema) -> Result<bool> {
            Ok(false)
        }

        fn evaluate(&self, _batch: &RecordBatch) -> Result<ColumnarValue> {
            Ok(ColumnarValue::Scalar(ScalarValue::Int64(Some(1))))
        }

        fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
            vec![]
        }

        fn with_new_children(
            self: Arc<Self>,
            _children: Vec<Arc<dyn PhysicalExpr>>,
        ) -> Result<Arc<dyn PhysicalExpr>> {
            Ok(self)
        }

        fn is_volatile_node(&self) -> bool {
            true
        }

        fn fmt_sql(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
            write!(f, "volatile()")
        }
    }

    fn make_batch(
        schema: &SchemaRef,
        keys: Vec<Option<&str>>,
        times: Vec<Option<i64>>,
        values: Vec<i32>,
    ) -> Result<RecordBatch> {
        RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                Arc::new(StringArray::from(keys)),
                Arc::new(Int64Array::from(times)),
                Arc::new(Int32Array::from(values)),
            ],
        )
        .map_err(Into::into)
    }

    fn test_exec() -> Result<Arc<AsOfJoinExec>> {
        let left_schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Utf8, true),
            Field::new("ts", DataType::Int64, true),
            Field::new("id", DataType::Int32, false),
        ]));
        let left_batches = vec![
            RecordBatch::new_empty(Arc::clone(&left_schema)),
            make_batch(&left_schema, vec![None], vec![Some(3)], vec![0])?,
            make_batch(
                &left_schema,
                vec![Some("A"), Some("A")],
                vec![None, Some(1)],
                vec![1, 2],
            )?,
            make_batch(
                &left_schema,
                vec![Some("A"), Some("A")],
                vec![Some(4), Some(7)],
                vec![3, 4],
            )?,
            make_batch(
                &left_schema,
                vec![Some("B"), Some("C")],
                vec![Some(2), Some(3)],
                vec![5, 6],
            )?,
        ];
        let left = TestMemoryExec::try_new_exec(
            &[left_batches],
            Arc::clone(&left_schema),
            None,
        )?;

        let right_schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Utf8, true),
            Field::new("ts", DataType::Int64, true),
            Field::new("price", DataType::Int32, false),
        ]));
        let right_batches = vec![
            RecordBatch::new_empty(Arc::clone(&right_schema)),
            make_batch(
                &right_schema,
                vec![None, Some("A")],
                vec![Some(2), None],
                vec![999, 777],
            )?,
            make_batch(&right_schema, vec![Some("A")], vec![Some(2)], vec![20])?,
            make_batch(&right_schema, vec![Some("A")], vec![Some(4)], vec![40])?,
            RecordBatch::new_empty(Arc::clone(&right_schema)),
            make_batch(
                &right_schema,
                vec![Some("A"), Some("B")],
                vec![Some(6), Some(1)],
                vec![60, 101],
            )?,
        ];
        let right = TestMemoryExec::try_new_exec(
            &[right_batches],
            Arc::clone(&right_schema),
            None,
        )?;

        let on: JoinOn = vec![(
            Arc::new(PhysicalColumn::new("key", 0)),
            Arc::new(PhysicalColumn::new("key", 0)),
        )];
        Ok(Arc::new(AsOfJoinExec::try_new(
            left,
            right,
            on,
            AsOfMatchExpr::new(
                Arc::new(PhysicalColumn::new("ts", 1)),
                Operator::GtEq,
                Arc::new(PhysicalColumn::new("ts", 1)),
            ),
            Some(vec![0, 1, 2, 5]),
        )?))
    }

    type OrderedRow = (Option<i64>, Option<i64>, Option<i64>);

    fn ordered_input(rows: &[OrderedRow]) -> Result<Arc<TestMemoryExec>> {
        let column = |value: fn(&OrderedRow) -> Option<i64>| {
            Arc::new(Int64Array::from_iter(rows.iter().map(value))) as ArrayRef
        };
        let batch = RecordBatch::try_from_iter([
            ("key", column(|r| r.0)),
            ("ts", column(|r| r.1)),
            ("v", column(|r| r.2)),
        ])?;
        let batches = (0..rows.len())
            .step_by(2)
            .flat_map(|i| {
                [
                    batch.slice(i, 2.min(rows.len() - i)),
                    RecordBatch::new_empty(batch.schema()),
                ]
            })
            .collect();
        TestMemoryExec::try_new_exec(&[batches], batch.schema(), None)
    }

    #[tokio::test]
    async fn asof_bound_matches_filtered_search() -> Result<()> {
        let operators = [Operator::GtEq, Operator::Gt, Operator::LtEq, Operator::Lt];
        let passes = |left: i64, op: Operator, right: i64| match op {
            Operator::Gt => left > right,
            Operator::GtEq => left >= right,
            Operator::Lt => left < right,
            Operator::LtEq => left <= right,
            _ => unreachable!(),
        };
        let col =
            |name, index| Arc::new(PhysicalColumn::new(name, index)) as PhysicalExprRef;
        for time_op in operators {
            let t = |ts: i64| {
                Some(if matches!(time_op, Operator::Lt | Operator::LtEq) {
                    -ts
                } else {
                    ts
                })
            };
            let requests = [
                (None, t(3), Some(5)),
                (Some(1), None, Some(9)),
                (Some(1), t(1), Some(4)),
                (Some(1), t(3), Some(9)),
                (Some(1), t(3), None),
                (Some(1), t(3), Some(4)),
                (Some(1), t(4), Some(3)),
                (Some(1), t(5), Some(4)),
                (Some(1), t(5), Some(4)),
                (Some(1), t(7), Some(0)),
                (Some(2), t(7), Some(9)),
                (Some(3), t(6), Some(3)),
                (Some(3), t(7), Some(-1)),
                (Some(4), t(8), Some(9)),
            ];
            let observations = [
                (None, t(1), Some(1)),
                (Some(1), None, Some(1)),
                (Some(1), t(1), Some(3)),
                (Some(1), t(2), Some(8)),
                (Some(1), t(3), Some(8)),
                (Some(1), t(4), None),
                (Some(1), t(5), Some(-1)),
                (Some(1), t(5), Some(3)),
                (Some(3), t(6), Some(2)),
                (Some(3), t(6), None),
            ];
            for bound_op in operators {
                let exec = AsOfJoinExec::try_new(
                    ordered_input(&requests)?,
                    ordered_input(&observations)?,
                    vec![(col("key", 0), col("key", 0))],
                    AsOfMatchExpr::new(col("ts", 1), time_op, col("ts", 1)),
                    None,
                )?
                .with_bound(Some(AsOfMatchExpr::new(
                    col("v", 2),
                    bound_op,
                    col("v", 2),
                )))?;
                let exec = Arc::new(exec.with_projection(Some(vec![4, 5]))?);
                let context = TaskContext::default()
                    .with_session_config(SessionConfig::new().with_batch_size(3));
                let batches = collect(exec, Arc::new(context)).await?;
                let actual = batches
                    .iter()
                    .flat_map(|batch| {
                        let values =
                            |i| batch.column(i).as_primitive::<Int64Type>().iter();
                        values(0).zip(values(1))
                    })
                    .collect::<Vec<_>>();
                assert_eq!(actual.len(), requests.len());
                for ((key, time, limit), result) in requests.into_iter().zip(actual) {
                    let eligible = observations
                        .iter()
                        .filter_map(|&(k, ts, v)| {
                            (key? == k?
                                && passes(time?, time_op, ts?)
                                && passes(limit?, bound_op, v?))
                            .then_some((ts, v))
                        })
                        .collect::<Vec<_>>();
                    let nearest = eligible.last().and_then(|row| row.0);
                    assert_eq!(result.0, nearest, "{time_op}, {bound_op}");
                    if nearest.is_some() {
                        assert!(eligible.contains(&result));
                    } else {
                        assert_eq!(result.1, None);
                    }
                }
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn asof_bound_survives_rebuilding() -> Result<()> {
        let input = |name: &str, values: ArrayRef| {
            let times = vec![2; values.len()];
            let batch = RecordBatch::try_from_iter([
                ("ts", Arc::new(Int64Array::from(times)) as ArrayRef),
                (name, values),
            ])?;
            let schema = batch.schema();
            TestMemoryExec::try_new_exec(&[vec![batch]], schema, None)
        };
        for (limits, values) in [
            (
                Arc::new(UInt64Array::from(vec![10])) as ArrayRef,
                Arc::new(UInt64Array::from(vec![1, u64::MAX])) as ArrayRef,
            ),
            (
                Arc::new(Date32Array::from(vec![0])),
                Arc::new(Date32Array::from(vec![-1, 1])),
            ),
            (
                Arc::new(BooleanArray::from(vec![true])),
                Arc::new(BooleanArray::from(vec![false, true])),
            ),
            (
                Arc::new(BinaryViewArray::from(vec![b"\x80".as_slice()])),
                Arc::new(BinaryViewArray::from(vec![b"\0".as_slice(), b"\xff"])),
            ),
        ] {
            let left = input("limit", limits)?;
            let right = input("v", Arc::clone(&values))?;
            let join = AsOfJoinExec::try_new(
                left,
                right,
                vec![],
                AsOfMatchExpr::new(
                    Arc::new(PhysicalColumn::new("ts", 0)),
                    Operator::GtEq,
                    Arc::new(PhysicalColumn::new("ts", 0)),
                ),
                Some(vec![3]),
            )?
            .with_bounds(
                [Operator::GtEq, Operator::Gt]
                    .into_iter()
                    .map(|op| {
                        AsOfMatchExpr::new(
                            Arc::new(PhysicalColumn::new("limit", 1)),
                            op,
                            Arc::new(PhysicalColumn::new("v", 1)),
                        )
                    })
                    .collect(),
            )?;
            let mut exec: Arc<dyn ExecutionPlan> = Arc::new(join);
            for mode in [
                ChildrenPropertiesMode::Keep,
                ChildrenPropertiesMode::Recompute,
            ] {
                let children = exec.children().into_iter().cloned().collect();
                exec =
                    exec.replace_children(children, ReplaceChildrenOptions::new(mode))?;
            }
            let mut columns = Vec::new();
            exec.apply_expressions(&mut |expr| {
                columns.push(
                    expr.downcast_ref::<PhysicalColumn>()
                        .unwrap()
                        .name()
                        .to_owned(),
                );
                Ok(TreeNodeRecursion::Continue)
            })?;
            assert_eq!(columns, ["ts", "ts", "limit", "v", "limit", "v"]);
            assert!(
                crate::displayable(exec.as_ref())
                    .one_line()
                    .to_string()
                    .contains("bound=[limit >= v, limit > v]")
            );
            let batches = collect(exec, Arc::new(TaskContext::default())).await?;
            assert_eq!(batches[0].column(0), &values.slice(0, 1));
        }
        Ok(())
    }

    fn price_below_id(left: Vec<i64>, right: Vec<i64>) -> Result<Arc<AsOfJoinExec>> {
        let base = exec_without_equality_keys(left, right, Operator::GtEq)?;
        Ok(Arc::new(base.with_projection(Some(vec![3]))?.with_bound(
            Some(AsOfMatchExpr::new(
                Arc::new(PhysicalColumn::new("id", 1)),
                Operator::Gt,
                Arc::new(PhysicalColumn::new("price", 1)),
            )),
        )?))
    }

    #[tokio::test]
    async fn asof_bound_reserves_and_releases_candidate_memory() -> Result<()> {
        let exec = price_below_id(vec![511], (0..128).collect())?;
        let context = Arc::new(TaskContext::default());
        let batches = collect(Arc::clone(&exec) as _, Arc::clone(&context)).await?;
        assert_eq!(
            batches[0].column(0).as_ref(),
            &Int32Array::from(vec![510]) as &dyn Array
        );
        let metrics = exec.metrics().unwrap();
        let build = metrics.sum_by_name("build_mem_used").unwrap().as_usize();
        let candidates = metrics
            .sum_by_name("candidate_mem_used")
            .unwrap()
            .as_usize();
        assert!(candidates > 0);
        assert_eq!(context.memory_pool().reserved(), build);
        drop(exec);
        assert_eq!(context.memory_pool().reserved(), 0);

        let runtime = RuntimeEnvBuilder::new()
            .with_memory_limit(build + candidates / 2, 1.0)
            .build_arc()?;
        let context = Arc::new(TaskContext::default().with_runtime(runtime));
        let error = collect(
            price_below_id(vec![511], (0..128).collect())?,
            Arc::clone(&context),
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("AsOfJoinCandidates"), "{error}");
        assert_eq!(context.memory_pool().reserved(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn asof_view_candidates_across_batches_and_cancellation() -> Result<()> {
        let tag = |i: usize| format!("{}-{i:03}", "é\0".repeat(1024));
        let readings = RecordBatch::try_from_iter([
            (
                "ts",
                Arc::new(Int64Array::from_iter_values(0..128)) as ArrayRef,
            ),
            (
                "tag",
                Arc::new(StringViewArray::from_iter_values((0..128).map(tag))),
            ),
        ])?;
        let requests = RecordBatch::try_from_iter([
            ("ts", Arc::new(Int64Array::from(vec![128, 129])) as ArrayRef),
            (
                "tag",
                Arc::new(StringViewArray::from_iter_values([tag(2), tag(100)])),
            ),
            (
                "cap",
                Arc::new(StringViewArray::from_iter_values([tag(1), tag(98)])),
            ),
        ])?;
        let right = vec![
            readings.slice(0, 64),
            RecordBatch::new_empty(readings.schema()),
            readings.slice(64, 64),
        ];
        let mut counter = RecordBatchMemoryCounter::new();
        let build = right
            .iter()
            .map(|batch| counter.count_batch(batch))
            .sum::<usize>();
        let join = || -> Result<Arc<AsOfJoinExec>> {
            let column = |name, index| Arc::new(PhysicalColumn::new(name, index));
            let join = AsOfJoinExec::try_new(
                TestMemoryExec::try_new_exec(
                    &[vec![requests.clone()]],
                    requests.schema(),
                    None,
                )?,
                TestMemoryExec::try_new_exec(
                    std::slice::from_ref(&right),
                    readings.schema(),
                    None,
                )?,
                vec![],
                AsOfMatchExpr::new(column("ts", 0), Operator::GtEq, column("ts", 0)),
                Some(vec![3]),
            )?
            .with_bounds(Arc::from([
                AsOfMatchExpr::new(column("tag", 1), Operator::Gt, column("tag", 1)),
                AsOfMatchExpr::new(column("cap", 2), Operator::GtEq, column("tag", 1)),
            ]))?;
            Ok(Arc::new(join))
        };
        let context = Arc::new(
            TaskContext::default()
                .with_session_config(SessionConfig::new().with_batch_size(1)),
        );
        let exec = join()?;
        let mut stream = exec.execute(0, Arc::clone(&context))?;
        let first = stream.next().await.unwrap()?;
        assert_eq!(first.column(0).as_primitive::<Int64Type>().value(0), 1);
        let candidates = exec
            .metrics()
            .unwrap()
            .sum_by_name("candidate_mem_used")
            .unwrap()
            .as_usize();
        assert_eq!(candidates, readings.num_rows() * size_of::<RightPosition>());
        assert_eq!(context.memory_pool().reserved(), build + candidates);
        drop(stream);
        assert_eq!(context.memory_pool().reserved(), build);
        drop(exec);
        assert_eq!(context.memory_pool().reserved(), 0);
        let result = collect(join()?, Arc::clone(&context)).await?;
        assert_eq!(result[1].column(0).as_primitive::<Int64Type>().value(0), 98);
        assert_eq!(context.memory_pool().reserved(), 0);
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_limit(build + candidates / 2, 1.0)
            .build_arc()?;
        let context = Arc::new(TaskContext::default().with_runtime(runtime));
        let err = collect(join()?, Arc::clone(&context)).await.unwrap_err();
        assert!(err.to_string().contains("AsOfJoinCandidates"), "{err}");
        assert_eq!(context.memory_pool().reserved(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn asof_bound_without_observations() -> Result<()> {
        let exec = price_below_id(vec![1, 4], vec![])?;
        let batches = collect(exec, Arc::new(TaskContext::default())).await?;
        assert_eq!(batches[0].column(0).null_count(), 2);
        Ok(())
    }

    #[test]
    fn asof_validates_the_entire_interval_before_selecting_a_search() -> Result<()> {
        let base = test_exec()?;
        let bound = |op| {
            AsOfMatchExpr::new(
                Arc::new(PhysicalColumn::new("id", 2)),
                op,
                Arc::new(PhysicalColumn::new("price", 2)),
            )
        };
        for (a, b) in [
            (Operator::LtEq, Operator::Gt),
            (Operator::Gt, Operator::LtEq),
        ] {
            let check = |last| {
                base.with_projection(None)?.with_bounds(Arc::from([
                    bound(a),
                    bound(b),
                    bound(last),
                ]))
            };
            assert!(matches!(check(Operator::Eq), Err(DataFusionError::Plan(_))));
            check(a)?;
        }
        Ok(())
    }

    #[test]
    fn rejects_unsupported_asof_bounds() -> Result<()> {
        let base = test_exec()?;
        let key = || Arc::new(PhysicalColumn::new("key", 0)) as PhysicalExprRef;
        let left = || Arc::new(PhysicalColumn::new("id", 2)) as PhysicalExprRef;
        let right = || Arc::new(PhysicalColumn::new("price", 2)) as PhysicalExprRef;
        for bound in [
            AsOfMatchExpr::new(left(), Operator::Gt, key()),
            AsOfMatchExpr::new(left(), Operator::Gt, left()),
            AsOfMatchExpr::new(left(), Operator::Eq, right()),
            AsOfMatchExpr::new(Arc::new(VolatileExpr), Operator::Gt, right()),
        ] {
            assert!(base.with_projection(None)?.with_bound(Some(bound)).is_err());
        }
        Ok(())
    }

    fn demand_join(
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
    ) -> Result<AsOfJoinExec> {
        let time: PhysicalExprRef = Arc::new(PhysicalColumn::new("dummy", 0));
        AsOfJoinExec::try_new(
            left,
            right,
            vec![],
            AsOfMatchExpr::new(Arc::clone(&time), Operator::GtEq, time),
            None,
        )
    }

    #[tokio::test]
    async fn asof_does_not_execute_right_before_a_left_row() -> Result<()> {
        let context = Arc::new(TaskContext::default());
        let right = Arc::new(ErrorExec::new());
        let schema = right.schema();
        let empty = RecordBatch::new_empty(Arc::clone(&schema));
        let row = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![10]))],
        )?;
        let left = TestMemoryExec::try_new_exec(
            &[vec![empty.clone()], vec![empty, row]],
            schema,
            None,
        )?;
        let exec = demand_join(left, right)?;
        let mut idle = exec.execute(0, Arc::clone(&context))?;
        assert!(idle.try_next().await?.is_none());
        let mut active = exec.execute(1, context)?;
        let error = active.try_next().await.unwrap_err();
        assert!(error.to_string().contains("ErrorExec"), "{error}");
        Ok(())
    }

    #[tokio::test]
    async fn asof_left_error_precedes_first_right_poll() -> Result<()> {
        let failing = |side| {
            Arc::new(
                MockExec::new(
                    vec![datafusion_common::exec_err!("{side} failed")],
                    ErrorExec::new().schema(),
                )
                .with_unknown_statistics(),
            )
        };
        let exec = demand_join(failing("left"), failing("right"))?;
        let mut stream = exec.execute(0, Arc::new(TaskContext::default()))?;
        let error = stream.try_next().await.unwrap_err();
        assert!(error.to_string().contains("left failed"), "{error}");

        let schema = ErrorExec::new().schema();
        let row = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![10]))],
        )?;
        let left = TestMemoryExec::try_new_exec(&[vec![row]], schema, None)?;
        let exec = demand_join(left, failing("right"))?;
        let mut stream = exec.execute(0, Arc::new(TaskContext::default()))?;
        let error = stream.try_next().await.unwrap_err();
        assert!(error.to_string().contains("right failed"), "{error}");
        Ok(())
    }

    #[tokio::test]
    async fn asof_cancel_while_left_is_pending() -> Result<()> {
        let schema = ErrorExec::new().schema();
        let left = Arc::new(BlockingExec::new(Arc::clone(&schema), 1));
        let right = Arc::new(BlockingExec::new(schema, 1));
        let (left_refs, right_refs) = (left.refs(), right.refs());
        let exec = demand_join(left, right)?;
        let mut stream = exec.execute(0, Arc::new(TaskContext::default()))?;
        assert!(futures::poll!(stream.next()).is_pending());
        assert_eq!(left_refs.strong_count(), 2);
        assert_eq!(right_refs.strong_count(), 1);
        drop((stream, exec));
        assert_eq!(left_refs.strong_count(), 0);
        assert_eq!(right_refs.strong_count(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn simple_query() -> Result<()> {
        let exec = test_exec()?;
        let context = Arc::new(
            TaskContext::default()
                .with_session_config(SessionConfig::new().with_batch_size(2)),
        );
        let batches = collect(Arc::clone(&exec) as _, context).await?;
        assert_eq!(
            batches
                .iter()
                .map(RecordBatch::num_rows)
                .collect::<Vec<_>>(),
            vec![2, 2, 2, 1]
        );
        assert_snapshot!(batches_to_sort_string(&batches), @r"
        +-----+----+----+-------+
        | key | ts | id | price |
        +-----+----+----+-------+
        |     | 3  | 0  |       |
        | A   |    | 1  |       |
        | A   | 1  | 2  |       |
        | A   | 4  | 3  | 40    |
        | A   | 7  | 4  | 60    |
        | B   | 2  | 5  | 101   |
        | C   | 3  | 6  |       |
        +-----+----+----+-------+
        ");

        let metrics = exec.metrics().expect("ASOF metrics must be present");
        assert_eq!(metrics.output_rows(), Some(7));
        assert!(metrics.elapsed_compute().is_some());
        Ok(())
    }

    #[tokio::test]
    async fn embeds_output_projection() -> Result<()> {
        let exec = Arc::new(test_exec()?.with_projection(None)?);
        let input = Arc::clone(&exec) as Arc<dyn ExecutionPlan>;
        let projection = ProjectionExec::try_new(
            [
                ProjectionExpr {
                    expr: Arc::new(PhysicalColumn::new("id", 2)),
                    alias: "id".to_string(),
                },
                ProjectionExpr {
                    expr: Arc::new(PhysicalColumn::new("price", 5)),
                    alias: "price".to_string(),
                },
            ],
            input,
        )?;

        let embedded = exec
            .try_swapping_with_projection(&projection)?
            .expect("projection should be embedded");
        let embedded_exec = embedded
            .downcast_ref::<AsOfJoinExec>()
            .expect("identity projection should be removed");
        assert_eq!(embedded_exec.projection.as_deref(), Some(&[2, 5][..]));
        assert_eq!(
            embedded_exec
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            vec!["id", "price"]
        );

        let batches = collect(embedded, Arc::new(TaskContext::default())).await?;
        assert_snapshot!(batches_to_sort_string(&batches), @r"
        +----+-------+
        | id | price |
        +----+-------+
        | 0  |       |
        | 1  |       |
        | 2  |       |
        | 3  | 40    |
        | 4  | 60    |
        | 5  | 101   |
        | 6  |       |
        +----+-------+
        ");
        Ok(())
    }

    #[tokio::test]
    async fn empty_projection_preserves_row_count() -> Result<()> {
        let exec = Arc::new(test_exec()?.with_projection(None)?);
        let input = Arc::clone(&exec) as Arc<dyn ExecutionPlan>;
        let projection = ProjectionExec::try_new(Vec::<ProjectionExpr>::new(), input)?;

        let embedded = exec
            .try_swapping_with_projection(&projection)?
            .expect("empty projection should be embedded");
        let embedded_exec = embedded
            .downcast_ref::<AsOfJoinExec>()
            .expect("empty projection should remove ProjectionExec");
        assert_eq!(embedded_exec.projection.as_deref(), Some(&[][..]));
        assert!(embedded_exec.schema().fields().is_empty());

        let batches = collect(embedded, Arc::new(TaskContext::default())).await?;
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 7);
        assert!(batches.iter().all(|batch| batch.num_columns() == 0));
        Ok(())
    }

    #[test]
    fn declines_projection_when_already_embedded() -> Result<()> {
        let exec = test_exec()?;
        let input = Arc::clone(&exec) as Arc<dyn ExecutionPlan>;
        let projection = ProjectionExec::try_new(
            [ProjectionExpr {
                expr: Arc::new(PhysicalColumn::new("id", 2)),
                alias: "id".to_string(),
            }],
            input,
        )?;

        assert!(exec.try_swapping_with_projection(&projection)?.is_none());
        Ok(())
    }

    fn exec_without_equality_keys(
        left_times: Vec<i64>,
        right_times: Vec<i64>,
        op: Operator,
    ) -> Result<Arc<AsOfJoinExec>> {
        let left_batch = RecordBatch::try_from_iter(vec![
            (
                "ts",
                Arc::new(Int64Array::from(left_times.clone())) as ArrayRef,
            ),
            (
                "id",
                Arc::new(Int32Array::from(
                    left_times
                        .into_iter()
                        .map(|value| value as i32)
                        .collect::<Vec<_>>(),
                )) as ArrayRef,
            ),
        ])?;
        let left_schema = left_batch.schema();
        let left = TestMemoryExec::try_new_exec(
            &[vec![left_batch]],
            Arc::clone(&left_schema),
            None,
        )?;

        let right_batch = RecordBatch::try_from_iter(vec![
            (
                "ts",
                Arc::new(Int64Array::from(right_times.clone())) as ArrayRef,
            ),
            (
                "price",
                Arc::new(Int32Array::from(
                    right_times
                        .into_iter()
                        .map(|value| value as i32 * 10)
                        .collect::<Vec<_>>(),
                )) as ArrayRef,
            ),
        ])?;
        let right_schema = right_batch.schema();
        let right = TestMemoryExec::try_new_exec(
            &[vec![right_batch]],
            Arc::clone(&right_schema),
            None,
        )?;

        Ok(Arc::new(AsOfJoinExec::try_new(
            left,
            right,
            vec![],
            AsOfMatchExpr::new(
                Arc::new(PhysicalColumn::new("ts", 0)),
                op,
                Arc::new(PhysicalColumn::new("ts", 0)),
            ),
            Some(vec![1, 3]),
        )?))
    }

    #[tokio::test]
    async fn comparison_directions_without_equality_keys() -> Result<()> {
        let predecessor =
            exec_without_equality_keys(vec![1, 4, 7], vec![2, 4, 6], Operator::GtEq)?;
        let predecessor = collect(predecessor, Arc::new(TaskContext::default())).await?;
        assert_snapshot!(batches_to_sort_string(&predecessor), @r"
        +----+-------+
        | id | price |
        +----+-------+
        | 1  |       |
        | 4  | 40    |
        | 7  | 60    |
        +----+-------+
        ");

        let successor =
            exec_without_equality_keys(vec![7, 4, 1], vec![6, 4, 2], Operator::Lt)?;
        let successor = collect(successor, Arc::new(TaskContext::default())).await?;
        assert_snapshot!(batches_to_sort_string(&successor), @r"
        +----+-------+
        | id | price |
        +----+-------+
        | 1  | 20    |
        | 4  | 60    |
        | 7  |       |
        +----+-------+
        ");
        Ok(())
    }

    #[tokio::test]
    async fn floating_match_treats_signed_zero_as_equal() -> Result<()> {
        let left_batch = RecordBatch::try_from_iter(vec![
            ("ts", Arc::new(Float64Array::from(vec![0.0])) as ArrayRef),
            ("id", Arc::new(Int32Array::from(vec![1])) as ArrayRef),
        ])?;
        let left_schema = left_batch.schema();
        let left = TestMemoryExec::try_new_exec(
            &[vec![left_batch]],
            Arc::clone(&left_schema),
            None,
        )?;

        let right_batch = RecordBatch::try_from_iter(vec![
            ("ts", Arc::new(Float64Array::from(vec![-0.0])) as ArrayRef),
            ("price", Arc::new(Int32Array::from(vec![42])) as ArrayRef),
        ])?;
        let right_schema = right_batch.schema();
        let right = TestMemoryExec::try_new_exec(
            &[vec![right_batch]],
            Arc::clone(&right_schema),
            None,
        )?;

        let exec = Arc::new(AsOfJoinExec::try_new(
            left,
            right,
            vec![],
            AsOfMatchExpr::new(
                Arc::new(PhysicalColumn::new("ts", 0)),
                Operator::Gt,
                Arc::new(PhysicalColumn::new("ts", 0)),
            ),
            Some(vec![1, 3]),
        )?);
        let batches = collect(exec, Arc::new(TaskContext::default())).await?;
        let price = batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("price must be Int32");
        assert!(price.is_null(0));
        Ok(())
    }

    #[tokio::test]
    async fn complex_equality_and_match_expressions() -> Result<()> {
        let left_batch = RecordBatch::try_from_iter(vec![
            ("g1", Arc::new(Int64Array::from(vec![0, 1])) as ArrayRef),
            ("g2", Arc::new(Int64Array::from(vec![1, 1])) as ArrayRef),
            ("ts", Arc::new(Int64Array::from(vec![4, 4])) as ArrayRef),
            ("offset", Arc::new(Int64Array::from(vec![1, 0])) as ArrayRef),
            ("id", Arc::new(Int64Array::from(vec![10, 20])) as ArrayRef),
        ])?;
        let left_schema = left_batch.schema();
        let left = TestMemoryExec::try_new_exec(
            &[vec![left_batch]],
            Arc::clone(&left_schema),
            None,
        )?;

        let right_batch = RecordBatch::try_from_iter(vec![
            ("g1", Arc::new(Int64Array::from(vec![0, 0, 1])) as ArrayRef),
            ("g2", Arc::new(Int64Array::from(vec![1, 1, 1])) as ArrayRef),
            ("ts", Arc::new(Int64Array::from(vec![2, 5, 3])) as ArrayRef),
            (
                "price",
                Arc::new(Int64Array::from(vec![12, 15, 23])) as ArrayRef,
            ),
        ])?;
        let right_schema = right_batch.schema();
        let right = TestMemoryExec::try_new_exec(
            &[vec![right_batch]],
            Arc::clone(&right_schema),
            None,
        )?;

        let left_group = Arc::new(BinaryExpr::new(
            Arc::new(PhysicalColumn::new("g1", 0)),
            Operator::Plus,
            Arc::new(PhysicalColumn::new("g2", 1)),
        ));
        let right_group = Arc::new(BinaryExpr::new(
            Arc::new(PhysicalColumn::new("g1", 0)),
            Operator::Plus,
            Arc::new(PhysicalColumn::new("g2", 1)),
        ));
        let left_match = Arc::new(BinaryExpr::new(
            Arc::new(PhysicalColumn::new("ts", 2)),
            Operator::Plus,
            Arc::new(PhysicalColumn::new("offset", 3)),
        ));
        let exec = Arc::new(AsOfJoinExec::try_new(
            left,
            right,
            vec![(left_group, right_group)],
            AsOfMatchExpr::new(
                left_match,
                Operator::GtEq,
                Arc::new(PhysicalColumn::new("ts", 2)),
            ),
            Some(vec![4, 8]),
        )?);

        let batches = collect(exec, Arc::new(TaskContext::default())).await?;
        assert_snapshot!(batches_to_sort_string(&batches), @r"
        +----+-------+
        | id | price |
        +----+-------+
        | 10 | 15    |
        | 20 | 23    |
        +----+-------+
        ");
        Ok(())
    }

    // Ensure the build-side memory usage equals the sum of all build-side input
    // batches, verifying that the build-side buffer is shared.
    #[tokio::test]
    async fn shared_right_buffers_are_reserved_once() -> Result<()> {
        let left_schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("ts", DataType::Int64, false),
            Field::new("id", DataType::Int32, false),
        ]));
        let left = TestMemoryExec::try_new_exec(
            &[vec![make_batch(
                &left_schema,
                vec![Some("A")],
                vec![Some(4095)],
                vec![0],
            )?]],
            Arc::clone(&left_schema),
            None,
        )?;

        let right_schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("ts", DataType::Int64, false),
            Field::new("price", DataType::Int32, false),
        ]));
        let row_count = 4096;
        let parent = make_batch(
            &right_schema,
            vec![Some("A"); row_count],
            (0..row_count).map(|value| Some(value as i64)).collect(),
            (0..row_count as i32).collect(),
        )?;
        let mut memory_counter = RecordBatchMemoryCounter::new();
        let retained_size = memory_counter.count_batch(&parent);
        let right_batches = (0..16)
            .map(|index| parent.slice(index * 256, 256))
            .collect();
        let right = TestMemoryExec::try_new_exec(
            &[right_batches],
            Arc::clone(&right_schema),
            None,
        )?;

        let exec = Arc::new(AsOfJoinExec::try_new(
            left,
            right,
            vec![(
                Arc::new(PhysicalColumn::new("key", 0)),
                Arc::new(PhysicalColumn::new("key", 0)),
            )],
            AsOfMatchExpr::new(
                Arc::new(PhysicalColumn::new("ts", 1)),
                Operator::GtEq,
                Arc::new(PhysicalColumn::new("ts", 1)),
            ),
            Some(vec![0, 1, 2, 5]),
        )?);
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_limit(retained_size, 1.0)
            .build_arc()?;
        let context = Arc::new(TaskContext::default().with_runtime(runtime));

        let batches = collect(Arc::clone(&exec) as _, context).await?;
        let prices = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(3)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .iter()
            })
            .collect::<Vec<_>>();
        assert_eq!(prices, vec![Some(4095)]);

        let metrics = exec.metrics().expect("ASOF metrics must be present");
        assert_eq!(
            metrics
                .sum_by_name("build_mem_used")
                .map(|value| value.as_usize()),
            Some(retained_size)
        );
        Ok(())
    }

    #[test]
    fn rejects_volatile_physical_expressions() -> Result<()> {
        let exec = test_exec()?;
        let volatile = Arc::new(VolatileExpr) as PhysicalExprRef;
        let match_error = AsOfJoinExec::try_new(
            Arc::clone(&exec.left),
            Arc::clone(&exec.right),
            exec.on.clone(),
            AsOfMatchExpr::new(
                Arc::clone(&volatile),
                Operator::GtEq,
                Arc::new(PhysicalColumn::new("ts", 1)),
            ),
            Some(vec![0, 1, 2, 5]),
        )
        .expect_err("volatile match expression must be rejected");
        assert!(match_error.to_string().contains("must be deterministic"));

        let equality_error = AsOfJoinExec::try_new(
            Arc::clone(&exec.left),
            Arc::clone(&exec.right),
            vec![(volatile, Arc::new(PhysicalColumn::new("key", 0)))],
            exec.match_condition.clone(),
            Some(vec![0, 1, 2, 5]),
        )
        .expect_err("volatile equality expression must be rejected");
        assert!(equality_error.to_string().contains("must be deterministic"));
        Ok(())
    }

    #[test]
    fn rejects_floating_equality_expressions() -> Result<()> {
        let exec = test_exec()?;
        for data_type in [DataType::Float16, DataType::Float32, DataType::Float64] {
            let left = Arc::new(CastExpr::new(
                Arc::new(PhysicalColumn::new("ts", 1)),
                data_type.clone(),
                None,
            ));
            let right = Arc::new(CastExpr::new(
                Arc::new(PhysicalColumn::new("ts", 1)),
                data_type.clone(),
                None,
            ));
            let error = AsOfJoinExec::try_new(
                Arc::clone(&exec.left),
                Arc::clone(&exec.right),
                vec![(left, right)],
                exec.match_condition.clone(),
                Some(vec![0, 1, 2, 5]),
            )
            .expect_err("floating equality expressions must be rejected");
            assert!(
                error.to_string().contains(&format!(
                    "equality expressions do not support floating-point type {data_type}"
                )),
                "unexpected error: {error}"
            );
        }
        Ok(())
    }

    #[test]
    fn statistics_follow_left_preserving_contract() -> Result<()> {
        let exec = test_exec()?;
        let mut key_stats = ColumnStatistics::new_unknown();
        key_stats.null_count = Precision::Exact(1);
        key_stats.distinct_count = Precision::Exact(4);
        let mut ts_stats = ColumnStatistics::new_unknown();
        ts_stats.min_value = Precision::Exact(ScalarValue::Int64(Some(1)));
        ts_stats.max_value = Precision::Exact(ScalarValue::Int64(Some(7)));
        let mut id_stats = ColumnStatistics::new_unknown();
        id_stats.null_count = Precision::Exact(0);
        id_stats.distinct_count = Precision::Exact(7);
        let left_column_statistics = vec![key_stats, ts_stats, id_stats];
        let left_stats = Arc::new(Statistics {
            num_rows: Precision::Exact(7),
            total_byte_size: Precision::Exact(128),
            column_statistics: left_column_statistics.clone(),
        });
        let right_stats = Arc::new(Statistics::new_unknown(&exec.right.schema()));
        let stats = exec
            .statistics_from_inputs(&[left_stats, right_stats], &StatisticsArgs::new())?;
        assert_eq!(stats.num_rows, Precision::Exact(7));
        assert_eq!(stats.total_byte_size, Precision::Absent);
        assert_eq!(stats.column_statistics.len(), 4);
        assert_eq!(
            &stats.column_statistics[..3],
            left_column_statistics.as_slice()
        );
        assert_eq!(stats.column_statistics[3], ColumnStatistics::new_unknown());
        assert_eq!(
            exec.child_stats_requests(None),
            vec![ChildStats::At(None), ChildStats::Skip]
        );
        Ok(())
    }
}
