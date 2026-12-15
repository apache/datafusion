// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::fmt::Formatter;
use std::sync::Arc;

use arrow::array::RecordBatch;
use arrow::compute::SortOptions;
use arrow::datatypes::{Schema, SchemaRef};
#[cfg(feature = "proto")]
use datafusion_common::internal_err;
use datafusion_common::stats::Precision;
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::utils::memory::RecordBatchMemoryCounter;
use datafusion_common::{
    ColumnStatistics, JoinSide, JoinType, Result, Statistics, assert_eq_or_internal_err,
    plan_err, project_schema,
};
use datafusion_execution::TaskContext;
use datafusion_execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion_expr::Operator;
use datafusion_physical_expr::PhysicalSortExpr;
use datafusion_physical_expr::expressions::Column as PhysicalColumn;
use datafusion_physical_expr::projection::{ProjectionMapping, ProjectionRef};
use datafusion_physical_expr::utils::collect_columns;
use datafusion_physical_expr_common::physical_expr::{
    PhysicalExprRef, fmt_sql, is_volatile,
};
use datafusion_physical_expr_common::sort_expr::{LexOrdering, OrderingRequirements};
use futures::{TryStreamExt, future::poll_fn, stream};

use crate::execution_plan::{Boundedness, EmissionType};
use crate::joins::utils::{ColumnIndex, JoinOn, OnceAsync, build_join_schema};
use crate::memory::MemoryStream;
use crate::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, Gauge, MetricBuilder, MetricsSet,
};
use crate::projection::{EmbeddedProjection, ProjectionExec, try_embed_projection};
use crate::statistics::{ChildStats, StatisticsArgs};
use crate::stream::RecordBatchStreamAdapter;
use crate::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, Distribution, ExecutionPlan,
    ExecutionPlanProperties, InputDistributionRequirements, PlanProperties,
    ReplaceChildrenOptions, SendableRecordBatchStream, validate_child_count,
};

use super::stream::{AsOfJoinStream, InputCursor, InputMemory};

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

/// A sort-merge ASOF join that emits one row for every left row.
#[derive(Debug)]
pub struct AsOfJoinExec {
    pub(super) left: Arc<dyn ExecutionPlan>,
    pub(super) right: Arc<dyn ExecutionPlan>,
    pub(super) on: JoinOn,
    pub(super) match_condition: AsOfMatchExpr,
    /// Unprojected left-join schema used to interpret `projection`.
    join_schema: SchemaRef,
    /// Information of index and left/right placement of columns.
    column_indices: Vec<ColumnIndex>,
    /// Optional indices into the full left-then-right join schema.
    pub(super) projection: Option<ProjectionRef>,
    metrics: ExecutionPlanMetricsSet,
    /// Required ordering for each left partition.
    left_ordering: LexOrdering,
    /// Required global ordering for the single right partition.
    right_ordering: LexOrdering,
    /// Shared collection future that materializes the right input only once.
    right_fut: OnceAsync<BroadcastRightInput>,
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

    /// Returns this join emitting only the columns in `projection`, in that order.
    /// The indices address the join's own schema, before any projection.
    pub fn with_projection(&self, projection: Option<Vec<usize>>) -> Result<Self> {
        Self::try_new(
            Arc::clone(&self.left),
            Arc::clone(&self.right),
            self.on.clone(),
            self.match_condition.clone(),
            projection,
        )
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
            let projection_mapping =
                ProjectionMapping::from_indices(projection, join_schema)?;
            let output_schema = project_schema(join_schema, Some(&projection))?;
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
        let match_condition = format!(
            "{} {} {}",
            fmt_sql(self.match_condition.left.as_ref()),
            self.match_condition.op,
            fmt_sql(self.match_condition.right.as_ref())
        );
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
                "{}: on=[{}], match=[{}]{}",
                Self::static_name(),
                on,
                match_condition,
                projection
            ),
            DisplayFormatType::TreeRender => {
                writeln!(f, "on={on}")?;
                writeln!(f, "match={match_condition}")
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
        // Multiple left partitions scan one shared right copy, while a single
        // left partition streams the right input directly, so equality keys do
        // not require the inputs to be co-partitioned.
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
        crate::apply_expression_roots(
            join_keys.chain([&self.match_condition.left, &self.match_condition.right]),
            f,
        )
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
                join_schema: Arc::clone(&self.join_schema),
                column_indices: self.column_indices.clone(),
                projection: self.projection.clone(),
                metrics: ExecutionPlanMetricsSet::new(),
                left_ordering: self.left_ordering.clone(),
                right_ordering: self.right_ordering.clone(),
                right_fut: Default::default(),
                cache: Arc::clone(&self.cache),
            })),
            ChildrenPropertiesMode::Recompute => Ok(Arc::new(Self::try_new(
                left,
                right,
                self.on.clone(),
                self.match_condition.clone(),
                self.projection.as_deref().map(<[usize]>::to_vec),
            )?)),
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
        let left_partitions = self.left.output_partitioning().partition_count();
        let left_stream = self.left.execute(partition, Arc::clone(&context))?;
        let metrics = BaselineMetrics::new(&self.metrics, partition);
        let output_schema = self.schema();
        let batch_size = context.session_config().batch_size();
        let (left_keys, right_keys) = self.on.iter().cloned().unzip();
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
        let left_cursor = InputCursor::new(left_stream, left_keys, left_match);
        let stream_schema = Arc::clone(&output_schema);
        let make_stream = move |right_stream, input_memory| {
            AsOfJoinStream::new(
                stream_schema,
                left_cursor,
                InputCursor::new(right_stream, right_keys, right_match),
                match_op,
                column_indices,
                batch_size,
                metrics,
                input_memory,
            )
        };
        if left_partitions == 1 {
            let right_stream = self.right.execute(0, Arc::clone(&context))?;
            let reservation = MemoryConsumer::new(format!("AsOfJoinStream[{partition}]"))
                .register(context.memory_pool());
            let peak_mem_used = MetricBuilder::new(&self.metrics)
                .peak_memory_usage("peak_mem_used", partition);
            return Ok(Box::pin(make_stream(
                right_stream,
                InputMemory::Streamed {
                    reservation,
                    peak_mem_used,
                },
            )));
        }
        let mut right_fut = self.right_fut.try_once(|| {
            let right_stream = self.right.execute(0, Arc::clone(&context))?;
            let reservation =
                MemoryConsumer::new("AsOfJoinInput").register(context.memory_pool());
            let build_mem_used = MetricBuilder::new(&self.metrics)
                .peak_memory_usage("build_mem_used", partition);
            Ok(collect_right_input(
                right_stream,
                reservation,
                build_mem_used,
            ))
        })?;
        let stream = stream::once(async move {
            let right_input = poll_fn(|cx| right_fut.get_shared(cx)).await?;
            let right_stream = right_input.stream()?;
            Ok::<SendableRecordBatchStream, datafusion_common::DataFusionError>(Box::pin(
                make_stream(
                    right_stream,
                    InputMemory::Broadcast {
                        _input: right_input,
                    },
                ),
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

        // Destructure exhaustively (no `..`) so that a newly added field is a
        // compile error here instead of being silently left out of the proto.
        let Self {
            left,
            right,
            on,
            match_condition,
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
        let match_operator = match match_condition.op {
            Operator::Lt => protobuf::AsOfMatchOperator::Lt,
            Operator::LtEq => protobuf::AsOfMatchOperator::LtEq,
            Operator::Gt => protobuf::AsOfMatchOperator::Gt,
            Operator::GtEq => protobuf::AsOfMatchOperator::GtEq,
            op => {
                return internal_err!(
                    "AsOfJoinExec cannot serialize unsupported match operator {op}"
                );
            }
        };

        Ok(Some(protobuf::PhysicalPlanNode {
            physical_plan_type: Some(
                protobuf::physical_plan_node::PhysicalPlanType::AsOfJoin(Box::new(
                    protobuf::AsOfJoinExecNode {
                        left: Some(Box::new(left)),
                        right: Some(Box::new(right)),
                        on,
                        left_match_expr: Some(ctx.encode_expr(&match_condition.left)?),
                        right_match_expr: Some(ctx.encode_expr(&match_condition.right)?),
                        match_operator: match_operator.into(),
                        // Proto3 `repeated` cannot distinguish `None` from
                        // `Some(vec![])`; preserve the empty projection with
                        // the invalid column-index sentinel used by hash join.
                        projection: match projection.as_ref() {
                            None => Vec::new(),
                            Some(projection) if projection.is_empty() => vec![u32::MAX],
                            Some(projection) => {
                                projection.iter().map(|index| *index as u32).collect()
                            }
                        },
                    },
                )),
            ),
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

        let asof_join = crate::expect_plan_variant!(
            node,
            protobuf::physical_plan_node::PhysicalPlanType::AsOfJoin,
            "AsOfJoinExec",
        );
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
        let match_operator = protobuf::AsOfMatchOperator::try_from(*match_operator)
            .map_err(|_| {
                datafusion_common::internal_datafusion_err!(
                    "AsOfJoinExec: unknown AsOfMatchOperator {}",
                    match_operator
                )
            })?;
        let op = match match_operator {
            protobuf::AsOfMatchOperator::Lt => Operator::Lt,
            protobuf::AsOfMatchOperator::LtEq => Operator::LtEq,
            protobuf::AsOfMatchOperator::Gt => Operator::Gt,
            protobuf::AsOfMatchOperator::GtEq => Operator::GtEq,
            protobuf::AsOfMatchOperator::Unspecified => {
                return internal_err!("AsOfJoinExec match operator must be specified");
            }
        };

        // Preserve the empty-projection sentinel written by `try_to_proto`.
        let projection = match projection.as_slice() {
            [] => None,
            [u32::MAX] => Some(Vec::new()),
            indices => Some(indices.iter().map(|index| *index as usize).collect()),
        };

        Ok(Arc::new(Self::try_new(
            left,
            right,
            on,
            AsOfMatchExpr::new(left_match, op, right_match),
            projection,
        )?))
    }
}

/// Materialized right input shared by every left output partition.
pub(super) struct BroadcastRightInput {
    /// Schema retained even when the input has no batches.
    schema: SchemaRef,
    /// Ordered right batches; their buffers are shared without copying.
    batches: Vec<RecordBatch>,
    /// Holds the memory-pool reservation for as long as the batches are shared.
    _reservation: MemoryReservation,
}

impl BroadcastRightInput {
    fn stream(&self) -> Result<SendableRecordBatchStream> {
        Ok(Box::pin(MemoryStream::try_new(
            self.batches.clone(),
            Arc::clone(&self.schema),
            None,
        )?))
    }
}

async fn collect_right_input(
    input: SendableRecordBatchStream,
    reservation: MemoryReservation,
    build_mem_used: Gauge,
) -> Result<BroadcastRightInput> {
    let schema = input.schema();
    let mut memory_counter = RecordBatchMemoryCounter::new();
    let batches = input
        .try_fold(Vec::new(), |mut batches, batch| {
            let batch_size = memory_counter.count_batch(&batch);
            futures::future::ready(reservation.try_grow(batch_size).map(|_| {
                build_mem_used.add(batch_size);
                batches.push(batch);
                batches
            }))
        })
        .await?;
    Ok(BroadcastRightInput {
        schema,
        batches,
        _reservation: reservation,
    })
}

/// Validates all invariants required by the forward-only ASOF state machine.
fn validate_asof_join(
    left: &dyn ExecutionPlan,
    right: &dyn ExecutionPlan,
    on: &JoinOn,
    match_condition: &AsOfMatchExpr,
) -> Result<()> {
    if !matches!(
        match_condition.op,
        Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq
    ) {
        return plan_err!(
            "AsOfJoinExec requires <, <=, >, or >=, found {}",
            match_condition.op
        );
    }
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
