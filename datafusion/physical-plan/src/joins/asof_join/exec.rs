// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::fmt::Formatter;
use std::sync::Arc;

use arrow::compute::SortOptions;
use arrow::datatypes::{Schema, SchemaRef};
use datafusion_common::config::{AsOfJoinMode, ConfigOptions};
#[cfg(feature = "proto")]
use datafusion_common::internal_err;
use datafusion_common::stats::Precision;
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::{
    ColumnStatistics, JoinSide, JoinType, Result, Statistics, assert_eq_or_internal_err,
    plan_err, project_schema,
};
use datafusion_execution::TaskContext;
use datafusion_execution::memory_pool::MemoryConsumer;
use datafusion_expr::Operator;
use datafusion_physical_expr::PhysicalSortExpr;
use datafusion_physical_expr::expressions::Column as PhysicalColumn;
use datafusion_physical_expr::projection::{ProjectionMapping, ProjectionRef};
use datafusion_physical_expr::utils::collect_columns;
use datafusion_physical_expr_common::physical_expr::{
    PhysicalExprRef, fmt_sql, is_volatile,
};
use datafusion_physical_expr_common::sort_expr::{LexOrdering, OrderingRequirements};

use crate::common::spawn_buffered;
use crate::execution_plan::{Boundedness, EmissionType};
use crate::joins::utils::{ColumnIndex, JoinOn, OnceAsync, build_join_schema};
use crate::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet, Time,
};
use crate::projection::{EmbeddedProjection, ProjectionExec, try_embed_projection};
use crate::statistics::{ChildStats, StatisticsArgs, StatisticsContext};
use crate::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, Distribution, ExecutionPlan,
    ExecutionPlanProperties, InputDistributionRequirements, PlanProperties,
    ReplaceChildrenOptions, SendableRecordBatchStream, validate_child_count,
};

use super::asof_processor::AsOfProcessor;
use super::input::{BroadcastRightInput, EvaluatedBatchStream, evaluate_stream};
use super::stream::AsOfJoinStream;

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

/// The physical mode after resolving [`AsOfJoinMode::Auto`].
///
/// It also stores any runtime state specific to the chosen mode.
#[derive(Debug)]
enum ExecutionMode {
    Broadcast(OnceAsync<BroadcastRightInput>),
    Partitioned,
}

impl ExecutionMode {
    fn broadcast() -> Self {
        Self::Broadcast(OnceAsync::default())
    }

    /// Preserve the mode without sharing the broadcast input across executions.
    fn fresh(&self) -> Self {
        match self {
            Self::Broadcast(_) => Self::broadcast(),
            Self::Partitioned => Self::Partitioned,
        }
    }
}

/// A sort-merge ASOF join that emits one row for every left row.
///
/// Before projection, the [output schema](JoinType#output-schema)
/// follows the rules for a left outer join.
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
    mode: ExecutionMode,
    metrics: ExecutionPlanMetricsSet,
    /// Required ordering for each left partition.
    left_ordering: LexOrdering,
    /// Required ordering for each right partition.
    right_ordering: LexOrdering,
    cache: Arc<PlanProperties>,
}

impl AsOfJoinExec {
    /// Creates a bounded ASOF join over sorted inputs. The join runs in
    /// [`AsOfJoinMode::Broadcast`] unless [`Self::choose_partition_mode`]
    /// chooses otherwise.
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
        Self::try_new_with_mode(
            left,
            right,
            on,
            match_condition,
            projection,
            ExecutionMode::broadcast(),
        )
    }

    /// [`Self::try_new`] for a join whose mode is already chosen, such as a
    /// copy of an existing join.
    fn try_new_with_mode(
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
        on: JoinOn,
        match_condition: AsOfMatchExpr,
        projection: Option<Vec<usize>>,
        mode: ExecutionMode,
    ) -> Result<Self> {
        validate_asof_join(left.as_ref(), right.as_ref(), &on, &match_condition, &mode)?;
        let left_schema = left.schema();
        let right_schema = right.schema();
        let (join_schema, column_indices) =
            build_join_schema(&left_schema, &right_schema, &JoinType::Left);
        let join_schema = Arc::new(join_schema);
        let projection: Option<ProjectionRef> = projection.map(Into::into);
        let sort_options = SortOptions {
            descending: false,
            nulls_first: true,
        };
        let mut left_sort_exprs = on
            .iter()
            .map(|(left, _)| PhysicalSortExpr {
                expr: Arc::clone(left),
                options: sort_options,
            })
            .collect::<Vec<_>>();
        left_sort_exprs.push(PhysicalSortExpr {
            expr: Arc::clone(&match_condition.left),
            options: sort_options,
        });
        let mut right_sort_exprs = on
            .iter()
            .map(|(_, right)| PhysicalSortExpr {
                expr: Arc::clone(right),
                options: sort_options,
            })
            .collect::<Vec<_>>();
        right_sort_exprs.push(PhysicalSortExpr {
            expr: Arc::clone(&match_condition.right),
            options: sort_options,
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
            mode,
            metrics: ExecutionPlanMetricsSet::new(),
            left_ordering,
            right_ordering,
            cache,
        })
    }

    /// Chooses the execution mode of this join, [`AsOfJoinMode::Broadcast`] or
    /// [`AsOfJoinMode::Partitioned`], and returns the join in that mode.
    ///
    /// # When the mode is chosen
    ///
    /// This method is called once, during initial physical planning, and the
    /// mode does not change afterwards.
    ///
    /// This is a simplification. A later optimizer rule can rewrite an input
    /// so that the other mode would be better, for example by making the right
    /// side small enough to favor broadcast. Such cases are ignored for now.
    ///
    /// # How the mode is chosen
    ///
    /// The first rule that applies decides:
    ///
    /// 1. No equality keys: broadcast, because there is nothing to partition
    ///    on.
    /// 2. `datafusion.optimizer.asof_join_mode` is `broadcast` or
    ///    `partitioned`: that mode. Use it when rule 3 chooses badly, for
    ///    example when a few keys hold most of the rows.
    /// 3. `auto`: broadcast if any of these holds, otherwise partitioned.
    ///    Unknown statistics never choose broadcast.
    ///    - The right input is below configured threshold.
    ///    - `repartition_joins` is off or `target_partitions` is 1.
    ///
    /// Examples for `ON l.symbol = r.symbol` with `auto` and 8 target
    /// partitions:
    ///
    /// ```text
    /// right input has 1K rows    -> Broadcast
    /// right input has 50M rows   -> Partitioned
    /// ```
    ///
    /// # Public Only for Internal Use:
    ///
    /// This is not a public API and is for internal use only; see [API policy] for details.
    ///
    /// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
    #[doc(hidden)]
    pub fn choose_partition_mode(
        mut self,
        config: &ConfigOptions,
        statistics: &StatisticsContext,
    ) -> Result<Self> {
        self.mode = match config.optimizer.asof_join_mode {
            // Without equality keys there is nothing to partition on.
            _ if self.on.is_empty() => ExecutionMode::broadcast(),
            AsOfJoinMode::Auto => self.choose_auto_mode(config, statistics)?,
            AsOfJoinMode::Broadcast => ExecutionMode::broadcast(),
            AsOfJoinMode::Partitioned => ExecutionMode::Partitioned,
        };
        Ok(self)
    }

    /// Chooses the mode for `auto`, for a join that has equality keys. See
    /// [`Self::choose_partition_mode`] for the heuristic.
    fn choose_auto_mode(
        &self,
        config: &ConfigOptions,
        statistics: &StatisticsContext,
    ) -> Result<ExecutionMode> {
        let optimizer = &config.optimizer;
        if config.execution.target_partitions <= 1 || !optimizer.repartition_joins {
            return Ok(ExecutionMode::broadcast());
        }

        let right_stats =
            statistics.compute(self.right.as_ref(), &StatisticsArgs::new())?;
        let right_is_small = match right_stats.total_byte_size.get_value() {
            Some(bytes) => *bytes < optimizer.asof_join_broadcast_threshold,
            None => right_stats
                .num_rows
                .get_value()
                .is_some_and(|rows| *rows < optimizer.asof_join_broadcast_threshold_rows),
        };
        Ok(if right_is_small {
            ExecutionMode::broadcast()
        } else {
            ExecutionMode::Partitioned
        })
    }

    /// The execution mode: [`AsOfJoinMode::Broadcast`] or
    /// [`AsOfJoinMode::Partitioned`].
    pub fn mode(&self) -> AsOfJoinMode {
        match self.mode {
            ExecutionMode::Broadcast(_) => AsOfJoinMode::Broadcast,
            ExecutionMode::Partitioned => AsOfJoinMode::Partitioned,
        }
    }

    /// Returns this join emitting only the columns in `projection`, in that order.
    /// The indices address the join's own schema, before any projection.
    pub fn with_projection(&self, projection: Option<Vec<usize>>) -> Result<Self> {
        Self::try_new_with_mode(
            Arc::clone(&self.left),
            Arc::clone(&self.right),
            self.on.clone(),
            self.match_condition.clone(),
            projection,
            self.mode.fresh(),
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

    /// Streams the matching right partition or replays the shared right input.
    fn execute_right(
        &self,
        partition: usize,
        context: &Arc<TaskContext>,
        elapsed_compute: &Time,
    ) -> Result<EvaluatedBatchStream> {
        let evaluate = |input| {
            evaluate_stream(
                input,
                JoinSide::Right,
                self.on.iter().map(|(_, right)| right),
                &self.match_condition.right,
                elapsed_compute,
            )
        };
        let right_partitions = self.right.output_partitioning().partition_count();
        match &self.mode {
            ExecutionMode::Partitioned => {
                let left_partitions = self.left.output_partitioning().partition_count();
                assert_eq_or_internal_err!(
                    left_partitions,
                    right_partitions,
                    "Partitioned AsOfJoinExec requires as many right partitions as left partitions, found {right_partitions} and {left_partitions}"
                );
                // The processor reads the left input first. Start the right input
                // now, so that its sort runs at the same time as the left sort
                // instead of after it.
                let right = self.right.execute(partition, Arc::clone(context))?;
                Ok(evaluate(spawn_buffered(right, 1)))
            }
            ExecutionMode::Broadcast(right_fut) => {
                assert_eq_or_internal_err!(
                    right_partitions,
                    1,
                    "AsOfJoinExec requires one right partition, found {right_partitions}"
                );
                let input = right_fut.try_once(|| {
                    let right = self.right.execute(0, Arc::clone(context))?;
                    let reservation = MemoryConsumer::new("AsOfJoinInput")
                        .register(context.memory_pool());
                    let build_mem_used = MetricBuilder::new(&self.metrics)
                        .peak_memory_usage("build_mem_used", partition);
                    Ok(BroadcastRightInput::collect(
                        evaluate(right),
                        reservation,
                        build_mem_used,
                    ))
                })?;
                Ok(BroadcastRightInput::replay(input))
            }
        }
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
                "{}: mode={:?}, on=[{}], match=[{}]{}",
                Self::static_name(),
                self.mode(),
                on,
                match_condition,
                projection
            ),
            DisplayFormatType::TreeRender => {
                writeln!(f, "mode={:?}", self.mode())?;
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
        if matches!(self.mode, ExecutionMode::Partitioned) {
            let (left_keys, right_keys) = self.on.iter().cloned().unzip();
            return InputDistributionRequirements::co_partitioned(vec![
                Distribution::KeyPartitioned(left_keys),
                Distribution::KeyPartitioned(right_keys),
            ]);
        }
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
                mode: self.mode.fresh(),
                metrics: ExecutionPlanMetricsSet::new(),
                left_ordering: self.left_ordering.clone(),
                right_ordering: self.right_ordering.clone(),
                cache: Arc::clone(&self.cache),
            })),
            ChildrenPropertiesMode::Recompute => Ok(Arc::new(Self::try_new_with_mode(
                left,
                right,
                self.on.clone(),
                self.match_condition.clone(),
                self.projection.as_deref().map(<[usize]>::to_vec),
                self.mode.fresh(),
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
        let metrics = BaselineMetrics::new(&self.metrics, partition);
        let elapsed_compute = metrics.elapsed_compute();
        let left = evaluate_stream(
            self.left.execute(partition, Arc::clone(&context))?,
            JoinSide::Left,
            self.on.iter().map(|(left, _)| left),
            &self.match_condition.left,
            elapsed_compute,
        );
        let right = self.execute_right(partition, &context, elapsed_compute)?;
        let schema = self.schema();
        let column_indices = match self.projection.as_ref() {
            Some(projection) => projection
                .iter()
                .map(|index| self.column_indices[*index].clone())
                .collect(),
            None => self.column_indices.clone(),
        };
        let processor = AsOfProcessor::new(
            self.on.len(),
            self.match_condition.op,
            Arc::clone(&schema),
            column_indices,
            context.session_config().batch_size(),
        );
        let stream = AsOfJoinStream {
            schema,
            left,
            right,
            processor,
            metrics,
        };
        Ok(stream.into_stream())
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
            mode,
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
                        mode: match mode {
                            ExecutionMode::Partitioned => {
                                protobuf::AsOfJoinMode::Partitioned
                            }
                            ExecutionMode::Broadcast(_) => {
                                protobuf::AsOfJoinMode::Broadcast
                            }
                        }
                        .into(),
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
            mode,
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

        let mode = match protobuf::AsOfJoinMode::try_from(*mode).map_err(|_| {
            datafusion_common::internal_datafusion_err!(
                "AsOfJoinExec: unknown AsOfJoinMode {}",
                mode
            )
        })? {
            protobuf::AsOfJoinMode::Broadcast => ExecutionMode::broadcast(),
            protobuf::AsOfJoinMode::Partitioned => ExecutionMode::Partitioned,
        };

        Ok(Arc::new(Self::try_new_with_mode(
            left,
            right,
            on,
            AsOfMatchExpr::new(left_match, op, right_match),
            projection,
            mode,
        )?))
    }
}

/// Validates the execution mode and expressions of an ASOF join.
fn validate_asof_join(
    left: &dyn ExecutionPlan,
    right: &dyn ExecutionPlan,
    on: &JoinOn,
    match_condition: &AsOfMatchExpr,
    mode: &ExecutionMode,
) -> Result<()> {
    if matches!(mode, ExecutionMode::Partitioned) && on.is_empty() {
        return plan_err!("Partitioned AsOfJoinExec requires at least one equality key");
    }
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
