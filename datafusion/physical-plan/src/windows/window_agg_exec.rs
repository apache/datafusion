// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Stream and channel implementations for window function expressions.

use std::sync::Arc;

#[cfg(feature = "proto")]
use super::proto::{decode_physical_window_expr, encode_physical_window_expr};
use super::utils::{compute_window_aggregates, create_schema};
use crate::execution_plan::{CardinalityEffect, EmissionType};
use crate::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use crate::statistics::{ChildStats, StatisticsArgs};
use crate::stream::{EmptyRecordBatchStream, ObservedStream, RecordBatchStreamAdapter};
use crate::windows::{
    calc_requirements, get_ordered_partition_by_indices, get_partition_by_sort_exprs,
    window_equivalence_properties,
};
use crate::{
    ChildrenPropertiesMode, ColumnStatistics, DisplayAs, DisplayFormatType, Distribution,
    ExecutionPlan, ExecutionPlanProperties, InputDistributionRequirements, PhysicalExpr,
    PlanProperties, ReplaceChildrenOptions, SendableRecordBatchStream, Statistics,
    WindowExpr, validate_child_count,
};

use arrow::array::{Array, ArrayRef};
use arrow::compute::{concat_batches, filter as arrow_filter};
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use datafusion_common::cast::as_boolean_array;
use datafusion_common::stats::Precision;
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::utils::evaluate_partition_ranges;
use datafusion_common::{Result, assert_eq_or_internal_err, internal_err, plan_err};
use datafusion_execution::{TaskContext, async_try_stream};
use datafusion_expr::Accumulator;
use datafusion_physical_expr::window::{AggregateWindowExpr, PlainAggregateWindowExpr};
use datafusion_physical_expr_common::sort_expr::{
    OrderingRequirements, PhysicalSortExpr,
};

use futures::StreamExt;

/// Window execution plan
#[derive(Debug, Clone)]
pub struct WindowAggExec {
    /// Input plan
    pub(crate) input: Arc<dyn ExecutionPlan>,
    /// Window function expression
    window_expr: Vec<Arc<dyn WindowExpr>>,
    /// Schema after the window is run
    schema: SchemaRef,
    /// Execution metrics
    metrics: ExecutionPlanMetricsSet,
    /// Partition by indices that defines preset for existing ordering
    // see `get_ordered_partition_by_indices` for more details.
    ordered_partition_by_indices: Vec<usize>,
    /// Cache holding plan properties like equivalences, output partitioning etc.
    cache: Arc<PlanProperties>,
    /// If `can_partition` is false, partition_keys is always empty.
    can_repartition: bool,
}

impl WindowAggExec {
    /// Create a new execution plan for window aggregates
    pub fn try_new(
        window_expr: Vec<Arc<dyn WindowExpr>>,
        input: Arc<dyn ExecutionPlan>,
        can_repartition: bool,
    ) -> Result<Self> {
        let Some(first_window_expr) = window_expr.first() else {
            return plan_err!("WindowAggExec requires at least one window expression");
        };
        let schema = create_schema(&input.schema(), &window_expr)?;
        let schema = Arc::new(schema);

        let ordered_partition_by_indices =
            get_ordered_partition_by_indices(first_window_expr.partition_by(), &input)?;
        let cache = Self::compute_properties(&schema, &input, &window_expr)?;
        Ok(Self {
            input,
            window_expr,
            schema,
            metrics: ExecutionPlanMetricsSet::new(),
            ordered_partition_by_indices,
            cache: Arc::new(cache),
            can_repartition,
        })
    }

    /// Window expressions
    pub fn window_expr(&self) -> &[Arc<dyn WindowExpr>] {
        &self.window_expr
    }

    /// Input plan
    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }

    /// Return the output sort order of partition keys: For example
    /// OVER(PARTITION BY a, ORDER BY b) -> would give sorting of the column a
    // We are sure that partition by columns are always at the beginning of sort_keys
    // Hence returned `PhysicalSortExpr` corresponding to `PARTITION BY` columns can be used safely
    // to calculate partition separation points
    pub fn partition_by_sort_keys(&self) -> Result<Vec<PhysicalSortExpr>> {
        let partition_by = self.window_expr()[0].partition_by();
        get_partition_by_sort_exprs(
            &self.input,
            partition_by,
            &self.ordered_partition_by_indices,
        )
    }

    /// This function creates the cache object that stores the plan properties such as schema, equivalence properties, ordering, partitioning, etc.
    fn compute_properties(
        schema: &SchemaRef,
        input: &Arc<dyn ExecutionPlan>,
        window_exprs: &[Arc<dyn WindowExpr>],
    ) -> Result<PlanProperties> {
        // Calculate equivalence properties:
        let eq_properties = window_equivalence_properties(schema, input, window_exprs)?;

        // Get output partitioning:
        // Because we can have repartitioning using the partition keys this
        // would be either 1 or more than 1 depending on the presence of repartitioning.
        let output_partitioning = input.output_partitioning().clone();

        // Construct properties cache:
        Ok(PlanProperties::new(
            eq_properties,
            output_partitioning,
            // TODO: Emission type and boundedness information can be enhanced here
            EmissionType::Final,
            input.boundedness(),
        ))
    }

    pub fn partition_keys(&self) -> Vec<Arc<dyn PhysicalExpr>> {
        if !self.can_repartition {
            vec![]
        } else {
            let all_partition_keys = self
                .window_expr()
                .iter()
                .map(|expr| expr.partition_by().to_vec())
                .collect::<Vec<_>>();

            all_partition_keys
                .into_iter()
                .min_by_key(|s| s.len())
                .unwrap_or_else(Vec::new)
        }
    }
}

impl DisplayAs for WindowAggExec {
    fn fmt_as(
        &self,
        t: DisplayFormatType,
        f: &mut std::fmt::Formatter,
    ) -> std::fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(f, "WindowAggExec: ")?;
                let g: Vec<String> = self
                    .window_expr
                    .iter()
                    .map(|e| {
                        format!(
                            "{}: {:?}, frame: {:?}",
                            e.name().to_owned(),
                            e.field(),
                            e.get_window_frame()
                        )
                    })
                    .collect();
                write!(f, "wdw=[{}]", g.join(", "))?;
            }
            DisplayFormatType::TreeRender => {
                let g: Vec<String> = self
                    .window_expr
                    .iter()
                    .map(|e| e.name().to_owned().to_string())
                    .collect();
                writeln!(f, "select_list={}", g.join(", "))?;
            }
        }
        Ok(())
    }
}

impl ExecutionPlan for WindowAggExec {
    fn name(&self) -> &'static str {
        "WindowAggExec"
    }

    /// Return a reference to Any that can be used for downcasting
    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        let expressions = self.window_expr.iter().flat_map(|window_expr| {
            let expressions = window_expr.all_expressions();
            expressions
                .args
                .into_iter()
                .chain(expressions.partition_by_exprs)
                .chain(expressions.order_by_exprs)
        });
        crate::apply_expression_roots(expressions, f)
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
        let partition_bys = self.window_expr()[0].partition_by();
        let order_keys = self.window_expr()[0].order_by();
        if self.ordered_partition_by_indices.len() < partition_bys.len() {
            vec![calc_requirements(partition_bys, order_keys)]
        } else {
            let partition_bys = self
                .ordered_partition_by_indices
                .iter()
                .map(|idx| &partition_bys[*idx]);
            vec![calc_requirements(partition_bys, order_keys)]
        }
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        self.input_distribution_requirements().into_per_child()
    }

    fn input_distribution_requirements(&self) -> InputDistributionRequirements {
        if self.partition_keys().is_empty() {
            InputDistributionRequirements::new(vec![Distribution::SinglePartition])
        } else {
            InputDistributionRequirements::new(vec![Distribution::KeyPartitioned(
                self.partition_keys(),
            )])
        }
    }

    fn replace_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
        options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        validate_child_count!(self, children);
        match options.children_properties {
            ChildrenPropertiesMode::Keep => Ok(Arc::new(Self {
                input: children.swap_remove(0),
                metrics: ExecutionPlanMetricsSet::new(),
                ..Self::clone(&*self)
            })),
            ChildrenPropertiesMode::Recompute => Ok(Arc::new(WindowAggExec::try_new(
                self.window_expr.clone(),
                children.swap_remove(0),
                true,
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
        let batch_size = context.session_config().batch_size();
        let input = self.input.execute(partition, context)?;
        let stream = WindowAggStream::new(
            Arc::clone(&self.schema),
            self.window_expr.clone(),
            input,
            BaselineMetrics::new(&self.metrics, partition),
            self.partition_by_sort_keys()?,
            self.ordered_partition_by_indices.clone(),
            batch_size,
        )?
        .into_stream();
        Ok(stream)
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner().with_output_rows_skew())
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition)]
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        let input_stat = input_stats[0].as_ref().clone();
        let win_cols = self.window_expr.len();
        let input_cols = self.input.schema().fields().len();
        // TODO stats: some windowing function will maintain invariants such as min, max...
        let mut column_statistics = Vec::with_capacity(win_cols + input_cols);
        // copy stats of the input to the beginning of the schema.
        column_statistics.extend(input_stat.column_statistics);
        for _ in 0..win_cols {
            column_statistics.push(ColumnStatistics::new_unknown())
        }
        Ok(Arc::new(Statistics {
            num_rows: input_stat.num_rows,
            column_statistics,
            total_byte_size: Precision::Absent,
        }))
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

        // Exhaustive destructure: adding a field to `WindowAggExec` without
        // deciding how it is serialized is a compile error, not a silent
        // round-trip gap.
        let Self {
            input,
            window_expr,
            // Derived at construction by `create_schema` from the input schema
            // and the window expressions.
            schema: _,
            // Runtime execution state, rebuilt empty on decode.
            metrics: _,
            // Derived at construction by `get_ordered_partition_by_indices`.
            ordered_partition_by_indices: _,
            // Derived at construction by `Self::compute_properties`.
            cache: _,
            // No wire field of its own; it is folded into `partition_keys`
            // below, since `partition_keys()` returns an empty vec when this is
            // false and the decoder recovers it as `!partition_keys.is_empty()`.
            can_repartition: _,
        } = self;

        let input = ctx.encode_child(input)?;
        let window_expr = window_expr
            .iter()
            .map(|expr| encode_physical_window_expr(expr, ctx))
            .collect::<Result<Vec<_>>>()?;
        let partition_keys = self
            .partition_keys()
            .iter()
            .map(|expr| ctx.encode_expr(expr))
            .collect::<Result<Vec<_>>>()?;

        Ok(Some(protobuf::PhysicalPlanNode {
            physical_plan_type: Some(
                protobuf::physical_plan_node::PhysicalPlanType::Window(Box::new(
                    protobuf::WindowAggExecNode {
                        input: Some(Box::new(input)),
                        window_expr,
                        partition_keys,
                        // `None` distinguishes a `WindowAggExec` from a
                        // `BoundedWindowAggExec` on the shared `Window` variant.
                        input_order_mode: None,
                    },
                )),
            ),
        }))
    }
}

#[cfg(feature = "proto")]
impl WindowAggExec {
    /// Reconstruct a window plan from its protobuf representation.
    ///
    /// This returns a [`WindowAggExec`] when `input_order_mode` is absent and a
    /// [`BoundedWindowAggExec`] when it is present.
    ///
    /// [`BoundedWindowAggExec`]: crate::windows::BoundedWindowAggExec
    pub fn try_from_proto(
        node: &datafusion_proto_models::protobuf::PhysicalPlanNode,
        ctx: &crate::proto::ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        use super::BoundedWindowAggExec;
        use crate::InputOrderMode;
        use datafusion_common::utils::usize_from_wire;
        use datafusion_proto_models::protobuf;
        use protobuf::window_agg_exec_node::InputOrderMode as ProtoInputOrderMode;

        let window_agg = crate::expect_plan_variant!(
            node,
            protobuf::physical_plan_node::PhysicalPlanType::Window,
            "WindowAggExec",
        );
        // Exhaustive destructure: a new field on `WindowAggExecNode` is a
        // compile error here rather than a silently ignored wire field.
        let protobuf::WindowAggExecNode {
            input,
            window_expr,
            partition_keys,
            input_order_mode,
        } = window_agg.as_ref();

        let input =
            ctx.decode_required_child(input.as_deref(), "WindowAggExec", "input")?;
        let input_schema = input.schema();
        let window_expr = window_expr
            .iter()
            .map(|expr| decode_physical_window_expr(expr, ctx, input_schema.as_ref()))
            .collect::<Result<Vec<_>>>()?;
        let partition_keys = partition_keys
            .iter()
            .map(|expr| ctx.decode_expr(expr, input_schema.as_ref()))
            .collect::<Result<Vec<_>>>()?;

        if let Some(input_order_mode) = input_order_mode.as_ref() {
            let input_order_mode = match input_order_mode {
                ProtoInputOrderMode::Linear(_) => InputOrderMode::Linear,
                ProtoInputOrderMode::PartiallySorted(
                    protobuf::PartiallySortedInputOrderMode { columns },
                ) => InputOrderMode::PartiallySorted(
                    columns
                        .iter()
                        .map(|column| {
                            usize_from_wire(*column, "WindowAggExec", "columns")
                        })
                        .collect::<Result<Vec<_>>>()?,
                ),
                ProtoInputOrderMode::Sorted(_) => InputOrderMode::Sorted,
            };
            Ok(Arc::new(BoundedWindowAggExec::try_new(
                window_expr,
                input,
                input_order_mode,
                // `can_repartition` has no wire field: the encoder writes an
                // empty `partition_keys` when it is false.
                !partition_keys.is_empty(),
            )?))
        } else {
            Ok(Arc::new(WindowAggExec::try_new(
                window_expr,
                input,
                // See above: `can_repartition` is recovered from `partition_keys`.
                !partition_keys.is_empty(),
            )?))
        }
    }
}

/// stream for window aggregation plan
pub struct WindowAggStream {
    schema: SchemaRef,
    input: SendableRecordBatchStream,
    batches: Vec<RecordBatch>,
    window_expr: Vec<Arc<dyn WindowExpr>>,
    partition_by_sort_keys: Vec<PhysicalSortExpr>,
    baseline_metrics: BaselineMetrics,
    ordered_partition_by_indices: Vec<usize>,
    /// Maximum number of rows in an output batch, and in one call that
    /// evaluates several partitions
    batch_size: usize,
}

impl WindowAggStream {
    /// Create a new WindowAggStream
    pub fn new(
        schema: SchemaRef,
        window_expr: Vec<Arc<dyn WindowExpr>>,
        input: SendableRecordBatchStream,
        baseline_metrics: BaselineMetrics,
        partition_by_sort_keys: Vec<PhysicalSortExpr>,
        ordered_partition_by_indices: Vec<usize>,
        batch_size: usize,
    ) -> Result<Self> {
        // In WindowAggExec all partition by columns should be ordered.
        assert_eq_or_internal_err!(
            window_expr[0].partition_by().len(),
            ordered_partition_by_indices.len(),
            "All partition by columns should have an ordering"
        );
        Ok(Self {
            schema,
            input,
            batches: vec![],
            window_expr,
            baseline_metrics,
            partition_by_sort_keys,
            ordered_partition_by_indices,
            batch_size,
        })
    }

    fn constant_unpartitioned_accumulators(
        &self,
    ) -> Result<Option<Vec<Box<dyn Accumulator>>>> {
        let mut accumulators = Vec::new();
        for expr in &self.window_expr {
            let Some(plain) = expr.as_any().downcast_ref::<PlainAggregateWindowExpr>()
            else {
                return Ok(None);
            };
            if !plain.partition_by().is_empty() || !plain.is_constant_in_partition() {
                return Ok(None);
            }
            accumulators.push(plain.get_accumulator()?);
        }
        Ok(Some(accumulators))
    }

    fn update_constant_accumulators(
        &self,
        batch: &RecordBatch,
        accumulators: &mut [Box<dyn Accumulator>],
    ) -> Result<()> {
        let _timer = self.baseline_metrics.elapsed_compute().timer();
        for (expr, acc) in self.window_expr.iter().zip(accumulators.iter_mut()) {
            let Some(plain) = expr.as_any().downcast_ref::<PlainAggregateWindowExpr>()
            else {
                return internal_err!(
                    "expected PlainAggregateWindowExpr in constant_unpartitioned_accumulators"
                );
            };
            let mut values = plain.evaluate_args(batch)?;
            if let Some(filter_expr) = plain.filter_expr() {
                let mask_arr =
                    filter_expr.evaluate(batch)?.into_array(batch.num_rows())?;
                let mask = as_boolean_array(&mask_arr)?;
                values = values
                    .iter()
                    .map(|arr| Ok(arrow_filter(arr.as_ref(), mask)?))
                    .collect::<Result<Vec<_>>>()?;
            }
            if values.first().is_none_or(|a| !a.is_empty()) {
                acc.update_batch(&values)?;
            }
        }
        Ok(())
    }

    fn compute_aggregates(&self) -> Result<Option<RecordBatch>> {
        // record compute time on drop
        let _timer = self.baseline_metrics.elapsed_compute().timer();

        let batch = concat_batches(&self.input.schema(), &self.batches)?;
        if batch.num_rows() == 0 {
            return Ok(None);
        }

        let partition_by_sort_keys = self
            .ordered_partition_by_indices
            .iter()
            .map(|idx| self.partition_by_sort_keys[*idx].evaluate_to_sort_column(&batch))
            .collect::<Result<Vec<_>>>()?;
        let partition_points =
            evaluate_partition_ranges(batch.num_rows(), &partition_by_sort_keys)?;
        let columns = compute_window_aggregates(
            &self.window_expr,
            &batch,
            &partition_points,
            self.batch_size,
        )?;

        // combine with the original cols
        // note the setup of window aggregates is that they newly calculated window
        // expression results are always appended to the columns
        let mut batch_columns = batch.columns().to_vec();
        // calculate window cols
        batch_columns.extend_from_slice(&columns);
        Ok(Some(RecordBatch::try_new(
            Arc::clone(&self.schema),
            batch_columns,
        )?))
    }
}

impl WindowAggStream {
    fn into_stream(mut self) -> SendableRecordBatchStream {
        let schema = Arc::clone(&self.schema);
        let metrics = self.baseline_metrics.clone();
        let stream = async_try_stream(|mut emitter| async move {
            if let Some(mut accumulators) = self.constant_unpartitioned_accumulators()? {
                let mut max_batch_rows = 0usize;
                while let Some(batch) = self.input.next().await.transpose()? {
                    if batch.num_rows() == 0 {
                        continue;
                    }
                    self.update_constant_accumulators(&batch, &mut accumulators)?;
                    max_batch_rows = max_batch_rows.max(batch.num_rows());
                    self.batches.push(batch);
                }
                let input_schema = self.input.schema();
                drop(std::mem::replace(
                    &mut self.input,
                    Box::pin(EmptyRecordBatchStream::new(input_schema)),
                ));
                if self.batches.is_empty() {
                    return Ok(());
                }

                // Materialize one reusable constant column capped at `batch_size`
                // instead of repeating the scalar across the full concatenated stream.
                let max_chunk_rows = max_batch_rows.min(self.batch_size);
                let const_columns: Vec<ArrayRef> = {
                    let _timer = self.baseline_metrics.elapsed_compute().timer();
                    accumulators
                        .into_iter()
                        .map(|mut acc| acc.evaluate()?.to_array_of_size(max_chunk_rows))
                        .collect::<Result<Vec<_>>>()?
                };

                for input_batch in self.batches.drain(..) {
                    let num_rows = input_batch.num_rows();
                    for chunk_start in (0..num_rows).step_by(self.batch_size) {
                        let chunk_len = self.batch_size.min(num_rows - chunk_start);
                        let out_batch = {
                            let _timer = self.baseline_metrics.elapsed_compute().timer();
                            let chunk = input_batch.slice(chunk_start, chunk_len);
                            let mut cols = Vec::with_capacity(self.schema.fields().len());
                            cols.extend_from_slice(chunk.columns());
                            for col in &const_columns {
                                cols.push(col.slice(0, chunk_len));
                            }
                            RecordBatch::try_new(Arc::clone(&self.schema), cols)?
                        };
                        emitter.emit(out_batch).await;
                    }
                }
                return Ok(());
            }

            while let Some(batch) = self.input.next().await.transpose()? {
                self.batches.push(batch);
            }
            let input_schema = self.input.schema();
            drop(std::mem::replace(
                &mut self.input,
                Box::pin(EmptyRecordBatchStream::new(input_schema)),
            ));
            let output = self.compute_aggregates()?;
            self.batches.clear();
            if let Some(output) = output {
                debug_assert!(output.num_rows() > 0);
                for offset in (0..output.num_rows()).step_by(self.batch_size) {
                    let len = self.batch_size.min(output.num_rows() - offset);
                    emitter.emit(output.slice(offset, len)).await;
                }
            }
            Ok(())
        });
        let stream = Box::pin(RecordBatchStreamAdapter::new(schema, stream));
        Box::pin(ObservedStream::new(stream, metrics, None))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test::TestMemoryExec;
    use crate::windows::create_window_expr;
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion_common::ScalarValue;
    use datafusion_expr::{
        WindowFrame, WindowFrameBound, WindowFrameUnits, WindowFunctionDefinition,
    };
    use datafusion_functions_aggregate::count::count_udaf;

    #[tokio::test]
    async fn output_respects_batch_size() -> Result<()> {
        use crate::collect;
        use arrow::array::{ArrayRef, AsArray, Int64Array};
        use datafusion_execution::config::SessionConfig;
        use datafusion_physical_expr_common::metrics::MetricValue;

        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
        let values: ArrayRef = Arc::new(Int64Array::from_iter_values(0..10));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![values])?;
        let input =
            TestMemoryExec::try_new_exec(&[vec![batch]], Arc::clone(&schema), None)?;
        let args = vec![crate::expressions::col("a", &schema)?];
        let window_expr = create_window_expr(
            &WindowFunctionDefinition::AggregateUDF(count_udaf()),
            "count(a)".to_string(),
            &args,
            &[],
            &[],
            Arc::new(WindowFrame::new_bounds(
                WindowFrameUnits::Rows,
                WindowFrameBound::Preceding(ScalarValue::UInt64(None)),
                WindowFrameBound::CurrentRow,
            )),
            Arc::clone(&schema),
            false,
            false,
            None,
        )?;
        let window = Arc::new(WindowAggExec::try_new(vec![window_expr], input, true)?);
        let context = Arc::new(
            TaskContext::default()
                .with_session_config(SessionConfig::new().with_batch_size(4)),
        );

        let batches = collect(Arc::clone(&window) as _, context).await?;
        assert_eq!(
            batches
                .iter()
                .map(RecordBatch::num_rows)
                .collect::<Vec<_>>(),
            vec![4, 4, 2]
        );
        let combined = concat_batches(&window.schema(), &batches)?;
        let counts = combined
            .column(1)
            .as_primitive::<arrow::datatypes::Int64Type>();
        assert_eq!(counts.values(), &(1..=10).collect::<Vec<_>>());
        let metrics = window.metrics().expect("window metrics");
        assert_eq!(metrics.output_rows(), Some(10));
        let output_batches = metrics
            .sum(|m| matches!(m.value(), MetricValue::OutputBatches(_)))
            .expect("output batch metric");
        assert_eq!(output_batches.as_usize(), 3);
        Ok(())
    }

    #[tokio::test]
    async fn releases_input_batches_before_emitting_output() -> Result<()> {
        use arrow::array::{ArrayRef, Int64Array};
        use datafusion_execution::config::SessionConfig;

        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
        let first: ArrayRef = Arc::new(Int64Array::from_iter_values(0..5));
        let second: ArrayRef = Arc::new(Int64Array::from_iter_values(5..10));
        let first_weak = Arc::downgrade(&first);
        let second_weak = Arc::downgrade(&second);
        let batches = vec![
            RecordBatch::try_new(Arc::clone(&schema), vec![first])?,
            RecordBatch::try_new(Arc::clone(&schema), vec![second])?,
        ];
        let input = TestMemoryExec::try_new_exec(&[batches], Arc::clone(&schema), None)?;
        let args = vec![crate::expressions::col("a", &schema)?];
        let window_expr = create_window_expr(
            &WindowFunctionDefinition::AggregateUDF(count_udaf()),
            "count(a)".to_string(),
            &args,
            &[],
            &[],
            Arc::new(WindowFrame::new_bounds(
                WindowFrameUnits::Rows,
                WindowFrameBound::Preceding(ScalarValue::UInt64(None)),
                WindowFrameBound::CurrentRow,
            )),
            Arc::clone(&schema),
            false,
            false,
            None,
        )?;
        let window = Arc::new(WindowAggExec::try_new(vec![window_expr], input, true)?);
        let context = Arc::new(
            TaskContext::default()
                .with_session_config(SessionConfig::new().with_batch_size(4)),
        );
        let mut stream = window.execute(0, context)?;
        drop(window);

        let first_output = stream
            .next()
            .await
            .transpose()?
            .expect("first output batch");
        assert_eq!(first_output.num_rows(), 4);
        assert!(first_weak.upgrade().is_none());
        assert!(second_weak.upgrade().is_none());
        assert_eq!(stream.next().await.transpose()?.unwrap().num_rows(), 4);
        assert_eq!(stream.next().await.transpose()?.unwrap().num_rows(), 2);
        assert!(stream.next().await.is_none());
        Ok(())
    }

    #[test]
    fn test_window_agg_cardinality_effect() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]));
        let input: Arc<dyn ExecutionPlan> =
            Arc::new(TestMemoryExec::try_new(&[], Arc::clone(&schema), None)?);
        let args = vec![crate::expressions::col("a", &schema)?];
        let window_expr = create_window_expr(
            &WindowFunctionDefinition::AggregateUDF(count_udaf()),
            "count(a)".to_string(),
            &args,
            &[],
            &[],
            Arc::new(WindowFrame::new_bounds(
                WindowFrameUnits::Rows,
                WindowFrameBound::Preceding(ScalarValue::UInt64(None)),
                WindowFrameBound::CurrentRow,
            )),
            Arc::clone(&schema),
            false,
            false,
            None,
        )?;

        let window = WindowAggExec::try_new(vec![window_expr], input, true)?;
        assert!(matches!(
            window.cardinality_effect(),
            CardinalityEffect::Equal
        ));
        Ok(())
    }

    #[test]
    fn test_window_agg_empty_window_expr() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]));
        let input: Arc<dyn ExecutionPlan> =
            Arc::new(TestMemoryExec::try_new(&[], Arc::clone(&schema), None)?);

        let err = WindowAggExec::try_new(vec![], input, true).unwrap_err();
        assert_eq!(
            err.strip_backtrace(),
            "Error during planning: WindowAggExec requires at least one window expression"
        );
        Ok(())
    }

    #[tokio::test]
    async fn constant_unpartitioned_aggregate_respects_batch_size_and_skips_concat()
    -> Result<()> {
        use crate::collect;
        use arrow::array::{ArrayRef, AsArray, Int64Array, StringArray};
        use datafusion_execution::config::SessionConfig;
        use datafusion_functions_aggregate::sum::sum_udaf;

        let schema = Arc::new(Schema::new(vec![
            Field::new("label", DataType::Utf8, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let empty = RecordBatch::new_empty(Arc::clone(&schema));
        let labels_1 = Arc::new(StringArray::from(vec!["a", "b", "c", "d", "e"]));
        let labels_1_ptr = labels_1.values().as_ptr();
        let batch_1 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::clone(&labels_1) as ArrayRef,
                Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5])),
            ],
        )?;
        let labels_2 = Arc::new(StringArray::from(vec!["f", "g"]));
        let labels_2_ptr = labels_2.values().as_ptr();
        let batch_2 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::clone(&labels_2) as ArrayRef,
                Arc::new(Int64Array::from(vec![6, 7])),
            ],
        )?;
        let input = TestMemoryExec::try_new_exec(
            &[vec![empty, batch_1, batch_2]],
            Arc::clone(&schema),
            None,
        )?;

        let window_expr = create_window_expr(
            &WindowFunctionDefinition::AggregateUDF(sum_udaf()),
            "sum(v)".to_string(),
            &[crate::expressions::col("v", &schema)?],
            &[],
            &[],
            Arc::new(WindowFrame::new_bounds(
                WindowFrameUnits::Rows,
                WindowFrameBound::Preceding(ScalarValue::UInt64(None)),
                WindowFrameBound::Following(ScalarValue::UInt64(None)),
            )),
            Arc::clone(&schema),
            false,
            false,
            None,
        )?;
        let window = Arc::new(WindowAggExec::try_new(vec![window_expr], input, true)?);
        let context = Arc::new(
            TaskContext::default()
                .with_session_config(SessionConfig::new().with_batch_size(4)),
        );

        let batches = collect(window, context).await?;
        assert_eq!(
            batches
                .iter()
                .map(RecordBatch::num_rows)
                .collect::<Vec<_>>(),
            vec![4, 1, 2]
        );
        // Pass-through string buffers are sliced/forwarded without concatenation copies.
        assert_eq!(
            batches[0].column(0).as_string::<i32>().values().as_ptr(),
            labels_1_ptr
        );
        assert_eq!(
            batches[1].column(0).as_string::<i32>().values().as_ptr(),
            labels_1_ptr
        );
        assert_eq!(
            batches[2].column(0).as_string::<i32>().values().as_ptr(),
            labels_2_ptr
        );

        let combined = concat_batches(&batches[0].schema(), &batches)?;
        let sums = combined
            .column(2)
            .as_primitive::<arrow::datatypes::Int64Type>();
        assert_eq!(sums.values(), &[28; 7]);
        Ok(())
    }
}
