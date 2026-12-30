// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! EmptyRelation with produce_one_row=false execution plan

use std::sync::Arc;

use crate::memory::MemoryStream;
use crate::{
    ChildrenPropertiesMode, DisplayAs, PlanProperties, ReplaceChildrenOptions,
    SendableRecordBatchStream, Statistics,
};
use crate::{
    DisplayFormatType, ExecutionPlan, Partitioning,
    execution_plan::{Boundedness, EmissionType},
};

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use datafusion_common::stats::Precision;
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::{ColumnStatistics, Result, ScalarValue, assert_or_internal_err};
use datafusion_execution::TaskContext;
use datafusion_physical_expr::utils::collect_columns;
use datafusion_physical_expr::{EquivalenceProperties, LexOrdering, PhysicalExpr};

use crate::execution_plan::SchedulingType;
use crate::statistics::StatisticsArgs;
use log::trace;

/// Execution plan for empty relation with produce_one_row=false
#[derive(Debug, Clone)]
pub struct EmptyExec {
    /// The schema for the produced row
    schema: SchemaRef,
    /// Number of partitions
    partitions: usize,
    /// Declared output orderings (empty by default).
    sort_information: Vec<LexOrdering>,
    cache: Arc<PlanProperties>,
}

impl EmptyExec {
    /// Create a new EmptyExec
    pub fn new(schema: SchemaRef) -> Self {
        let cache = Self::compute_properties(Arc::clone(&schema), 1);
        EmptyExec {
            schema,
            partitions: 1,
            sort_information: vec![],
            cache: Arc::new(cache),
        }
    }

    /// Create a new EmptyExec with specified partition number
    pub fn with_partitions(mut self, partitions: usize) -> Self {
        self.partitions = partitions;
        // Changing partitions may invalidate output partitioning, so update it:
        let output_partitioning = Self::output_partitioning_helper(self.partitions);
        Arc::make_mut(&mut self.cache).partitioning = output_partitioning;
        self
    }

    /// Declare output orderings for this empty relation.
    ///
    /// An empty relation satisfies any ordering, so a declared ordering is
    /// vacuously true for its output. Parents such as `UnionExec` keep the
    /// ordering shared by their other inputs instead of losing it to an
    /// empty input that reports none. The default is no ordering, so
    /// existing plans are unchanged.
    ///
    /// ```rust
    /// # use std::sync::Arc;
    /// # use datafusion_physical_plan::empty::EmptyExec;
    /// # use datafusion_physical_expr::{LexOrdering, expressions::{Column, PhysicalSortExpr}};
    /// # use arrow::datatypes::{DataType, Field, Schema};
    /// let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
    /// let ordering = LexOrdering::new([PhysicalSortExpr::new_default(Arc::new(Column::new("a", 0)))]).unwrap();
    /// let empty = EmptyExec::new(schema).try_with_sort_information(vec![ordering]).unwrap();
    /// ```
    pub fn try_with_sort_information(
        mut self,
        sort_information: Vec<LexOrdering>,
    ) -> Result<Self> {
        // All sort expressions must refer to the schema, as in
        // `MemorySourceConfig::try_with_sort_information`.
        let fields = self.schema.fields();
        let ambiguous_column = sort_information
            .iter()
            .flat_map(|ordering| ordering.iter())
            .flat_map(|expr| collect_columns(&expr.expr))
            .find(|col| {
                fields
                    .get(col.index())
                    .map(|field| field.name() != col.name())
                    .unwrap_or(true)
            });
        assert_or_internal_err!(
            ambiguous_column.is_none(),
            "Column {:?} is not found in the schema of the EmptyExec",
            ambiguous_column.as_ref().unwrap()
        );
        Arc::make_mut(&mut self.cache).set_eq_properties(
            EquivalenceProperties::new_with_orderings(
                Arc::clone(&self.schema),
                sort_information.clone(),
            ),
        );
        self.sort_information = sort_information;
        Ok(self)
    }

    fn data(&self) -> Result<Vec<RecordBatch>> {
        Ok(vec![])
    }

    fn output_partitioning_helper(n_partitions: usize) -> Partitioning {
        Partitioning::UnknownPartitioning(n_partitions)
    }

    /// This function creates the cache object that stores the plan properties such as schema, equivalence properties, ordering, partitioning, etc.
    fn compute_properties(schema: SchemaRef, n_partitions: usize) -> PlanProperties {
        PlanProperties::new(
            EquivalenceProperties::new(schema),
            Self::output_partitioning_helper(n_partitions),
            EmissionType::Incremental,
            Boundedness::Bounded,
        )
        .with_scheduling_type(SchedulingType::Cooperative)
    }
}

impl DisplayAs for EmptyExec {
    fn fmt_as(
        &self,
        t: DisplayFormatType,
        f: &mut std::fmt::Formatter,
    ) -> std::fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(f, "EmptyExec")
            }
            DisplayFormatType::TreeRender => {
                // TODO: collect info
                write!(f, "")
            }
        }
    }
}

impl ExecutionPlan for EmptyExec {
    fn name(&self) -> &'static str {
        "EmptyExec"
    }

    /// Return a reference to Any that can be used for downcasting
    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn replace_children(
        self: Arc<Self>,
        _: Vec<Arc<dyn ExecutionPlan>>,
        _: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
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
        trace!(
            "Start EmptyExec::execute for partition {} of context session_id {} and task_id {:?}",
            partition,
            context.session_id(),
            context.task_id()
        );

        assert_or_internal_err!(
            partition < self.partitions,
            "EmptyExec invalid partition {} (expected less than {})",
            partition,
            self.partitions
        );

        Ok(Box::pin(MemoryStream::try_new(
            self.data()?,
            Arc::clone(&self.schema),
            None,
        )?))
    }

    fn statistics_from_inputs(
        &self,
        _input_stats: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        if let Some(partition) = args.partition() {
            assert_or_internal_err!(
                partition < self.partitions,
                "EmptyExec invalid partition {} (expected less than {})",
                partition,
                self.partitions
            );
        }

        // Build explicit stats: exact zero rows and bytes, with explicit known column stats
        let mut stats = Statistics::default()
            .with_num_rows(Precision::Exact(0))
            .with_total_byte_size(Precision::Exact(0));

        // Add explicit column stats for each field in schema
        for _ in self.schema.fields() {
            stats = stats.add_column_statistics(ColumnStatistics {
                null_count: Precision::Exact(0),
                distinct_count: Precision::Exact(0),
                min_value: Precision::<ScalarValue>::Absent,
                max_value: Precision::<ScalarValue>::Absent,
                sum_value: Precision::<ScalarValue>::Absent,
                byte_size: Precision::Exact(0),
            });
        }

        Ok(Arc::new(stats))
    }

    #[cfg(feature = "proto")]
    fn try_to_proto(
        &self,
        ctx: &crate::proto::ExecutionPlanEncodeCtx<'_>,
    ) -> Result<Option<datafusion_proto_models::protobuf::PhysicalPlanNode>> {
        use datafusion_common::utils::usize_to_wire;
        use datafusion_proto_models::protobuf;
        // Destructure exhaustively (no `..`) so that adding a field to
        // `EmptyExec` is a compile error here until it is either serialized or
        // explicitly documented as not needing to be.
        let Self {
            schema,
            partitions,
            sort_information,
            // Derived from `schema`, `partitions`, and `sort_information`,
            // recomputed on decode.
            cache: _,
        } = self;
        use datafusion_physical_expr_common::sort_expr::sort_exprs_try_to_proto;

        let schema = schema.as_ref().try_into()?;
        let partitions = usize_to_wire(*partitions, "EmptyExec", "partitions")?;
        let mut proto_sort_information = Vec::with_capacity(sort_information.len());
        for ordering in sort_information {
            let physical_sort_expr_nodes =
                sort_exprs_try_to_proto(ordering.iter(), &ctx.expr_ctx())?;
            proto_sort_information.push(protobuf::PhysicalSortExprNodeCollection {
                physical_sort_expr_nodes,
            });
        }
        Ok(Some(protobuf::PhysicalPlanNode {
            physical_plan_type: Some(
                protobuf::physical_plan_node::PhysicalPlanType::Empty(
                    protobuf::EmptyExecNode {
                        schema: Some(schema),
                        partitions,
                        sort_information: proto_sort_information,
                    },
                ),
            ),
        }))
    }
}

#[cfg(feature = "proto")]
impl EmptyExec {
    /// Reconstruct an [`EmptyExec`] from its protobuf representation.
    pub fn try_from_proto(
        node: &datafusion_proto_models::protobuf::PhysicalPlanNode,
        ctx: &crate::proto::ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        use datafusion_proto_models::protobuf;
        let empty = crate::expect_plan_variant!(
            node,
            protobuf::physical_plan_node::PhysicalPlanType::Empty,
            "EmptyExec",
        );
        // Destructure exhaustively so that a new field on `EmptyExecNode` is a
        // compile error here rather than a silently dropped field.
        let protobuf::EmptyExecNode {
            schema,
            partitions,
            sort_information,
        } = empty;
        use datafusion_physical_expr_common::sort_expr::optional_ordering_try_from_proto;

        let schema = schema.as_ref().ok_or_else(|| {
            datafusion_common::internal_datafusion_err!(
                "EmptyExec is missing required field 'schema'"
            )
        })?;
        let schema = Arc::new(arrow::datatypes::Schema::try_from(schema)?);
        // A zero (absent) partition count comes from a plan encoded before the
        // field existed, which always meant a single partition.
        let partitions = (*partitions).max(1) as usize;
        let mut decoded_sort_information = Vec::with_capacity(sort_information.len());
        for ordering in sort_information {
            let protobuf::PhysicalSortExprNodeCollection {
                physical_sort_expr_nodes,
            } = ordering;
            if let Some(ordering) = optional_ordering_try_from_proto(
                physical_sort_expr_nodes,
                &ctx.expr_ctx(&schema),
            )? {
                decoded_sort_information.push(ordering);
            }
        }
        let mut exec = EmptyExec::new(schema).with_partitions(partitions);
        if !decoded_sort_information.is_empty() {
            exec = exec.try_with_sort_information(decoded_sort_information)?;
        }
        Ok(Arc::new(exec))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common;
    use crate::execution_plan::replace_children_if_necessary;
    use crate::test;

    #[tokio::test]
    async fn empty() -> Result<()> {
        let task_ctx = Arc::new(TaskContext::default());
        let schema = test::aggr_test_schema();

        let empty = EmptyExec::new(Arc::clone(&schema));
        assert_eq!(empty.schema(), schema);

        // We should have no results
        let iter = empty.execute(0, task_ctx)?;
        let batches = common::collect(iter).await?;
        assert!(batches.is_empty());

        Ok(())
    }

    #[test]
    fn with_new_children() -> Result<()> {
        let schema = test::aggr_test_schema();
        let empty = Arc::new(EmptyExec::new(Arc::clone(&schema)));

        let empty2 = replace_children_if_necessary(
            Arc::clone(&empty) as Arc<dyn ExecutionPlan>,
            vec![],
        )?;
        assert_eq!(empty.schema(), empty2.schema());

        let too_many_kids = vec![empty2];
        assert!(
            replace_children_if_necessary(empty, too_many_kids).is_err(),
            "expected error when providing list of kids"
        );
        Ok(())
    }

    #[test]
    fn ordering_carried_and_validated() -> Result<()> {
        use datafusion_physical_expr::LexOrdering;
        use datafusion_physical_expr::expressions::{Column, PhysicalSortExpr};

        let schema = Arc::new(arrow::datatypes::Schema::new(vec![
            arrow::datatypes::Field::new("a", arrow::datatypes::DataType::Int32, false),
        ]));
        let ordering = LexOrdering::new([PhysicalSortExpr::new_default(Arc::new(
            Column::new("a", 0),
        )
            as Arc<dyn PhysicalExpr>)])
        .unwrap();

        // Default: no ordering reported.
        let plain = EmptyExec::new(Arc::clone(&schema));
        assert!(plain.properties().output_ordering().is_none());

        // Declared ordering is reported.
        let ordered = EmptyExec::new(Arc::clone(&schema))
            .try_with_sort_information(vec![ordering.clone()])?;
        assert_eq!(ordered.properties().output_ordering(), Some(&ordering));

        Ok(())
    }

    #[test]
    fn union_keeps_ordering_with_declared_empty() -> Result<()> {
        use crate::execution_plan::ExecutionPlanProperties;
        use crate::union::UnionExec;
        use arrow::array::Int32Array;
        use arrow::record_batch::RecordBatch;
        use datafusion_physical_expr::LexOrdering;
        use datafusion_physical_expr::expressions::{Column, PhysicalSortExpr};

        let schema = Arc::new(arrow::datatypes::Schema::new(vec![
            arrow::datatypes::Field::new("a", arrow::datatypes::DataType::Int32, false),
        ]));
        let ordering = LexOrdering::new([PhysicalSortExpr::new_default(Arc::new(
            Column::new("a", 0),
        )
            as Arc<dyn PhysicalExpr>)])
        .unwrap();

        // Sorted input beside a declared empty: the union keeps the ordering.
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )?;
        let partitions = vec![vec![batch]];
        let sorted: Arc<dyn ExecutionPlan> = Arc::new(
            test::TestMemoryExec::try_new(&partitions, Arc::clone(&schema), None)?
                .try_with_sort_information(vec![ordering.clone()])?,
        );
        let ordered_empty: Arc<dyn ExecutionPlan> = Arc::new(
            EmptyExec::new(Arc::clone(&schema))
                .try_with_sort_information(vec![ordering.clone()])?,
        );
        let union = UnionExec::try_new(vec![Arc::clone(&sorted), ordered_empty])?;
        assert_eq!(union.output_ordering(), Some(&ordering));
        assert_eq!(union.pipeline_behavior(), EmissionType::Incremental);

        // Without a declaration the empty input hides the ordering (today).
        let plain_empty: Arc<dyn ExecutionPlan> =
            Arc::new(EmptyExec::new(Arc::clone(&schema)));
        let union_plain = UnionExec::try_new(vec![sorted, plain_empty])?;
        assert!(union_plain.output_ordering().is_none());

        Ok(())
    }

    #[test]
    fn ordering_rejects_unknown_column() -> Result<()> {
        use datafusion_physical_expr::LexOrdering;
        use datafusion_physical_expr::expressions::{Column, PhysicalSortExpr};

        let schema = Arc::new(arrow::datatypes::Schema::new(vec![
            arrow::datatypes::Field::new("a", arrow::datatypes::DataType::Int32, false),
        ]));
        let bad = LexOrdering::new([PhysicalSortExpr::new_default(
            Arc::new(Column::new("nope", 7)) as Arc<dyn PhysicalExpr>,
        )])
        .unwrap();

        assert!(
            EmptyExec::new(schema)
                .try_with_sort_information(vec![bad])
                .is_err()
        );
        Ok(())
    }

    #[tokio::test]
    async fn invalid_execute() -> Result<()> {
        let task_ctx = Arc::new(TaskContext::default());
        let schema = test::aggr_test_schema();
        let empty = EmptyExec::new(schema);

        // ask for the wrong partition
        assert!(empty.execute(1, Arc::clone(&task_ctx)).is_err());
        assert!(empty.execute(20, task_ctx).is_err());
        Ok(())
    }
}
