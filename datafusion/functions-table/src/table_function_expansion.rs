// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::{fmt, sync::Arc};

use crate::generate_series::GenerateSeriesTable;
use arrow::array::{
    Array, ArrayRef, AsArray, FixedSizeListArray, Int64Array, LargeListArray,
    LargeListViewArray, ListArray, ListViewArray, RecordBatch, RecordBatchOptions,
    UInt32Array, new_empty_array, new_null_array,
};
use arrow::compute::{concat, filter_record_batch, take};
use arrow::datatypes::{DataType, SchemaRef};
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, internal_err};
use datafusion_execution::TaskContext;
use datafusion_expr::table_function_expansion::{
    TableFunctionExpansion, TableFunctionKind,
};
use datafusion_physical_expr::expressions::Column;
use datafusion_physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion_physical_plan::execution_plan::{
    EmissionType, PlanProperties, apply_expression_roots,
};
use datafusion_physical_plan::memory::LazyBatchGenerator;
use datafusion_physical_plan::projection::ProjectionExec;
use datafusion_physical_plan::stream::RecordBatchStreamAdapter;
use datafusion_physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties,
    SendableRecordBatchStream,
};
use futures::TryStreamExt;
use parking_lot::RwLock;

#[cfg(feature = "proto")]
pub mod proto;

/// Physical executor for row-dependent native table functions.
///
/// # Public Only for Internal Use:
///
/// This is not a public API and is for internal use only; see [API policy] for details.
/// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
#[doc(hidden)]
#[derive(Debug, Clone)]
pub struct TableFunctionExpansionExec {
    input: Arc<dyn ExecutionPlan>,
    kind: TableFunctionKind,
    args: Vec<Arc<dyn PhysicalExpr>>,
    filter: Option<Arc<dyn PhysicalExpr>>,
    ordinality: bool,
    preserve_empty: bool,
    fetch: Option<usize>,
    unprojected_schema: SchemaRef,
    projection: Option<Vec<usize>>,
    properties: Arc<PlanProperties>,
}

impl TableFunctionExpansionExec {
    /// Create an expansion from its planned argument and filter expressions.
    #[doc(hidden)]
    pub fn new(
        logical: &TableFunctionExpansion,
        input: Arc<dyn ExecutionPlan>,
        schema: SchemaRef,
        args: Vec<Arc<dyn PhysicalExpr>>,
        filter: Option<Arc<dyn PhysicalExpr>>,
    ) -> Self {
        Self {
            properties: Self::properties(Arc::clone(&schema), &input),
            unprojected_schema: schema,
            projection: None,
            input,
            kind: logical.kind(),
            args,
            filter,
            ordinality: logical.ordinality(),
            preserve_empty: logical.preserve_empty(),
            fetch: None,
        }
    }

    fn properties(
        schema: SchemaRef,
        input: &Arc<dyn ExecutionPlan>,
    ) -> Arc<PlanProperties> {
        Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(
                input.output_partitioning().partition_count(),
            ),
            EmissionType::Incremental,
            input.boundedness(),
        ))
    }
}

impl DisplayAs for TableFunctionExpansionExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "TableFunctionExpansionExec: {:?}", self.kind)
    }
}

impl ExecutionPlan for TableFunctionExpansionExec {
    fn name(&self) -> &'static str {
        "TableFunctionExpansionExec"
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
        if children.len() != 1 {
            return internal_err!("TableFunctionExpansionExec expects one child");
        }
        let input = children.remove(0);
        Ok(Arc::new(Self {
            properties: Self::properties(self.schema(), &input),
            input,
            ..self.as_ref().clone()
        }))
    }

    #[cfg(feature = "proto")]
    fn try_to_proto(
        &self,
        ctx: &datafusion_physical_plan::proto::ExecutionPlanEncodeCtx<'_>,
    ) -> Result<Option<datafusion_proto_models::protobuf::PhysicalPlanNode>> {
        Ok(Some(self.to_proto(ctx)?))
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        apply_expression_roots(self.args.iter().chain(&self.filter), f)
    }

    fn try_swapping_with_projection(
        &self,
        projection: &ProjectionExec,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        if self.filter.is_some() {
            return Ok(None);
        }
        let indices = projection
            .expr()
            .iter()
            .map(|expr| {
                expr.expr.downcast_ref::<Column>().map(|column| {
                    self.projection
                        .as_ref()
                        .map_or_else(|| column.index(), |indices| indices[column.index()])
                })
            })
            .collect::<Option<Vec<_>>>();
        Ok(indices.map(|indices| {
            Arc::new(Self {
                projection: Some(indices),
                properties: Self::properties(projection.schema(), &self.input),
                ..self.clone()
            }) as Arc<dyn ExecutionPlan>
        }))
    }

    fn with_fetch(&self, fetch: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        Some(Arc::new(Self {
            fetch,
            ..self.clone()
        }))
    }

    fn fetch(&self) -> Option<usize> {
        self.fetch
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let left_schema = self.input.schema();
        let retains_nested_values = self.projection.as_ref().map_or_else(
            || {
                left_schema
                    .fields()
                    .iter()
                    .any(|field| field.data_type().is_nested())
            },
            |indices| {
                indices
                    .iter()
                    .filter_map(|&index| left_schema.fields().get(index))
                    .any(|field| field.data_type().is_nested())
            },
        );
        // A fallible ON predicate must run only up to the demanded match.
        // Repeating an entire nested outer value can overflow its Arrow offsets.
        let batch_size = if self.filter.is_some() || retains_nested_values {
            1
        } else {
            context.session_config().batch_size()
        };
        let schema = self.schema();
        if self.fetch == Some(0) {
            return Ok(Box::pin(RecordBatchStreamAdapter::new(
                schema,
                futures::stream::empty(),
            )));
        }
        let input = self.input.execute(partition, context)?;
        let state = StreamState {
            input,
            plan: self.clone(),
            batch_size,
            input_batch: None,
            row_index: 0,
            active: None,
            remaining: self.fetch,
        };
        let stream = futures::stream::try_unfold(state, |mut state| async {
            Ok(state.next().await?.map(|batch| (batch, state)))
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}

enum Rows {
    Series(Arc<RwLock<dyn LazyBatchGenerator>>),
    Lists {
        arrays: Vec<ArrayRef>,
        offset: usize,
        len: usize,
    },
}

impl Rows {
    fn next(&mut self, batch_size: usize) -> Result<Option<Vec<ArrayRef>>> {
        match self {
            Self::Series(generator) => Ok(generator
                .write()
                .generate_next_batch()?
                .map(|batch| batch.columns().to_vec())),
            Self::Lists {
                arrays,
                offset,
                len,
            } => {
                let rows = batch_size.min(*len - *offset);
                if rows == 0 {
                    return Ok(None);
                }
                let output = arrays
                    .iter()
                    .map(|array| {
                        let start = (*offset).min(array.len());
                        let available = rows.min(array.len() - start);
                        let slice = array.slice(start, available);
                        if available == rows {
                            Ok(slice)
                        } else {
                            let nulls =
                                new_null_array(array.data_type(), rows - available);
                            Ok(concat(&[slice.as_ref(), nulls.as_ref()])?)
                        }
                    })
                    .collect::<Result<Vec<_>>>()?;
                *offset += rows;
                Ok(Some(output))
            }
        }
    }
}

struct ActiveRow {
    input: RecordBatch,
    rows: Rows,
    ordinal: usize,
    matched: bool,
}

impl ActiveRow {
    fn new(
        plan: &TableFunctionExpansionExec,
        input: RecordBatch,
        batch_size: usize,
    ) -> Result<Self> {
        let args = plan
            .args
            .iter()
            .map(|expr| expr.evaluate(&input)?.into_array(1))
            .collect::<Result<Vec<_>>>()?;
        let rows = match plan.kind {
            TableFunctionKind::Unnest => {
                let arrays = args
                    .iter()
                    .map(|arg| list_values(arg.as_ref()))
                    .collect::<Result<Vec<_>>>()?;
                let len = arrays.iter().map(|array| array.len()).max().unwrap_or(0);
                Rows::Lists {
                    arrays,
                    offset: 0,
                    len,
                }
            }
            kind => {
                let args = args
                    .iter()
                    .map(|array| ScalarValue::try_from_array(array, 0))
                    .collect::<Result<Vec<_>>>()?;
                Rows::Series(GenerateSeriesTable::generator_for_expansion(
                    kind, args, batch_size,
                )?)
            }
        };
        Ok(Self {
            input,
            rows,
            ordinal: 0,
            matched: false,
        })
    }

    fn output(
        &self,
        plan: &TableFunctionExpansionExec,
        values: &[ArrayRef],
    ) -> Result<RecordBatch> {
        let rows = values[0].len();
        let width = self.input.num_columns();
        let indices = UInt32Array::from_value(0, rows);
        let make_column = |index| {
            if index < width {
                let array = self.input.column(index);
                if rows == 1 {
                    Ok(Arc::clone(array))
                } else {
                    Ok(take(array, &indices, None)?)
                }
            } else {
                Ok(Arc::clone(&values[index - width]))
            }
        };
        let columns = if let Some(projection) = &plan.projection {
            projection
                .iter()
                .copied()
                .map(make_column)
                .collect::<Result<Vec<_>>>()?
        } else {
            (0..width + values.len())
                .map(make_column)
                .collect::<Result<Vec<_>>>()?
        };
        let options = RecordBatchOptions::new().with_row_count(Some(rows));
        Ok(RecordBatch::try_new_with_options(
            plan.schema(),
            columns,
            &options,
        )?)
    }
}

struct StreamState {
    input: SendableRecordBatchStream,
    plan: TableFunctionExpansionExec,
    batch_size: usize,
    input_batch: Option<RecordBatch>,
    row_index: usize,
    active: Option<ActiveRow>,
    remaining: Option<usize>,
}

impl StreamState {
    async fn next(&mut self) -> Result<Option<RecordBatch>> {
        let budget = self.remaining.unwrap_or(usize::MAX);
        if budget == 0 {
            return Ok(None);
        }
        let batch_size = self.batch_size.min(budget);
        loop {
            // A discarded or empty expansion must not monopolize a worker.
            tokio::task::consume_budget().await;
            if let Some(active) = &mut self.active {
                if let Some(mut values) = active.rows.next(batch_size)? {
                    if self.plan.ordinality {
                        let next = active.ordinal + values[0].len();
                        let end = i64::try_from(next).map_err(|_| {
                            exec_datafusion_err!(
                                "Table function ordinality exceeded BIGINT"
                            )
                        })?;
                        let ordinals =
                            ((active.ordinal as i64 + 1)..=end).collect::<Vec<_>>();
                        values.push(Arc::new(Int64Array::from(ordinals)));
                        active.ordinal = next;
                    }
                    let mut batch = active.output(&self.plan, &values)?;
                    if let Some(filter) = &self.plan.filter {
                        let pass =
                            filter.evaluate(&batch)?.into_array(batch.num_rows())?;
                        batch = filter_record_batch(&batch, pass.as_boolean())?;
                    }
                    if batch.num_rows() != 0 {
                        active.matched = true;
                        return Ok(Some(self.consume(batch, budget)));
                    }
                } else {
                    let active = self.active.take().expect("active row");
                    if self.plan.preserve_empty && !active.matched {
                        let values = self.plan.unprojected_schema.fields()
                            [active.input.num_columns()..]
                            .iter()
                            .map(|field| new_null_array(field.data_type(), 1))
                            .collect::<Vec<_>>();
                        let batch = active.output(&self.plan, &values)?;
                        return Ok(Some(self.consume(batch, budget)));
                    }
                }
                continue;
            }
            if let Some(batch) = &self.input_batch
                && self.row_index < batch.num_rows()
            {
                self.active = Some(ActiveRow::new(
                    &self.plan,
                    batch.slice(self.row_index, 1),
                    batch_size,
                )?);
                self.row_index += 1;
            } else {
                let Some(batch) = self.input.try_next().await? else {
                    return Ok(None);
                };
                self.row_index = 0;
                self.input_batch = Some(batch);
            }
        }
    }

    fn consume(&mut self, batch: RecordBatch, budget: usize) -> RecordBatch {
        let rows = batch.num_rows().min(budget);
        if let Some(remaining) = &mut self.remaining {
            *remaining -= rows;
        }
        if rows == batch.num_rows() {
            batch
        } else {
            batch.slice(0, rows)
        }
    }
}

fn list_values(arg: &dyn Array) -> Result<ArrayRef> {
    let value = match arg.data_type() {
        DataType::List(field) => list_value::<ListArray>(arg, field, ListArray::value),
        DataType::LargeList(field) => {
            list_value::<LargeListArray>(arg, field, LargeListArray::value)
        }
        DataType::ListView(field) => {
            list_value::<ListViewArray>(arg, field, ListViewArray::value)
        }
        DataType::LargeListView(field) => {
            list_value::<LargeListViewArray>(arg, field, LargeListViewArray::value)
        }
        DataType::FixedSizeList(field, _) => {
            list_value::<FixedSizeListArray>(arg, field, FixedSizeListArray::value)
        }
        other => {
            return internal_err!("UNNEST received a non-list array of type {other}");
        }
    };
    Ok(value)
}

fn list_value<T: Array + 'static>(
    arg: &dyn Array,
    field: &arrow::datatypes::Field,
    value: fn(&T, usize) -> ArrayRef,
) -> ArrayRef {
    if arg.is_null(0) {
        new_empty_array(field.data_type())
    } else {
        value(
            arg.as_any()
                .downcast_ref::<T>()
                .expect("matching list type"),
            0,
        )
    }
}
