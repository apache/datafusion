// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Implementation of [`DataFrame::with_array_column`]: attaching
//! pre-materialized Arrow arrays as [`DataFrame`] columns without executing
//! the plan.

use super::DataFrame;
use crate::datasource::{TableProvider, provider_as_source, source_as_provider};
use crate::error::Result;
use crate::execution::context::{SessionState, TaskContext};
use crate::logical_expr::{Expr, LogicalPlan, LogicalPlanBuilder, Projection, TableType};
use crate::physical_expr::{
    EquivalenceProperties, equivalence::ProjectionMapping,
    expressions::Column as PhysicalColumn, projection::ProjectionTargets,
};
use crate::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan,
    ExecutionPlanProperties, Partitioning, PhysicalExpr, PlanProperties,
    ReplaceChildrenOptions, SendableRecordBatchStream,
    execution_plan::reset_plan_states,
    metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet},
    stream::RecordBatchStreamAdapter,
};

use arrow::array::{Array, ArrayRef, RecordBatch, RecordBatchOptions};
use arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion_catalog::Session;
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::{
    Column, DFSchema, TableReference, exec_err, internal_datafusion_err, internal_err,
    plan_err, project_schema, qualified_name,
};
use datafusion_expr::UNNAMED_TABLE;

use async_trait::async_trait;
use futures::{StreamExt, TryStreamExt};
use std::fmt::{self, Formatter};
use std::sync::Arc;

impl DataFrame {
    /// Add or replace a column from a pre-materialized Arrow array.
    ///
    /// Unlike [`Self::with_column`] with [`lit`], which repeats one value on
    /// every row, the array is zipped onto the rows positionally: element `i`
    /// of the array becomes the value of row `i`. The DataFrame is not
    /// executed by this call; the array is attached when the result is
    /// executed.
    ///
    /// [`lit`]: datafusion_expr::lit
    ///
    /// # Rules
    ///
    /// * If a column with that name already exists it is replaced in place,
    ///   as with [`Self::with_column`]; otherwise the column is appended.
    /// * The new field is nullable only if the array may contain nulls
    ///   (`Array::is_nullable`).
    /// * The array must have exactly as many elements as the DataFrame
    ///   produces rows; a mismatch is an error at execution time. Consecutive
    ///   `with_array_column` calls are planned as one operator, so their
    ///   arrays must also agree with each other, which is checked when the
    ///   column is added.
    /// * Rows are paired in the order the input DataFrame produces them, so
    ///   that order must be defined. It is defined for in-memory sources
    ///   (`from_arrays`, `read_batch`, `read_batches`; a multi-partition
    ///   `MemTable` is read partition by partition), through `filter` and
    ///   `select`, and after a `sort`. An operation that does not keep row
    ///   order, such as a join, an aggregation or a `limit` over several
    ///   partitions, must be followed by a `sort`; otherwise executing the
    ///   DataFrame returns an error. Sort on a key that is unique per row:
    ///   rows with equal keys come out in no particular order.
    /// * The input is executed with a single partition; operations after
    ///   `with_array_column` are parallelized as usual. `EXPLAIN` shows the
    ///   input on the `AddColumnExec` line, and `EXPLAIN ANALYZE` reports
    ///   metrics for `AddColumnExec` but not for the operators of its input.
    ///
    /// # Example
    ///
    /// ```
    /// # use std::sync::Arc;
    /// # use arrow::array::{ArrayRef, Int32Array};
    /// # use datafusion::prelude::*;
    /// # use datafusion::error::Result;
    /// # use datafusion_common::assert_batches_eq;
    /// # #[tokio::main]
    /// # async fn main() -> Result<()> {
    /// let df = dataframe!("id" => [1, 2, 3], "name" => ["foo", "bar", "baz"])?;
    ///
    /// let extra: ArrayRef = Arc::new(Int32Array::from(vec![10, 20, 30]));
    /// let df = df.with_array_column("extra", extra)?;
    ///
    /// let expected = vec![
    ///     "+----+------+-------+",
    ///     "| id | name | extra |",
    ///     "+----+------+-------+",
    ///     "| 1  | foo  | 10    |",
    ///     "| 2  | bar  | 20    |",
    ///     "| 3  | baz  | 30    |",
    ///     "+----+------+-------+",
    /// ];
    /// # assert_batches_eq!(expected, &df.collect().await?);
    /// # Ok(())
    /// # }
    /// ```
    pub fn with_array_column(self, name: &str, array: ArrayRef) -> Result<DataFrame> {
        let (state, plan) = self.into_parts();
        // Consecutive calls extend the existing provider instead of nesting
        // one sub-plan per column.
        let (input, mut columns) = match add_column_provider(&plan) {
            Some((input, columns)) => (input, columns),
            None => (plan, Vec::new()),
        };
        columns.push((name.to_string(), array));
        let provider = AddColumnProvider::try_new(input, columns)?;
        let output_names = provider.output_names.clone();
        let scan = LogicalPlanBuilder::scan(
            UNNAMED_TABLE,
            provider_as_source(Arc::new(provider)),
            None,
        )?
        .build()?;
        // A table scan can only describe unqualified names, so the provider
        // names its columns by their flat `qualifier.name`. Restore each
        // column's qualifier and name, so the result has the schema
        // `with_column` would give.
        let exprs = renaming_exprs(scan.schema(), &output_names);
        let plan = LogicalPlan::Projection(Projection::try_new(exprs, Arc::new(scan))?);
        Ok(DataFrame::new(state, plan))
    }
}

/// The qualifier and name a column has in the DataFrame.
type OutputName = (Option<TableReference>, String);

/// One `<scan column> AS <qualifier>.<name>` expression per column of the
/// provider's scan, restoring the names the DataFrame should have.
fn renaming_exprs(scan_schema: &DFSchema, output_names: &[OutputName]) -> Vec<Expr> {
    scan_schema
        .iter()
        .zip(output_names)
        .map(|((qualifier, field), (output_qualifier, output_name))| {
            Expr::Column(Column::from((qualifier, field)))
                .alias_qualified(output_qualifier.clone(), output_name.clone())
        })
        .collect()
}

/// When `plan` is exactly what [`DataFrame::with_array_column`] produces (the
/// renaming projection over a bare scan of the provider), returns the
/// provider's input plan and `(name, array)` columns, so a further array
/// column can be added to the same provider instead of nesting.
fn add_column_provider(
    plan: &LogicalPlan,
) -> Option<(LogicalPlan, Vec<(String, ArrayRef)>)> {
    let LogicalPlan::Projection(projection) = plan else {
        return None;
    };
    let LogicalPlan::TableScan(scan) = projection.input.as_ref() else {
        return None;
    };
    if scan.projection.is_some() || !scan.filters.is_empty() || scan.fetch.is_some() {
        return None;
    }
    let provider = source_as_provider(&scan.source).ok()?;
    let provider = provider.downcast_ref::<AddColumnProvider>()?;
    // Only collapse when the projection is exactly the renaming one that
    // `with_array_column` adds; a user `select` over the scan must not match.
    if projection.expr != renaming_exprs(&scan.projected_schema, &provider.output_names) {
        return None;
    }
    Some((provider.input.clone(), provider.added_columns()))
}

/// A column attached by [`DataFrame::with_array_column`] and where it goes in
/// the output.
#[derive(Debug, Clone)]
struct AddedColumn {
    name: String,
    array: ArrayRef,
    /// Index of the column in the output: the index of the replaced input
    /// column, or a new index past the input's fields when appended.
    position: usize,
    /// `true` when the array replaces an input column, `false` when appended.
    replaces: bool,
}

/// Where a column of [`AddColumnExec`]'s output comes from.
#[derive(Debug, Clone, Copy)]
enum Source {
    /// Column index in the input batch.
    Input(usize),
    /// Index into the added columns.
    Added(usize),
}

/// [`TableProvider`] that wraps a [`LogicalPlan`] and attaches one or more
/// pre-materialized arrays as columns when it is executed.
#[derive(Debug)]
struct AddColumnProvider {
    input: LogicalPlan,
    /// Sorted by `position`, so appended columns are in output order.
    columns: Vec<AddedColumn>,
    /// The output columns, named by their flat `qualifier.name`. The provider
    /// is scanned as one table, so its column names must be unique even when
    /// the DataFrame has several columns of the same name under different
    /// qualifiers.
    schema: SchemaRef,
    /// The qualifier and name of each output column in the DataFrame: the
    /// input's own for its columns, unqualified for added or replaced ones.
    output_names: Vec<OutputName>,
}

impl AddColumnProvider {
    fn try_new(input: LogicalPlan, columns: Vec<(String, ArrayRef)>) -> Result<Self> {
        if columns.is_empty() {
            return internal_err!("AddColumnProvider requires at least one column");
        }

        let mut fields: Vec<Field> = input
            .schema()
            .as_arrow()
            .fields()
            .iter()
            .map(|f| f.as_ref().clone())
            .collect();
        let mut output_names: Vec<OutputName> = input
            .schema()
            .iter()
            .map(|(qualifier, field)| (qualifier.cloned(), field.name().clone()))
            .collect();
        let input_len = fields.len();
        let mut added: Vec<AddedColumn> = Vec::with_capacity(columns.len());
        let mut expected_len: Option<(String, usize)> = None;

        for (name, array) in columns {
            // Every array is paired with the same rows, so all of them must
            // have the same length. The input's row count is only known at
            // execution time and is checked there.
            match &expected_len {
                Some((first_name, len)) if *len != array.len() => {
                    return plan_err!(
                        "Column '{name}' has {} rows but column '{first_name}' has {len}: \
                         all arrays added to a DataFrame must have the same length",
                        array.len()
                    );
                }
                Some(_) => {}
                None => expected_len = Some((name.clone(), array.len())),
            }

            let new_field =
                Field::new(&name, array.data_type().clone(), array.is_nullable());

            // Same contract as `with_column` with an expression: an existing
            // column is replaced in place, a new name is appended. A column
            // added earlier by this provider is replaced the same way.
            let matches: Vec<usize> = output_names
                .iter()
                .enumerate()
                .filter(|(_, (_, output_name))| output_name == &name)
                .map(|(i, _)| i)
                .collect();
            let position = match matches.as_slice() {
                [] => {
                    fields.push(new_field);
                    output_names.push((None, name.clone()));
                    fields.len() - 1
                }
                [i] => {
                    fields[*i] = new_field;
                    output_names[*i] = (None, name.clone());
                    *i
                }
                _ => {
                    return plan_err!(
                        "Column '{name}' is ambiguous: {} input columns have that name",
                        matches.len()
                    );
                }
            };
            added.retain(|c| c.position != position);
            added.push(AddedColumn {
                name,
                array,
                position,
                replaces: position < input_len,
            });
        }
        added.sort_by_key(|c| c.position);

        let fields: Vec<Field> = fields
            .into_iter()
            .zip(&output_names)
            .map(|(field, (qualifier, name))| {
                field.with_name(qualified_name(qualifier.as_ref(), name))
            })
            .collect();

        Ok(Self {
            input,
            columns: added,
            schema: Arc::new(Schema::new(fields)),
            output_names,
        })
    }

    /// The columns as `(name, array)` pairs, for building an extended provider.
    fn added_columns(&self) -> Vec<(String, ArrayRef)> {
        self.columns
            .iter()
            .map(|c| (c.name.clone(), Arc::clone(&c.array)))
            .collect()
    }
}

#[async_trait]
impl TableProvider for AddColumnProvider {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // Positional pairing is only defined on a stream that has not been
        // repartitioned: row `i` of the input must meet element `i` of the
        // arrays. Plan the input as a single-partition sub-plan so the
        // optimizer does not split the source or insert `RepartitionExec`
        // below us.
        let state = state
            .as_any()
            .downcast_ref::<SessionState>()
            .ok_or_else(|| {
                internal_datafusion_err!("AddColumnProvider requires a SessionState")
            })?;
        // Clone the state and change only this option. Rebuilding it through
        // `SessionStateBuilder` would register a fresh default catalog in the
        // catalog list the clone shares with the session.
        let mut single_partition_state = state.clone();
        single_partition_state
            .config_mut()
            .options_mut()
            .execution
            .target_partitions = 1;

        // Output columns the query asked for; all of them without a projection.
        let requested: Vec<usize> = match projection {
            Some(projection) => projection.to_vec(),
            None => (0..self.schema.fields().len()).collect(),
        };
        // The added column that supplies output column `i`, if any.
        let added_at = |i: usize| self.columns.iter().position(|c| c.position == i);

        // Input columns the query needs: the requested ones no array supplies.
        // Dropping the others changes neither the rows nor their order.
        let mut needed: Vec<usize> = requested
            .iter()
            .copied()
            .filter(|i| added_at(*i).is_none())
            .collect();
        needed.sort_unstable();
        needed.dedup();
        let input_plan = if needed.len() == self.input.schema().fields().len() {
            self.input.clone()
        } else {
            LogicalPlanBuilder::from(self.input.clone())
                .select(needed.iter().copied())?
                .build()?
        };
        let input = single_partition_state
            .create_physical_plan(&input_plan)
            .await?;
        check_row_order(&input)?;

        let mut sources = Vec::with_capacity(requested.len());
        for &i in &requested {
            let source = match (added_at(i), needed.binary_search(&i)) {
                (Some(added), _) => Source::Added(added),
                (None, Ok(input_index)) => Source::Input(input_index),
                (None, Err(_)) => {
                    return internal_err!("Output column {i} has no source");
                }
            };
            sources.push(source);
        }

        Ok(Arc::new(AddColumnExec::new(
            input,
            self.columns.clone(),
            sources,
            project_schema(&self.schema, projection)?,
        )))
    }
}

/// Errors unless the rows of `plan` come out in a defined order when its
/// partitions are read one after another, as [`AddColumnExec`] reads them.
///
/// DataFusion only defines row order where it is asked for with a sort, so
/// everything above the last sort has to keep the order of its input.
fn check_row_order(plan: &Arc<dyn ExecutionPlan>) -> Result<()> {
    let partitions = plan.output_partitioning().partition_count();
    // A single sorted stream: the order is defined here, whatever is below.
    if partitions == 1 && plan.output_ordering().is_some() {
        return Ok(());
    }
    match plan.children().as_slice() {
        // A source: its partitions are read in order.
        [] => Ok(()),
        // One input, the same partitions, and the input's order is kept.
        [child]
            if plan
                .maintains_input_order()
                .first()
                .copied()
                .unwrap_or(false)
                && child.output_partitioning().partition_count() == partitions =>
        {
            check_row_order(child)
        }
        // Joins, unions, repartitioning, coalescing, unordered aggregations.
        _ => plan_err!(
            "with_array_column pairs array values with rows by position, but {} \
             does not keep row order. Sort the DataFrame before adding the column",
            plan.name()
        ),
    }
}

/// Attaches pre-materialized arrays as columns, pairing array element `i`
/// with the `i`-th row produced by `input`.
///
/// Positional pairing is only defined on a stream that has not been
/// repartitioned. `input` is therefore a fully planned, single-partition
/// sub-plan (see [`AddColumnProvider::scan`]) that is deliberately *not*
/// exposed through [`ExecutionPlan::children`]: the physical optimizer would
/// otherwise repartition it to increase parallelism, and the merged stream
/// would no longer be in input order. Any partitions the input still has are
/// inherent to its source (for example a multi-partition `MemTable`) and are
/// read one after another, in partition order.
///
/// # Limitations
///
/// Because the input is not a child, nothing that walks a plan through
/// [`ExecutionPlan::children`] reaches it. This operator covers what it can
/// itself: it displays the input on its own line, and it resets the input in
/// [`ExecutionPlan::reset_state`]. The operators of the input do not report
/// their own metrics in `EXPLAIN ANALYZE`, and the tree renderer only names
/// them.
#[derive(Debug)]
struct AddColumnExec {
    /// Produces only the input columns the output needs.
    input: Arc<dyn ExecutionPlan>,
    /// Sorted by position; see [`AddColumnProvider`].
    columns: Arc<[AddedColumn]>,
    /// Where each output column comes from, in output order.
    sources: Arc<[Source]>,
    cache: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl AddColumnExec {
    fn new(
        input: Arc<dyn ExecutionPlan>,
        columns: Vec<AddedColumn>,
        sources: Vec<Source>,
        schema: SchemaRef,
    ) -> Self {
        Self {
            cache: Arc::new(Self::compute_properties(schema, input.as_ref(), &sources)),
            input,
            columns: columns.into(),
            sources: sources.into(),
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }

    fn compute_properties(
        schema: SchemaRef,
        input: &dyn ExecutionPlan,
        sources: &[Source],
    ) -> PlanProperties {
        // A single input partition keeps its row order, so its ordering still
        // holds for the output. Several partitions are read one after another,
        // so their combined output has no known ordering.
        let eq_properties = if input.output_partitioning().partition_count() == 1 {
            let input_schema = input.schema();
            let mapping: ProjectionMapping = sources
                .iter()
                .enumerate()
                .filter_map(|(output_index, source)| {
                    let Source::Input(input_index) = source else {
                        return None;
                    };
                    let source: Arc<dyn PhysicalExpr> = Arc::new(PhysicalColumn::new(
                        input_schema.field(*input_index).name(),
                        *input_index,
                    ));
                    let target: Arc<dyn PhysicalExpr> = Arc::new(PhysicalColumn::new(
                        schema.field(output_index).name(),
                        output_index,
                    ));
                    let targets = ProjectionTargets::from(vec![(target, output_index)]);
                    Some((source, targets))
                })
                .collect();
            input.equivalence_properties().project(&mapping, schema)
        } else {
            EquivalenceProperties::new(schema)
        };
        PlanProperties::new(
            eq_properties,
            Partitioning::UnknownPartitioning(1),
            input.pipeline_behavior(),
            input.boundedness(),
        )
    }

    fn input_partitions(&self) -> usize {
        self.input.output_partitioning().partition_count()
    }

    /// Column names for display, marking the ones that replace an input column.
    fn column_names(&self) -> String {
        self.columns
            .iter()
            .map(|c| {
                if c.replaces {
                    format!("{} (replace)", c.name)
                } else {
                    c.name.clone()
                }
            })
            .collect::<Vec<_>>()
            .join(", ")
    }
}

/// Writes `plan` and the plans below it on one line, each operator followed
/// by its inputs in brackets: `A: .. [B: .. [C: ..]]`.
fn fmt_on_one_line(
    plan: &dyn ExecutionPlan,
    t: DisplayFormatType,
    f: &mut Formatter,
) -> fmt::Result {
    plan.fmt_as(t, f)?;
    let children = plan.children();
    if children.is_empty() {
        return Ok(());
    }
    write!(f, " [")?;
    for (i, child) in children.into_iter().enumerate() {
        if i > 0 {
            write!(f, ", ")?;
        }
        fmt_on_one_line(child.as_ref(), t, f)?;
    }
    write!(f, "]")
}

/// Like [`fmt_on_one_line`], with only the name of each operator.
fn fmt_names_on_one_line(plan: &dyn ExecutionPlan, f: &mut Formatter) -> fmt::Result {
    write!(f, "{}", plan.name())?;
    let children = plan.children();
    if children.is_empty() {
        return Ok(());
    }
    write!(f, " [")?;
    for (i, child) in children.into_iter().enumerate() {
        if i > 0 {
            write!(f, ", ")?;
        }
        fmt_names_on_one_line(child.as_ref(), f)?;
    }
    write!(f, "]")
}

impl DisplayAs for AddColumnExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut Formatter) -> fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(
                    f,
                    "AddColumnExec: {}, input_partitions={}, input=[",
                    self.column_names(),
                    self.input_partitions()
                )?;
                // The input is not a child, so the plan printer does not
                // descend into it. It goes on this line: the printer indents
                // an operator once, so further lines would be misaligned.
                fmt_on_one_line(self.input.as_ref(), t, f)?;
                write!(f, "]")
            }
            DisplayFormatType::TreeRender => {
                writeln!(f, "columns={}", self.column_names())?;
                writeln!(f, "input_partitions={}", self.input_partitions())?;
                write!(f, "input=")?;
                fmt_names_on_one_line(self.input.as_ref(), f)
            }
        }
    }
}

impl ExecutionPlan for AddColumnExec {
    fn name(&self) -> &'static str {
        "AddColumnExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    /// The input is intentionally not reported as a child; see the type docs.
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return internal_err!("AddColumnExec has no children");
        }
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

    fn reset_state(self: Arc<Self>) -> Result<Arc<dyn ExecutionPlan>> {
        // The input is not a child, so `reset_plan_states` does not reach it.
        let input = reset_plan_states(Arc::clone(&self.input))?;
        Ok(Arc::new(Self {
            input,
            columns: Arc::clone(&self.columns),
            sources: Arc::clone(&self.sources),
            cache: Arc::clone(&self.cache),
            metrics: ExecutionPlanMetricsSet::new(),
        }))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return exec_err!("AddColumnExec only produces partition 0");
        }

        // Read the input partitions one after another, in partition order.
        // Reading them concurrently (e.g. through `CoalescePartitionsExec`)
        // would interleave batches in arrival order and pair rows with the
        // wrong array elements.
        let input = Arc::clone(&self.input);
        let stream = futures::stream::iter(0..self.input_partitions())
            .map(move |p| input.execute(p, Arc::clone(&context)))
            .try_flatten()
            .boxed();

        let columns = Arc::clone(&self.columns);
        let sources = Arc::clone(&self.sources);
        // All arrays have the same length; see `AddColumnProvider::try_new`.
        let expected_rows = columns[0].array.len();
        let schema = self.schema();
        let baseline = BaselineMetrics::new(&self.metrics, partition);

        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&schema),
            futures::stream::try_unfold((stream, 0usize), move |(mut stream, offset)| {
                let columns = Arc::clone(&columns);
                let sources = Arc::clone(&sources);
                let schema = Arc::clone(&schema);
                let baseline = baseline.clone();

                async move {
                    match stream.next().await {
                        Some(Ok(batch)) => {
                            let n = batch.num_rows();
                            if offset + n > expected_rows {
                                return exec_err!(
                                    "Added columns have {expected_rows} rows, \
                                         dataframe produced at least {}",
                                    offset + n
                                );
                            }
                            let timer = baseline.elapsed_compute().timer();
                            let out: Vec<ArrayRef> = sources
                                .iter()
                                .map(|source| match source {
                                    Source::Input(i) => Arc::clone(batch.column(*i)),
                                    Source::Added(i) => {
                                        columns[*i].array.slice(offset, n)
                                    }
                                })
                                .collect();
                            // Pass the row count, so that a batch without
                            // columns, as `count()` asks for, keeps its rows.
                            let options =
                                RecordBatchOptions::new().with_row_count(Some(n));
                            let batch =
                                RecordBatch::try_new_with_options(schema, out, &options)?;
                            timer.done();
                            baseline.record_output(n);
                            Ok(Some((batch, (stream, offset + n))))
                        }
                        Some(Err(e)) => Err(e),
                        None if offset != expected_rows => exec_err!(
                            "Added columns have {expected_rows} rows, \
                                 dataframe produced {offset}"
                        ),
                        None => Ok(None),
                    }
                }
            }),
        )))
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::physical_plan::execution_plan::reset_plan_states;
    use crate::prelude::*;
    use arrow::array::Int32Array;

    /// The first [`AddColumnExec`] found in `plan`.
    fn find_add_column(plan: &Arc<dyn ExecutionPlan>) -> Option<&AddColumnExec> {
        if let Some(exec) = plan.downcast_ref::<AddColumnExec>() {
            return Some(exec);
        }
        plan.children().into_iter().find_map(find_add_column)
    }

    #[tokio::test]
    async fn reset_state_resets_the_input_plan() -> Result<()> {
        let tag: ArrayRef = Arc::new(Int32Array::from(vec![10, 20, 30]));
        let df = crate::dataframe!("id" => [1, 2, 3])?
            .filter(col("id").gt(lit(0)))?
            .with_array_column("tag", tag)?;

        let plan = df.create_physical_plan().await?;
        let input = Arc::clone(&find_add_column(&plan).unwrap().input);

        // The input is not a child, so resetting the plan does not reach it
        // unless `AddColumnExec` resets it itself.
        let reset = reset_plan_states(plan)?;
        let reset_input = &find_add_column(&reset).unwrap().input;
        assert!(!Arc::ptr_eq(&input, reset_input));
        Ok(())
    }
}
