// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Evaluation of aggregate function arguments against input batches.

use std::sync::Arc;

use super::group_values::AggregateArgumentMetrics;
use super::{AggregateInputMode, AggregateMode, raw_aggregate_expressions};
use crate::PhysicalExpr;
use arrow::array::{Array, ArrayRef, BooleanArray, NullArray, new_null_array};
use arrow::compute::{FilterBuilder, FilterPredicate};
use arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef};
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion_common::cast::as_boolean_array;
use datafusion_common::{Result, ScalarValue, internal_err};
use datafusion_expr::{ColumnarValue, Volatility};
use datafusion_physical_expr::DynamicFilterTracking;
use datafusion_physical_expr::aggregate::AggregateFunctionExpr;
use datafusion_physical_expr::expressions::Literal;
use datafusion_physical_expr::utils::collect_columns;
use datafusion_physical_expr_common::physical_expr::is_volatile;
use datafusion_physical_expr_common::utils::scatter;
use indexmap::IndexMap;
use itertools::Itertools;

/// Largest literal array, in bytes, that an [`AggregateArgument`] keeps for
/// later batches.
///
/// The kept array lives as long as the aggregate stream and is not tracked by
/// a memory pool, so larger arrays are rebuilt for every batch instead.
const MAX_KEPT_LITERAL_ARRAY_BYTES: usize = 1024 * 1024;

/// One argument of an aggregate function, such as `x` in `SUM(x)`.
///
/// Accumulators take one value per input row, so an argument that evaluates to
/// a single value must be expanded to an array for every batch. A literal
/// argument, such as the `1` in `COUNT(1)` (which is how `COUNT(*)` is planned)
/// or the `','` in `STRING_AGG(x, ',')`, has the same value for every batch of
/// the query. Its array is built on demand and reused for later batches, which
/// receive a zero-copy slice of it.
///
/// Only literals are treated this way. Other expressions are evaluated against
/// every batch: a [`ColumnarValue::Scalar`] result holds one value for the rows
/// of a single batch, and the next batch may produce a different value.
///
/// [`ColumnarValue::Scalar`]: datafusion_expr::ColumnarValue::Scalar
pub(in crate::aggregates) struct AggregateArgument {
    expr: Arc<dyn PhysicalExpr>,
    /// The argument's type in the input schema, also used for rejected rows.
    data_type: DataType,
    /// Set when `expr` is a [`Literal`].
    literal: Option<LiteralArray>,
}

impl AggregateArgument {
    pub(in crate::aggregates) fn try_new(
        expr: Arc<dyn PhysicalExpr>,
        input_schema: &Schema,
    ) -> Result<Self> {
        let data_type = expr.data_type(input_schema)?;
        let literal = expr
            .downcast_ref::<Literal>()
            .map(|literal| LiteralArray::new(literal.value().clone()));
        Ok(Self {
            expr,
            data_type,
            literal,
        })
    }

    /// Keeps the expression and its type without retaining a literal array.
    pub(in crate::aggregates) fn empty_like(&self) -> Self {
        Self {
            expr: Arc::clone(&self.expr),
            data_type: self.data_type.clone(),
            literal: self
                .literal
                .as_ref()
                .map(|literal| LiteralArray::new(literal.value.clone())),
        }
    }

    pub(in crate::aggregates) fn null_array(&self, num_rows: usize) -> ArrayRef {
        new_null_array(&self.data_type, num_rows)
    }

    pub(in crate::aggregates) fn expr(&self) -> &Arc<dyn PhysicalExpr> {
        &self.expr
    }

    /// Evaluates the argument against `batch`, returning one value per row.
    pub(in crate::aggregates) fn evaluate(
        &mut self,
        batch: &RecordBatch,
    ) -> Result<ArrayRef> {
        match &mut self.literal {
            Some(literal) => literal.array_of_size(batch.num_rows()),
            None => self
                .expr
                .evaluate(batch)?
                .into_array_of_size(batch.num_rows()),
        }
    }

    /// Evaluates the argument for the rows of `batch` where `selection` is
    /// true, returning one value per row of `batch`.
    ///
    /// `selected` holds those rows, as returned by [`ColumnGroup::select`].
    /// Like [`PhysicalExpr::evaluate_selection`], the argument is evaluated
    /// only against them, so rejected rows cannot raise errors.
    ///
    /// Rows where `selection` is not true may hold any value, because the
    /// selection is also passed to [`GroupsAccumulator::convert_to_state`],
    /// which ignores them.
    ///
    /// [`GroupsAccumulator::convert_to_state`]: datafusion_expr::GroupsAccumulator::convert_to_state
    pub(in crate::aggregates) fn evaluate_selection(
        &mut self,
        batch: &RecordBatch,
        selection: &BooleanArray,
        selected: &RecordBatch,
    ) -> Result<ArrayRef> {
        let num_rows = batch.num_rows();
        if selected.num_rows() == num_rows {
            return self.evaluate(batch);
        }
        if selected.num_rows() == 0 {
            // A fallible expression may fail even for an empty batch, so it
            // is not evaluated.
            return Ok(self.null_array(num_rows));
        }
        match &mut self.literal {
            Some(literal) => literal.array_of_size(num_rows),
            None => scatter(selection, self.evaluate(selected)?.as_ref()),
        }
    }
}

/// Aggregates sharing a filter, e.g. `FILTER (WHERE x > 0)`:
///
/// * `SUM(y)` and `AVG(y)` share the compacted `y` column.
/// * `MAX(z)` uses the same selection but compacts `z` separately.
#[derive(Debug, Clone)]
pub(super) struct AggregateFilter {
    predicate: Option<Arc<dyn PhysicalExpr>>,
    groups: Vec<ColumnGroup>,
}

/// Aggregates that can use the same compacted columns, including ORDER BY.
#[derive(Debug, Clone)]
struct ColumnGroup {
    /// Original indices of the aggregates that read these columns.
    indices: Arc<[usize]>,
    /// Sorted indices of the input columns the arguments read.
    argument_columns: Arc<[usize]>,
    /// Input schema and the corresponding schema returned by [`Self::select`].
    selected_schema: Option<(SchemaRef, SchemaRef)>,
}

/// The rows of a batch that an [`AggregateFilter`] selects.
///
/// When every row or no row is selected, such as when the predicate returns
/// a scalar, neither a [`BooleanArray`] nor a copy of the selected rows is
/// needed.
#[derive(Clone)]
pub(in crate::aggregates) enum AggregateSelection {
    /// Every row is selected.
    All,
    /// No row is selected.
    Empty,
    /// The rows where the array is true: at least one row, but not all.
    Rows(BooleanArray),
}

impl AggregateFilter {
    /// Group aggregates by FILTER, then by the columns they read.
    /// Skip filtering when merging partial states or when no FILTER is present.
    pub(super) fn plan(
        mode: AggregateMode,
        aggregates: &[Arc<AggregateFunctionExpr>],
        filters: &[Option<Arc<dyn PhysicalExpr>>],
    ) -> Arc<[Self]> {
        if mode.input_mode() == AggregateInputMode::Partial
            || filters.iter().all(Option::is_none)
        {
            return Arc::default();
        }

        let groups = Self::group_aggregates(aggregates, filters);
        debug_assert!(
            groups
                .iter()
                .flat_map(|filter| &filter.groups)
                .flat_map(|group| group.indices.iter().copied())
                .sorted_unstable()
                .eq(0..aggregates.len()),
            "filter groups must visit each aggregate exactly once"
        );
        groups
    }

    fn group_aggregates(
        aggregates: &[Arc<AggregateFunctionExpr>],
        filters: &[Option<Arc<dyn PhysicalExpr>>],
    ) -> Arc<[Self]> {
        let mut plan = IndexMap::new();
        for (index, (agg, filter)) in aggregates.iter().zip(filters).enumerate() {
            let args = raw_aggregate_expressions(agg);

            // Don't reorder aggregates around volatile or dynamic expressions.
            if agg.fun().signature().volatility == Volatility::Volatile
                || args.iter().any(is_volatile_or_dynamic)
                || filter.as_ref().is_some_and(is_volatile_or_dynamic)
            {
                return Self::unshared(aggregates, filters);
            }

            let columns = if filter.is_some() {
                argument_columns(&args)
            } else {
                vec![]
            };
            plan.entry(filter)
                .or_insert_with(IndexMap::new)
                .entry(columns)
                .or_insert_with(Vec::new)
                .push(index);
        }

        plan.into_iter()
            .map(|(predicate, groups)| Self {
                predicate: predicate.clone(),
                groups: groups
                    .into_iter()
                    .map(|(columns, indices)| ColumnGroup {
                        indices: indices.into(),
                        argument_columns: columns.into(),
                        selected_schema: None,
                    })
                    .collect(),
            })
            .collect()
    }

    fn unshared(
        aggregates: &[Arc<AggregateFunctionExpr>],
        filters: &[Option<Arc<dyn PhysicalExpr>>],
    ) -> Arc<[Self]> {
        aggregates
            .iter()
            .zip(filters)
            .enumerate()
            .map(|(index, (agg, filter))| Self {
                predicate: filter.clone(),
                groups: vec![ColumnGroup {
                    indices: Arc::from([index]),
                    argument_columns: argument_columns(&raw_aggregate_expressions(agg))
                        .into(),
                    selected_schema: None,
                }],
            })
            .collect()
    }

    /// Visit aggregates in filter order, one compacted batch at a time.
    /// If several aggregates fail, this can change which error is reported first.
    ///
    /// The first aggregate in each filter group records the filter time.
    /// The first in each column group records the compaction time.
    ///
    /// * All rows selected: reuse the input batch.
    /// * No rows selected: pass `None` so we skip argument evaluation.
    /// * Otherwise: reuse the Arrow filter across column groups.
    pub(super) fn for_each(
        filters: &mut [Self],
        batch: &RecordBatch,
        metrics: &AggregateArgumentMetrics,
        mut visit: impl FnMut(usize, &AggregateSelection, Option<&RecordBatch>) -> Result<()>,
    ) -> Result<()> {
        for filter in filters {
            let first = filter.groups[0].indices[0];
            let (selection, predicate) = metrics.time(first, || {
                let selection = filter.evaluate(batch)?;
                let predicate = match &selection {
                    AggregateSelection::Rows(mask) => {
                        Some(filter.build_predicate(batch, mask))
                    }
                    _ => None,
                };
                Ok::<_, datafusion_common::DataFusionError>((selection, predicate))
            })?;

            for group in &mut filter.groups {
                let compacted;
                let selected = match &predicate {
                    Some(predicate) => {
                        compacted = metrics
                            .time(group.indices[0], || group.select(batch, predicate))?;
                        Some(&compacted)
                    }
                    None if matches!(selection, AggregateSelection::All) => Some(batch),
                    None => None,
                };

                for &index in group.indices.iter() {
                    visit(index, &selection, selected)?;
                }
            }
        }

        Ok(())
    }

    fn build_predicate(
        &self,
        batch: &RecordBatch,
        mask: &BooleanArray,
    ) -> FilterPredicate {
        let mut columns = self.groups.iter().flat_map(|g| g.argument_columns.iter());
        let mut builder = FilterBuilder::new(mask);
        if let Some(&first) = columns.next()
            && (columns.next().is_some()
                || batch.schema_ref().fields().get(first).is_some_and(|field| {
                    FilterBuilder::is_optimize_beneficial(field.data_type())
                }))
        {
            builder = builder.optimize();
        }
        builder.build()
    }

    /// Evaluates the filter predicate for `batch` and returns the rows it
    /// selects. A null rejects its row, like `false`.
    ///
    /// The predicate is evaluated for every batch, even if it returns a
    /// scalar: a runtime scalar, such as the result of a UDF, can change
    /// between batches.
    fn evaluate(&self, batch: &RecordBatch) -> Result<AggregateSelection> {
        let Some(predicate) = &self.predicate else {
            return Ok(AggregateSelection::All);
        };
        let selection = match predicate.evaluate(batch)? {
            ColumnarValue::Scalar(ScalarValue::Boolean(Some(true))) => {
                return Ok(AggregateSelection::All);
            }
            ColumnarValue::Scalar(ScalarValue::Boolean(_)) => {
                return Ok(AggregateSelection::Empty);
            }
            value => value.into_array(batch.num_rows())?,
        };
        let selection = as_boolean_array(&selection)?;
        // Nulls are counted neither by `has_true` nor by `has_false`.
        Ok(if !selection.has_true() {
            AggregateSelection::Empty
        } else if selection.null_count() == 0 && !selection.has_false() {
            AggregateSelection::All
        } else {
            AggregateSelection::Rows(selection.clone())
        })
    }
}

fn is_volatile_or_dynamic(expr: &Arc<dyn PhysicalExpr>) -> bool {
    is_volatile(expr) || DynamicFilterTracking::classify(expr).contains_dynamic_filter()
}

fn argument_columns(args: &[Arc<dyn PhysicalExpr>]) -> Vec<usize> {
    args.iter()
        .flat_map(collect_columns)
        .map(|column| column.index())
        .sorted_unstable()
        .dedup()
        .collect()
}

impl ColumnGroup {
    /// Copy only the columns the arguments read. Use [`NullArray`]s for the
    /// remaining columns so the original column indices stay valid.
    fn select(
        &mut self,
        batch: &RecordBatch,
        predicate: &FilterPredicate,
    ) -> Result<RecordBatch> {
        let schema = batch.schema_ref();
        let num_rows = predicate.count();

        // Every column the arguments do not read shares one placeholder.
        let placeholder: ArrayRef = Arc::new(NullArray::new(num_rows));
        let mut columns = vec![placeholder; batch.num_columns()];

        for &index in self.argument_columns.iter() {
            let Some(column) = batch.columns().get(index) else {
                return internal_err!(
                    "Aggregate argument references column {index}, but the input has {} columns",
                    batch.num_columns()
                );
            };
            columns[index] = predicate.filter(column.as_ref())?;
        }

        let options = RecordBatchOptions::new().with_row_count(Some(num_rows));
        Ok(RecordBatch::try_new_with_options(
            self.selected_schema(schema),
            columns,
            &options,
        )?)
    }

    /// Returns `schema` with the fields of columns that the arguments do not
    /// read changed to [`DataType::Null`].
    fn selected_schema(&mut self, schema: &SchemaRef) -> SchemaRef {
        if let Some((input, selected)) = &self.selected_schema
            && input == schema
        {
            return Arc::clone(selected);
        }

        // Schema::project would remove fields and change the column indices
        // used by the existing argument expressions.
        let fields = schema
            .fields()
            .iter()
            .enumerate()
            .map(|(index, field)| {
                if self.argument_columns.binary_search(&index).is_ok() {
                    Arc::clone(field)
                } else {
                    Arc::new(Field::new(field.name(), DataType::Null, true))
                }
            })
            .collect::<Fields>();
        let selected =
            Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
        self.selected_schema = Some((Arc::clone(schema), Arc::clone(&selected)));
        selected
    }
}

/// A literal value and the largest reusable array retained so far.
struct LiteralArray {
    value: ScalarValue,
    /// `None` until the first array is built, or while every array built has
    /// been larger than [`MAX_KEPT_LITERAL_ARRAY_BYTES`].
    array: Option<ArrayRef>,
}

impl LiteralArray {
    fn new(value: ScalarValue) -> Self {
        Self { value, array: None }
    }

    fn array_of_size(&mut self, num_rows: usize) -> Result<ArrayRef> {
        if let Some(array) = &self.array
            && array.len() >= num_rows
        {
            return Ok(array.slice(0, num_rows));
        }

        let array = self.value.to_array_of_size(num_rows)?;
        if array.get_array_memory_size() <= MAX_KEPT_LITERAL_ARRAY_BYTES {
            self.array = Some(Arc::clone(&array));
        }
        Ok(array)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use arrow::array::{AsArray, Int32Array, StringArray};
    use arrow::compute::filter_record_batch;
    use arrow::datatypes::Int32Type;
    use datafusion_expr::Operator;
    use datafusion_physical_expr::expressions::{binary, col, lit};

    fn batch(num_rows: usize) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, true)]));
        let values = Int32Array::from_iter_values(0..num_rows as i32);
        RecordBatch::try_new(schema, vec![Arc::new(values)]).unwrap()
    }

    fn values_ptr(array: &ArrayRef) -> *const i32 {
        array.as_primitive::<Int32Type>().values().as_ptr()
    }

    #[test]
    fn literal_array_is_reused_across_batches() -> Result<()> {
        let mut argument = AggregateArgument::try_new(lit(1i32), batch(0).schema_ref())?;

        let first = argument.evaluate(&batch(4))?;
        let smaller = argument.evaluate(&batch(3))?;
        assert_eq!(
            smaller.as_primitive::<Int32Type>(),
            &Int32Array::from(vec![1; 3])
        );
        assert_eq!(values_ptr(&smaller), values_ptr(&first));

        // A larger batch builds a longer array, which serves later batches
        let larger = argument.evaluate(&batch(6))?;
        assert_eq!(
            larger.as_primitive::<Int32Type>(),
            &Int32Array::from(vec![1; 6])
        );
        let after_larger = argument.evaluate(&batch(5))?;
        assert_eq!(values_ptr(&after_larger), values_ptr(&larger));

        assert!(argument.evaluate(&batch(0))?.is_empty());
        Ok(())
    }

    #[test]
    fn large_literal_array_is_not_kept() -> Result<()> {
        let mut argument =
            AggregateArgument::try_new(lit("x".repeat(1024)), batch(0).schema_ref())?;

        let first = argument.evaluate(&batch(2048))?;
        let second = argument.evaluate(&batch(2048))?;
        assert_eq!(first.as_ref(), second.as_ref());
        assert_ne!(
            first.as_string::<i32>().values().as_ptr(),
            second.as_string::<i32>().values().as_ptr()
        );
        Ok(())
    }

    #[test]
    fn non_literal_is_evaluated_for_every_batch() -> Result<()> {
        let schema = batch(0).schema();
        let mut argument = AggregateArgument::try_new(col("a", &schema)?, &schema)?;

        let first = argument.evaluate(&batch(3))?;
        assert_eq!(
            first.as_primitive::<Int32Type>(),
            &Int32Array::from(vec![0, 1, 2])
        );
        let second = argument.evaluate(&batch(2))?;
        assert_eq!(
            second.as_primitive::<Int32Type>(),
            &Int32Array::from(vec![0, 1])
        );
        Ok(())
    }

    #[test]
    fn interleaved_filters_reuse_rows_unless_volatile() -> Result<()> {
        use datafusion_functions_aggregate::count::count_udaf;
        use datafusion_physical_expr::ScalarFunctionExpr;
        use datafusion_physical_expr::aggregate::AggregateExprBuilder;

        let batch = batch(4);
        let schema = batch.schema();
        let a = col("a", &schema)?;

        let count = |arg| {
            AggregateExprBuilder::new(count_udaf(), vec![arg])
                .schema(Arc::clone(&schema))
                .alias("count")
                .build()
                .map(Arc::new)
        };
        let keep = || binary(Arc::clone(&a), Operator::Gt, lit(1), &schema);
        let mut filters = [Some(keep()?), Some(lit(true)), Some(keep()?), Some(keep()?)];
        let count_a = count(a)?;
        let mut aggregates = vec![count_a; filters.len()];
        aggregates[2] = count(lit(1))?;

        let mut planned =
            AggregateFilter::plan(AggregateMode::Single, &aggregates, &filters).to_vec();
        let metrics = AggregateArgumentMetrics::new(
            &crate::metrics::ExecutionPlanMetricsSet::new(),
            0,
            vec!["count"; filters.len()],
        );
        let mut order = Vec::new();
        let mut values = Vec::new();

        AggregateFilter::for_each(
            &mut planned,
            &batch,
            &metrics,
            |index, _, selected| {
                order.push(index);
                if matches!(index, 0 | 3) {
                    values.push(Arc::clone(selected.unwrap().column(0)));
                }
                if index == 2 {
                    assert_eq!(selected.unwrap().column(0).data_type(), &DataType::Null);
                }
                if index == 1 {
                    assert!(Arc::ptr_eq(selected.unwrap().column(0), batch.column(0)));
                }
                Ok(())
            },
        )?;

        assert_eq!(order, [0, 3, 2, 1]);
        assert!(Arc::ptr_eq(&values[0], &values[1]));

        let random = ScalarFunctionExpr::try_new(
            datafusion_functions::math::random(),
            vec![],
            &schema,
            Default::default(),
        )?;
        let volatile = binary(Arc::new(random), Operator::Gt, lit(0.5), &schema)?;

        filters[3] = Some(volatile);
        let planned = AggregateFilter::plan(AggregateMode::Single, &aggregates, &filters);
        assert_eq!(planned.len(), filters.len());
        for (index, filter) in planned.iter().enumerate() {
            assert_eq!(filter.groups[0].indices.as_ref(), &[index]);
        }
        Ok(())
    }

    #[test]
    fn filter_selects_only_argument_columns() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Utf8, true),
            Field::new("c", DataType::Int32, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3, 4])),
                Arc::new(StringArray::from(vec!["w", "x", "y", "z"])),
                Arc::new(Int32Array::from(vec![10, 20, 30, 40])),
            ],
        )?;
        let selection =
            BooleanArray::from(vec![Some(true), Some(false), None, Some(true)]);
        let expected = filter_record_batch(&batch, &selection)?;

        // `c + a` reads columns 0 and 2, so column 1 is not copied.
        let expr = binary(
            col("c", &schema)?,
            Operator::Plus,
            col("a", &schema)?,
            &schema,
        )?;
        let mut argument = AggregateArgument::try_new(expr, &schema)?;
        let mut group = ColumnGroup {
            indices: Arc::from([0]),
            argument_columns: argument_columns(std::slice::from_ref(argument.expr()))
                .into(),
            selected_schema: None,
        };
        let predicate = FilterBuilder::new(&selection).build();
        let selected = group.select(&batch, &predicate)?;
        assert_eq!(selected.num_rows(), 2);
        assert_eq!(selected.column(0), expected.column(0));
        assert_eq!(selected.column(2), expected.column(2));
        assert_eq!(selected.column(1).data_type(), &DataType::Null);
        assert_eq!(selected.column(1).len(), 2);
        assert_eq!(selected.schema().field(1).name(), "b");
        assert_eq!(
            argument.evaluate(&selected)?.as_ref(),
            argument.evaluate(&expected)?.as_ref()
        );

        // The schema of the selected rows is reused for later batches.
        let next = group.select(
            &batch,
            &FilterBuilder::new(&BooleanArray::from(vec![true, true, false, true]))
                .build(),
        )?;
        assert_eq!(next.num_rows(), 3);
        assert!(Arc::ptr_eq(selected.schema_ref(), next.schema_ref()));

        // `COUNT(*)` reads no columns.
        let mut count = ColumnGroup {
            indices: Arc::from([0]),
            argument_columns: argument_columns(&[lit(1)]).into(),
            selected_schema: None,
        };
        let selected = count.select(&batch, &predicate)?;
        assert_eq!(selected.num_rows(), 2);
        assert!(
            selected
                .columns()
                .iter()
                .all(|column| column.data_type() == &DataType::Null)
        );
        Ok(())
    }
}
