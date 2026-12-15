// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use arrow::array::timezone::Tz;
use arrow::array::types::TimestampNanosecondType;
use arrow::array::{ArrayRef, Int64Array, TimestampNanosecondArray};
use arrow::compute::SortOptions;
use arrow::datatypes::{
    DataType, Field, IntervalMonthDayNano, Schema, SchemaRef, TimeUnit,
};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use datafusion_catalog::TableFunctionImpl;
use datafusion_catalog::TableProvider;
use datafusion_catalog::{Session, TableFunctionArgs};
use datafusion_common::{
    Constraint, Constraints, Result, ScalarValue, plan_datafusion_err, plan_err,
};
use datafusion_expr::table_function_expansion::TableFunctionKind;
use datafusion_expr::{Expr, TableType};
use datafusion_physical_expr::PhysicalSortExpr;
use datafusion_physical_expr::expressions::Column;
use datafusion_physical_plan::ExecutionPlan;
use datafusion_physical_plan::memory::{LazyBatchGenerator, LazyMemoryExec};
use parking_lot::RwLock;
use std::any::Any;
use std::fmt;
use std::str::FromStr;
use std::sync::{Arc, LazyLock};

#[cfg(feature = "proto")]
pub mod proto;

/// Empty generator that produces no rows - used when series arguments contain null values
#[derive(Debug, Clone)]
pub struct Empty {
    name: &'static str,
}

impl Empty {
    pub fn name(&self) -> &'static str {
        self.name
    }
}

impl LazyBatchGenerator for Empty {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn generate_next_batch(&mut self) -> Result<Option<RecordBatch>> {
        Ok(None)
    }

    fn reset_state(&self) -> Arc<RwLock<dyn LazyBatchGenerator>> {
        Arc::new(RwLock::new(Empty { name: self.name }))
    }

    #[cfg(feature = "proto")]
    fn try_to_proto(
        &self,
    ) -> Result<Option<datafusion_proto_models::protobuf::GenerateSeriesNode>> {
        use datafusion_proto_models::protobuf;
        Ok(Some(protobuf::GenerateSeriesNode {
            schema: None,
            // Preserve the batch size used by the legacy empty generator codec.
            target_batch_size: 8192,
            args: Some(protobuf::generate_series_node::Args::ContainsNull(
                protobuf::GenerateSeriesArgsContainsNull {
                    name: proto::encode_name(self.name)? as i32,
                },
            )),
        }))
    }
}

impl fmt::Display for Empty {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}: empty", self.name)
    }
}

/// Trait for values that can be generated in a series
pub trait SeriesValue: fmt::Debug + Clone + Send + Sync + 'static {
    type StepType: fmt::Debug + Clone + Send + Sync;
    type ValueType: fmt::Debug + Clone + Send + Sync;

    /// Check if we've reached the end of the series
    fn should_stop(&self, end: Self, step: &Self::StepType, include_end: bool) -> bool;

    /// Advance to the next value in the series.
    fn advance(&mut self, step: &Self::StepType) -> Result<()>;

    /// Advance to the next value, adjusting the end of the series if needed.
    ///
    /// The default implementation preserves the behavior of [`Self::advance`].
    /// Implementations can override this method when they need to handle an
    /// overflow by terminating the series after the current value.
    fn advance_with_end(&mut self, _end: &mut Self, step: &Self::StepType) -> Result<()> {
        self.advance(step)
    }

    /// Create an Arrow array from a vector of values
    fn create_array(&self, values: Vec<Self::ValueType>) -> Result<ArrayRef>;

    /// Convert self to ValueType for array creation
    fn to_value_type(&self) -> Self::ValueType;

    /// Display the value for debugging
    fn display_value(&self) -> String;

    /// Encode the arguments of a series with this value type.
    ///
    /// Implementations without a built-in wire representation return `None`,
    /// allowing the owning plan to use an extension codec instead.
    #[cfg(feature = "proto")]
    fn try_to_proto_args(
        &self,
        _end: &Self,
        _step: &Self::StepType,
        _include_end: bool,
        _name: &str,
    ) -> Result<Option<datafusion_proto_models::protobuf::generate_series_node::Args>>
    {
        Ok(None)
    }
}

impl SeriesValue for i64 {
    type StepType = i64;
    type ValueType = i64;

    fn should_stop(&self, end: Self, step: &Self::StepType, include_end: bool) -> bool {
        reach_end_int64(*self, end, *step, include_end)
    }

    fn advance(&mut self, step: &Self::StepType) -> Result<()> {
        *self += step;
        Ok(())
    }

    fn advance_with_end(&mut self, end: &mut Self, step: &Self::StepType) -> Result<()> {
        if let Some(next) = self.checked_add(*step) {
            *self = next;
        } else {
            // Advancing would overflow: clamp `end` so the series stops after
            // the current (last reachable) value instead of panicking or
            // wrapping around.
            *end = if *step > 0 {
                self.saturating_sub(1)
            } else {
                self.saturating_add(1)
            };
        }
        Ok(())
    }

    fn create_array(&self, values: Vec<Self::ValueType>) -> Result<ArrayRef> {
        Ok(Arc::new(Int64Array::from(values)))
    }

    fn to_value_type(&self) -> Self::ValueType {
        *self
    }

    fn display_value(&self) -> String {
        self.to_string()
    }

    #[cfg(feature = "proto")]
    fn try_to_proto_args(
        &self,
        end: &Self,
        step: &Self::StepType,
        include_end: bool,
        name: &str,
    ) -> Result<Option<datafusion_proto_models::protobuf::generate_series_node::Args>>
    {
        use datafusion_proto_models::protobuf;
        Ok(Some(protobuf::generate_series_node::Args::Int64Args(
            protobuf::GenerateSeriesArgsInt64 {
                start: *self,
                end: *end,
                step: *step,
                include_end,
                name: proto::encode_name(name)? as i32,
            },
        )))
    }
}

#[derive(Debug, Clone)]
pub struct TimestampValue {
    value: i64,
    parsed_tz: Option<Tz>,
    tz_str: Option<Arc<str>>,
}

impl TimestampValue {
    pub fn value(&self) -> i64 {
        self.value
    }

    pub fn tz_str(&self) -> Option<&Arc<str>> {
        self.tz_str.as_ref()
    }
}

impl SeriesValue for TimestampValue {
    type StepType = IntervalMonthDayNano;
    type ValueType = i64;

    fn should_stop(&self, end: Self, step: &Self::StepType, include_end: bool) -> bool {
        let step_negative = step.months < 0 || step.days < 0 || step.nanoseconds < 0;

        if include_end {
            if step_negative {
                self.value < end.value
            } else {
                self.value > end.value
            }
        } else if step_negative {
            self.value <= end.value
        } else {
            self.value >= end.value
        }
    }

    fn advance(&mut self, step: &Self::StepType) -> Result<()> {
        let tz = self
            .parsed_tz
            .unwrap_or_else(|| Tz::from_str("+00:00").unwrap());
        let Some(next_ts) =
            TimestampNanosecondType::add_month_day_nano(self.value, *step, tz)
        else {
            return plan_err!(
                "Failed to add interval {:?} to timestamp {}",
                step,
                self.value
            );
        };
        self.value = next_ts;
        Ok(())
    }

    fn advance_with_end(&mut self, end: &mut Self, step: &Self::StepType) -> Result<()> {
        let tz = self
            .parsed_tz
            .unwrap_or_else(|| Tz::from_str("+00:00").unwrap());
        if let Some(next_ts) =
            TimestampNanosecondType::add_month_day_nano(self.value, *step, tz)
        {
            self.value = next_ts;
        } else {
            // Advancing would exceed the timestamp range. Clamp `end` so the
            // series terminates after the current (last reachable) value.
            let step_negative = step.months < 0 || step.days < 0 || step.nanoseconds < 0;
            end.value = if step_negative {
                self.value.saturating_add(1)
            } else {
                self.value.saturating_sub(1)
            };
        }
        Ok(())
    }

    fn create_array(&self, values: Vec<Self::ValueType>) -> Result<ArrayRef> {
        let array = TimestampNanosecondArray::from(values);

        // Use timezone from self (now we have access to tz through &self)
        let array = match self.tz_str.as_ref() {
            Some(tz_str) => array.with_timezone(Arc::clone(tz_str)),
            None => array,
        };

        Ok(Arc::new(array))
    }

    fn to_value_type(&self) -> Self::ValueType {
        self.value
    }

    fn display_value(&self) -> String {
        self.value.to_string()
    }

    #[cfg(feature = "proto")]
    fn try_to_proto_args(
        &self,
        end: &Self,
        step: &Self::StepType,
        include_end: bool,
        name: &str,
    ) -> Result<Option<datafusion_proto_models::protobuf::generate_series_node::Args>>
    {
        use datafusion_proto_models::protobuf;
        let step = Some(datafusion_proto_common::IntervalMonthDayNanoValue {
            months: step.months,
            days: step.days,
            nanos: step.nanoseconds,
        });
        let name = proto::encode_name(name)? as i32;
        let args = match &self.tz_str {
            Some(tz) => protobuf::generate_series_node::Args::TimestampArgs(
                protobuf::GenerateSeriesArgsTimestamp {
                    start: self.value,
                    end: end.value,
                    step,
                    include_end,
                    name,
                    tz: Some(tz.to_string()),
                },
            ),
            None => protobuf::generate_series_node::Args::DateArgs(
                protobuf::GenerateSeriesArgsDate {
                    start: self.value,
                    end: end.value,
                    step,
                    include_end,
                    name,
                },
            ),
        };
        Ok(Some(args))
    }
}

/// Indicates the arguments used for generating a series.
#[derive(Debug, Clone)]
pub enum GenSeriesArgs {
    /// ContainsNull signifies that at least one argument(start, end, step) was null, thus no series will be generated.
    ContainsNull { name: &'static str },
    /// Int64Args holds the start, end, and step values for generating integer series when all arguments are not null.
    Int64Args {
        start: i64,
        end: i64,
        step: i64,
        /// Indicates whether the end value should be included in the series.
        include_end: bool,
        name: &'static str,
    },
    /// TimestampArgs holds the start, end, and step values for generating timestamp series when all arguments are not null.
    TimestampArgs {
        start: i64,
        end: i64,
        step: IntervalMonthDayNano,
        tz: Option<Arc<str>>,
        /// Indicates whether the end value should be included in the series.
        include_end: bool,
        name: &'static str,
    },
    /// DateArgs holds the start, end, and step values for generating date series when all arguments are not null.
    /// Internally, dates are converted to timestamps and use the timestamp logic.
    DateArgs {
        start: i64,
        end: i64,
        step: IntervalMonthDayNano,
        /// Indicates whether the end value should be included in the series.
        include_end: bool,
        name: &'static str,
    },
}

/// Table that generates a series of integers/timestamps from `start`(inclusive) to `end`, incrementing by step
#[derive(Debug, Clone)]
pub struct GenerateSeriesTable {
    schema: SchemaRef,
    args: GenSeriesArgs,
}

impl GenerateSeriesTable {
    pub fn new(schema: SchemaRef, args: GenSeriesArgs) -> Self {
        Self { schema, args }
    }

    /// Create a native series from the values of a demanded input row.
    pub(super) fn generator_for_expansion(
        kind: TableFunctionKind,
        args: Vec<ScalarValue>,
        batch_size: usize,
    ) -> Result<Arc<RwLock<dyn LazyBatchGenerator>>> {
        let (name, include_end) = match kind {
            TableFunctionKind::GenerateSeries => ("generate_series", true),
            TableFunctionKind::Range => ("range", false),
            TableFunctionKind::Unnest => {
                return datafusion_common::internal_err!("UNNEST is not a series");
            }
        };
        let args = args
            .into_iter()
            .map(|value| Expr::Literal(value, None))
            .collect::<Vec<_>>();
        GenerateSeriesFuncImpl { name, include_end }
            .table(&args)?
            .as_generator(batch_size)
    }

    pub fn as_generator(
        &self,
        batch_size: usize,
    ) -> Result<Arc<RwLock<dyn LazyBatchGenerator>>> {
        if batch_size == 0 {
            return plan_err!("GenerateSeriesTable: batch_size must be greater than 0");
        }
        let generator: Arc<RwLock<dyn LazyBatchGenerator>> = match &self.args {
            GenSeriesArgs::ContainsNull { name } => Arc::new(RwLock::new(Empty { name })),
            GenSeriesArgs::Int64Args {
                start,
                end,
                step,
                include_end,
                name,
            } => Arc::new(RwLock::new(GenericSeriesState {
                schema: self.schema(),
                start: *start,
                end: *end,
                step: *step,
                current: *start,
                finished: false,
                batch_size,
                include_end: *include_end,
                name,
            })),
            GenSeriesArgs::TimestampArgs {
                start,
                end,
                step,
                tz,
                include_end,
                name,
            } => {
                let parsed_tz = tz
                    .as_ref()
                    .map(|s| Tz::from_str(s.as_ref()))
                    .transpose()
                    .map_err(|e| {
                        datafusion_common::internal_datafusion_err!(
                            "Failed to parse timezone: {e}"
                        )
                    })?
                    .unwrap_or_else(|| Tz::from_str("+00:00").unwrap());
                Arc::new(RwLock::new(GenericSeriesState {
                    schema: self.schema(),
                    start: TimestampValue {
                        value: *start,
                        parsed_tz: Some(parsed_tz),
                        tz_str: tz.clone(),
                    },
                    end: TimestampValue {
                        value: *end,
                        parsed_tz: Some(parsed_tz),
                        tz_str: tz.clone(),
                    },
                    step: *step,
                    current: TimestampValue {
                        value: *start,
                        parsed_tz: Some(parsed_tz),
                        tz_str: tz.clone(),
                    },
                    finished: false,
                    batch_size,
                    include_end: *include_end,
                    name,
                }))
            }
            GenSeriesArgs::DateArgs {
                start,
                end,
                step,
                include_end,
                name,
            } => Arc::new(RwLock::new(GenericSeriesState {
                schema: self.schema(),
                start: TimestampValue {
                    value: *start,
                    parsed_tz: None,
                    tz_str: None,
                },
                end: TimestampValue {
                    value: *end,
                    parsed_tz: None,
                    tz_str: None,
                },
                step: *step,
                current: TimestampValue {
                    value: *start,
                    parsed_tz: None,
                    tz_str: None,
                },
                finished: false,
                batch_size,
                include_end: *include_end,
                name,
            })),
        };

        Ok(generator)
    }

    /// Detects output sort order to potentially remove `SortExec`.
    /// Only the `Int64` argument type is currently supported.
    fn output_ordering(&self, schema: &Schema) -> Option<PhysicalSortExpr> {
        let step = match &self.args {
            GenSeriesArgs::Int64Args { step, .. } => *step,
            _ => return None,
        };

        if schema.fields().is_empty() {
            return None;
        }

        let descending = step < 0;
        Some(PhysicalSortExpr::new(
            Arc::new(Column::new(schema.field(0).name(), 0)),
            SortOptions {
                descending,
                // this table function won't output nulls, so either is fine
                nulls_first: false,
            },
        ))
    }
}

#[derive(Debug, Clone)]
pub struct GenericSeriesState<T: SeriesValue> {
    schema: SchemaRef,
    start: T,
    end: T,
    step: T::StepType,
    batch_size: usize,
    current: T,
    finished: bool,
    include_end: bool,
    name: &'static str,
}

impl<T: SeriesValue> GenericSeriesState<T> {
    pub fn name(&self) -> &'static str {
        self.name
    }

    pub fn batch_size(&self) -> usize {
        self.batch_size
    }

    pub fn include_end(&self) -> bool {
        self.include_end
    }

    pub fn start(&self) -> &T {
        &self.start
    }

    pub fn end(&self) -> &T {
        &self.end
    }

    pub fn step(&self) -> &T::StepType {
        &self.step
    }

    pub fn current(&self) -> &T {
        &self.current
    }
}

impl<T: SeriesValue> LazyBatchGenerator for GenericSeriesState<T> {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn generate_next_batch(&mut self) -> Result<Option<RecordBatch>> {
        if self.finished {
            return Ok(None);
        }

        let mut buf = Vec::with_capacity(self.batch_size);

        while buf.len() < self.batch_size
            && !self
                .current
                .should_stop(self.end.clone(), &self.step, self.include_end)
        {
            buf.push(self.current.to_value_type());
            if self
                .current
                .should_stop(self.end.clone(), &self.step, false)
            {
                self.finished = true;
                break;
            }

            let original_end = self.end.clone();
            self.current.advance_with_end(&mut self.end, &self.step)?;
            if self
                .current
                .should_stop(self.end.clone(), &self.step, self.include_end)
            {
                self.end = original_end;
                self.finished = true;
                break;
            }
        }

        if buf.is_empty() {
            return Ok(None);
        }

        let array = self.current.create_array(buf)?;
        let batch = RecordBatch::try_new(Arc::clone(&self.schema), vec![array])?;
        Ok(Some(batch))
    }

    fn reset_state(&self) -> Arc<RwLock<dyn LazyBatchGenerator>> {
        let mut new = self.clone();
        new.current = new.start.clone();
        new.finished = false;
        Arc::new(RwLock::new(new))
    }

    #[cfg(feature = "proto")]
    fn try_to_proto(
        &self,
    ) -> Result<Option<datafusion_proto_models::protobuf::GenerateSeriesNode>> {
        use datafusion_common::utils::usize_to_wire;
        use datafusion_proto_models::protobuf;

        let Some(args) = self.start.try_to_proto_args(
            &self.end,
            &self.step,
            self.include_end,
            self.name,
        )?
        else {
            return Ok(None);
        };
        Ok(Some(protobuf::GenerateSeriesNode {
            schema: None,
            target_batch_size: usize_to_wire(
                self.batch_size,
                "GenerateSeriesNode",
                "target_batch_size",
            )?,
            args: Some(args),
        }))
    }
}

impl<T: SeriesValue> fmt::Display for GenericSeriesState<T> {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "{}: start={}, end={}, batch_size={}",
            self.name,
            self.start.display_value(),
            self.end.display_value(),
            self.batch_size
        )
    }
}

fn reach_end_int64(val: i64, end: i64, step: i64, include_end: bool) -> bool {
    if step > 0 {
        if include_end { val > end } else { val >= end }
    } else if include_end {
        val < end
    } else {
        val <= end
    }
}

/// `i64::MIN` nanoseconds since the Unix epoch, rendered as a timestamp.
const NANOS_RANGE_MIN: &str = "1677-09-21T00:12:43.145224192";
/// `i64::MAX` nanoseconds since the Unix epoch, rendered as a timestamp.
const NANOS_RANGE_MAX: &str = "2262-04-11T23:47:16.854775807";

/// Reads a timestamp literal of any [`TimeUnit`] as nanoseconds since the
/// epoch, plus its timezone. A NULL yields `None`. Errors if the value does not
/// fit in an `i64` of nanoseconds.
fn timestamp_arg_to_nanos(
    expr: &Expr,
    arg_desc: &str,
    name: &str,
) -> Result<(Option<i64>, Option<Arc<str>>)> {
    let Expr::Literal(scalar, _) = expr else {
        return plan_err!(
            "{arg_desc} for {name} must be a TIMESTAMP or NULL constant, got {expr}"
        );
    };

    let (value, nanos_per_unit, tz) = match scalar {
        ScalarValue::Null => return Ok((None, None)),
        ScalarValue::TimestampSecond(v, tz) => (v, 1_000_000_000i64, tz),
        ScalarValue::TimestampMillisecond(v, tz) => (v, 1_000_000, tz),
        ScalarValue::TimestampMicrosecond(v, tz) => (v, 1_000, tz),
        ScalarValue::TimestampNanosecond(v, tz) => (v, 1, tz),
        other => {
            return plan_err!(
                "{arg_desc} for {name} must be a TIMESTAMP or NULL constant, got {:?}",
                other.data_type()
            );
        }
    };

    let Some(value) = value else {
        return Ok((None, tz.clone()));
    };

    let nanos = value.checked_mul(nanos_per_unit).ok_or_else(|| {
        plan_datafusion_err!(
            "{arg_desc} for {name} is out of range of nanosecond timestamps: \
             {value} ({:?}) is outside {NANOS_RANGE_MIN} to {NANOS_RANGE_MAX}",
            scalar.data_type()
        )
    })?;

    Ok((Some(nanos), tz.clone()))
}

fn validate_interval_step(step: IntervalMonthDayNano) -> Result<()> {
    let has_positive_component = step.months > 0 || step.days > 0 || step.nanoseconds > 0;
    let has_negative_component = step.months < 0 || step.days < 0 || step.nanoseconds < 0;

    if !has_positive_component && !has_negative_component {
        return plan_err!("Step interval cannot be zero");
    }
    if has_positive_component && has_negative_component {
        return plan_err!("Step interval cannot have mixed signs");
    }

    Ok(())
}

#[async_trait]
impl TableProvider for GenerateSeriesTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn constraints(&self) -> Option<&Constraints> {
        static KEY: LazyLock<Constraints> = LazyLock::new(|| {
            Constraints::new_unverified(vec![Constraint::Unique(vec![0])])
        });
        // A nonzero integer step emits strictly monotone values and stops on overflow.
        (matches!(self.args, GenSeriesArgs::Int64Args { step, .. } if step != 0)
            && matches!(self.schema.fields().as_ref(), [field] if field.data_type() == &DataType::Int64 && !field.is_nullable()))
            .then_some(&KEY)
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
        let batch_size = state.config_options().execution.batch_size.get();
        let generator = self.as_generator(batch_size)?;
        let mut exec = LazyMemoryExec::try_new(self.schema(), vec![generator])?
            .with_projection(projection.map(|p| p.to_vec()));

        if let Some(ordering) = self.output_ordering(exec.schema().as_ref()) {
            exec.add_ordering([ordering]);
        }

        Ok(Arc::new(exec))
    }
}

#[derive(Debug)]
struct GenerateSeriesFuncImpl {
    name: &'static str,
    include_end: bool,
}

impl TableFunctionImpl for GenerateSeriesFuncImpl {
    fn call_with_args(&self, args: TableFunctionArgs) -> Result<Arc<dyn TableProvider>> {
        Ok(Arc::new(self.table(args.exprs())?))
    }
}

impl GenerateSeriesFuncImpl {
    fn table(&self, exprs: &[Expr]) -> Result<GenerateSeriesTable> {
        if exprs.is_empty() || exprs.len() > 3 {
            return plan_err!("{} function requires 1 to 3 arguments", self.name);
        }

        // Determine the data type from the first argument
        match &exprs[0] {
            Expr::Literal(
                // Default to int64 for null
                ScalarValue::Null | ScalarValue::Int64(_),
                _,
            ) => self.call_int64(exprs),
            Expr::Literal(s, _) if matches!(s.data_type(), DataType::Timestamp(_, _)) => {
                self.call_timestamp(exprs)
            }
            Expr::Literal(s, _) if matches!(s.data_type(), DataType::Date32) => {
                self.call_date(exprs)
            }
            Expr::Literal(scalar, _) => {
                plan_err!(
                    "Argument #1 must be an INTEGER, TIMESTAMP, DATE or NULL, got {:?}",
                    scalar.data_type()
                )
            }
            _ => plan_err!("Arguments must be literals"),
        }
    }

    fn call_int64(&self, exprs: &[Expr]) -> Result<GenerateSeriesTable> {
        let mut normalize_args = Vec::with_capacity(exprs.len());
        for (expr_index, expr) in exprs.iter().enumerate() {
            match expr {
                Expr::Literal(ScalarValue::Null | ScalarValue::Int64(None), _) => {}
                Expr::Literal(ScalarValue::Int64(Some(n)), _) => normalize_args.push(*n),
                other => {
                    return plan_err!(
                        "Argument #{} must be an INTEGER or NULL, got {:?}",
                        expr_index + 1,
                        other
                    );
                }
            }
        }

        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            false,
        )]));

        if normalize_args.len() != exprs.len() {
            // contain null
            return Ok(GenerateSeriesTable {
                schema,
                args: GenSeriesArgs::ContainsNull { name: self.name },
            });
        }

        let (start, end, step) = match &normalize_args[..] {
            [end] => (0, *end, 1),
            [start, end] => (*start, *end, 1),
            [start, end, step] => (*start, *end, *step),
            _ => {
                return plan_err!("{} function requires 1 to 3 arguments", self.name);
            }
        };

        if step == 0 {
            return plan_err!("Step cannot be zero");
        }

        Ok(GenerateSeriesTable {
            schema,
            args: GenSeriesArgs::Int64Args {
                start,
                end,
                step,
                include_end: self.include_end,
                name: self.name,
            },
        })
    }

    fn call_timestamp(&self, exprs: &[Expr]) -> Result<GenerateSeriesTable> {
        if exprs.len() != 3 {
            return plan_err!(
                "{} function with timestamps requires exactly 3 arguments",
                self.name
            );
        }

        let (start_ts, tz) =
            timestamp_arg_to_nanos(&exprs[0], "First argument", self.name)?;
        let (end_ts, _end_tz) =
            timestamp_arg_to_nanos(&exprs[1], "Second argument", self.name)?;

        // The output timezone (which also drives month/day step arithmetic)
        // comes from the start. The end's zone does not change its instant.

        // Parse step interval
        let step_interval = match &exprs[2] {
            Expr::Literal(ScalarValue::Null, _) => None,
            Expr::Literal(ScalarValue::IntervalMonthDayNano(interval), _) => *interval,
            Expr::Literal(scalar, _) => {
                return plan_err!(
                    "Third argument for {} must be an INTERVAL or NULL constant, got {:?}",
                    self.name,
                    scalar.data_type()
                );
            }
            other => {
                return plan_err!(
                    "Third argument for {} must be an INTERVAL or NULL constant, got {}",
                    self.name,
                    other
                );
            }
        };

        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Timestamp(TimeUnit::Nanosecond, tz.clone()),
            false,
        )]));

        // Check if any argument is null
        let (Some(start), Some(end), Some(step)) = (start_ts, end_ts, step_interval)
        else {
            return Ok(GenerateSeriesTable {
                schema,
                args: GenSeriesArgs::ContainsNull { name: self.name },
            });
        };

        // Validate step interval
        validate_interval_step(step)?;

        Ok(GenerateSeriesTable {
            schema,
            args: GenSeriesArgs::TimestampArgs {
                start,
                end,
                step,
                tz,
                include_end: self.include_end,
                name: self.name,
            },
        })
    }

    fn call_date(&self, exprs: &[Expr]) -> Result<GenerateSeriesTable> {
        if exprs.len() != 3 {
            return plan_err!(
                "{} function with dates requires exactly 3 arguments",
                self.name
            );
        }

        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            false,
        )]));

        // Parse start date
        let start_date = match &exprs[0] {
            Expr::Literal(ScalarValue::Date32(Some(date)), _) => *date,
            Expr::Literal(ScalarValue::Date32(None), _)
            | Expr::Literal(ScalarValue::Null, _) => {
                return Ok(GenerateSeriesTable {
                    schema,
                    args: GenSeriesArgs::ContainsNull { name: self.name },
                });
            }
            Expr::Literal(scalar, _) => {
                return plan_err!(
                    "First argument for {} must be a DATE or NULL constant, got {:?}",
                    self.name,
                    scalar.data_type()
                );
            }
            other => {
                return plan_err!(
                    "First argument for {} must be a DATE or NULL constant, got {}",
                    self.name,
                    other
                );
            }
        };

        // Parse end date
        let end_date = match &exprs[1] {
            Expr::Literal(ScalarValue::Date32(Some(date)), _) => *date,
            Expr::Literal(ScalarValue::Date32(None), _)
            | Expr::Literal(ScalarValue::Null, _) => {
                return Ok(GenerateSeriesTable {
                    schema,
                    args: GenSeriesArgs::ContainsNull { name: self.name },
                });
            }
            Expr::Literal(scalar, _) => {
                return plan_err!(
                    "Second argument for {} must be a DATE or NULL constant, got {:?}",
                    self.name,
                    scalar.data_type()
                );
            }
            other => {
                return plan_err!(
                    "Second argument for {} must be a DATE or NULL constant, got {}",
                    self.name,
                    other
                );
            }
        };

        // Parse step interval
        let step_interval = match &exprs[2] {
            Expr::Literal(ScalarValue::IntervalMonthDayNano(Some(interval)), _) => {
                *interval
            }
            Expr::Literal(ScalarValue::IntervalMonthDayNano(None), _)
            | Expr::Literal(ScalarValue::Null, _) => {
                return Ok(GenerateSeriesTable {
                    schema,
                    args: GenSeriesArgs::ContainsNull { name: self.name },
                });
            }
            Expr::Literal(scalar, _) => {
                return plan_err!(
                    "Third argument for {} must be an INTERVAL or NULL constant, got {:?}",
                    self.name,
                    scalar.data_type()
                );
            }
            other => {
                return plan_err!(
                    "Third argument for {} must be an INTERVAL or NULL constant, got {}",
                    self.name,
                    other
                );
            }
        };

        // Convert Date32 (days since epoch) to timestamp nanoseconds (nanoseconds since epoch)
        // Date32 is days since 1970-01-01, so multiply by nanoseconds per day
        const NANOS_PER_DAY: i64 = 24 * 60 * 60 * 1_000_000_000;

        // Dates outside the nanosecond timestamp range (1677-09-21 to
        // 2262-04-11) cannot be represented; return an error instead of
        // panicking (debug) or silently wrapping (release).
        let date_to_ts_nanos = |date: i32, arg: &str| {
            (date as i64).checked_mul(NANOS_PER_DAY).ok_or_else(|| {
                plan_datafusion_err!(
                    "{arg} for {} is out of range of nanosecond timestamps",
                    self.name
                )
            })
        };

        let start_ts = date_to_ts_nanos(start_date, "First argument")?;
        let end_ts = date_to_ts_nanos(end_date, "Second argument")?;

        // Validate step interval
        validate_interval_step(step_interval)?;

        Ok(GenerateSeriesTable {
            schema,
            args: GenSeriesArgs::DateArgs {
                start: start_ts,
                end: end_ts,
                step: step_interval,
                include_end: self.include_end,
                name: self.name,
            },
        })
    }
}

#[derive(Debug)]
pub struct GenerateSeriesFunc {}

impl TableFunctionImpl for GenerateSeriesFunc {
    fn call_with_args(&self, args: TableFunctionArgs) -> Result<Arc<dyn TableProvider>> {
        let impl_func = GenerateSeriesFuncImpl {
            name: "generate_series",
            include_end: true,
        };
        impl_func.call_with_args(args)
    }
}

#[derive(Debug)]
pub struct RangeFunc {}

impl TableFunctionImpl for RangeFunc {
    fn call_with_args(&self, args: TableFunctionArgs) -> Result<Arc<dyn TableProvider>> {
        let impl_func = GenerateSeriesFuncImpl {
            name: "range",
            include_end: false,
        };
        impl_func.call_with_args(args)
    }
}

#[cfg(test)]
mod generate_series_tests {
    use std::sync::Arc;

    use arrow::datatypes::{DataType, Field, IntervalMonthDayNano, Schema};
    use datafusion_catalog::TableProvider;
    use datafusion_common::Result;
    use datafusion_physical_plan::memory::LazyBatchGenerator;

    use crate::generate_series::{
        GenSeriesArgs, GenerateSeriesTable, GenericSeriesState, validate_interval_step,
    };

    #[test]
    fn rejects_mixed_sign_interval_steps() {
        assert!(validate_interval_step(IntervalMonthDayNano::new(1, -29, 0)).is_err());
        assert!(validate_interval_step(IntervalMonthDayNano::new(-1, 29, 0)).is_err());

        validate_interval_step(IntervalMonthDayNano::new(1, 29, 1))
            .expect("positive interval should be valid");
        validate_interval_step(IntervalMonthDayNano::new(-1, -29, -1))
            .expect("negative interval should be valid");
    }

    #[test]
    fn series_key_requires_nonzero_step_and_nonnull_int64_field() {
        for (step, data_type, nullable) in [
            (0, DataType::Int64, false),
            (1, DataType::Int64, true),
            (1, DataType::Int32, false),
        ] {
            let table = GenerateSeriesTable::new(
                Arc::new(Schema::new(vec![Field::new("value", data_type, nullable)])),
                GenSeriesArgs::Int64Args {
                    start: 1,
                    end: 3,
                    step,
                    include_end: true,
                    name: "generate_series",
                },
            );
            assert!(table.constraints().is_none(), "{table:?}");
        }
    }

    #[test]
    fn generate_series_rejects_zero_batch_size() {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
        let table = GenerateSeriesTable::new(
            schema,
            GenSeriesArgs::Int64Args {
                start: 1,
                end: 2,
                step: 1,
                include_end: true,
                name: "generate_series",
            },
        );

        assert!(table.as_generator(0).is_err());
    }

    #[test]
    fn test_generic_series_state_reset() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
        let mut state = GenericSeriesState::<i64> {
            schema,
            start: 1,
            end: 5,
            step: 1,
            current: 1,
            finished: false,
            batch_size: 8192,
            include_end: true,
            name: "test",
        };
        let batch = state.generate_next_batch()?.expect("missing batch");

        let state_reset = state.reset_state();
        let reset_batch = state_reset
            .write()
            .generate_next_batch()?
            .expect("missing reset batch");

        assert_eq!(batch, reset_batch);

        Ok(())
    }

    #[test]
    fn test_generic_series_state_reset_after_overflow() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
        let mut state = GenericSeriesState::<i64> {
            schema,
            start: i64::MAX - 1,
            end: i64::MAX,
            step: 2,
            current: i64::MAX - 1,
            finished: false,
            batch_size: 8192,
            include_end: true,
            name: "test",
        };
        let batch = state.generate_next_batch()?.expect("missing batch");
        assert!(state.generate_next_batch()?.is_none());

        let state_reset = state.reset_state();
        let reset_batch = state_reset
            .write()
            .generate_next_batch()?
            .expect("missing reset batch");

        assert_eq!(batch, reset_batch);

        Ok(())
    }
}
