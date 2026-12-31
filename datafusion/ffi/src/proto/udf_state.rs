// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::borrow::Cow;

use datafusion_expr::proto::UDFState;
use stabby::string::String as SString;
use stabby::vec::Vec as SVec;

/// A stable struct for sharing [`UDFState`] across FFI boundaries.
#[repr(C)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FFI_UDFState {
    /// Registry key of the decoder that rebuilds the function.
    pub type_name: SString,
    /// Serialized state of this function instance.
    pub payload: SVec<u8>,
}

impl From<UDFState> for FFI_UDFState {
    fn from(state: UDFState) -> Self {
        Self {
            type_name: state.type_name.as_ref().into(),
            payload: state.payload.into_iter().collect(),
        }
    }
}

impl From<FFI_UDFState> for UDFState {
    fn from(state: FFI_UDFState) -> Self {
        Self {
            type_name: Cow::Owned(state.type_name.into()),
            payload: state.payload.into_iter().collect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{ArrayRef, Int64Array};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::physical_expr::aggregate::AggregateExprBuilder;
    use datafusion::physical_expr::window::StandardWindowExpr;
    use datafusion::physical_plan::aggregates::{
        AggregateExec, AggregateMode, PhysicalGroupBy,
    };
    use datafusion::physical_plan::expressions::col;
    use datafusion::physical_plan::projection::ProjectionExec;
    use datafusion::physical_plan::windows::{WindowAggExec, create_udwf_window_expr};
    use datafusion::physical_plan::{ExecutionPlan, collect};
    use datafusion::prelude::{SessionConfig, SessionContext};
    use datafusion_common::{Result, ScalarValue, assert_contains, exec_err};
    use datafusion_execution::proto::{
        AggregateUdfFromProto, FunctionDecodeCtx, FunctionEncodeCtx, ScalarUdfFromProto,
        UDFState, WindowUdfFromProto,
    };
    use datafusion_expr::function::{PartitionEvaluatorArgs, WindowUDFFieldArgs};
    use datafusion_expr::{
        Accumulator, AggregateUDF, AggregateUDFImpl, ColumnarValue, PartitionEvaluator,
        ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility, WindowFrame,
        WindowUDF, WindowUDFImpl,
    };
    use datafusion_functions_aggregate_common::accumulator::AccumulatorArgs;
    use datafusion_physical_expr::ScalarFunctionExpr;
    use datafusion_physical_expr_common::physical_expr::PhysicalExpr;
    use datafusion_proto::bytes::{physical_plan_from_bytes, physical_plan_to_bytes};

    use super::*;
    use crate::udaf::{FFI_AggregateUDF, ForeignAggregateUDF};
    use crate::udf::{FFI_ScalarUDF, ForeignScalarUDF};
    use crate::udwf::{FFI_WindowUDF, ForeignWindowUDF};

    fn int64_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, true)]))
    }

    fn encode_named_i64(name: &str, value: i64) -> Vec<u8> {
        let mut payload = Vec::with_capacity(8 + name.len());
        payload.extend_from_slice(&value.to_le_bytes());
        payload.extend_from_slice(name.as_bytes());
        payload
    }

    fn decode_named_i64(payload: &[u8]) -> (String, i64) {
        let (val_bytes, name_bytes) = payload.split_at(8);
        let value = i64::from_le_bytes(val_bytes.try_into().unwrap());
        let name = std::str::from_utf8(name_bytes).unwrap().to_string();
        (name, value)
    }

    fn memory_source(values: Vec<i64>) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = int64_schema();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(values))],
        )?;
        Ok(MemorySourceConfig::try_new_exec(
            &[vec![batch]],
            schema,
            None,
        )?)
    }

    async fn run_i64_column(
        plan: Arc<dyn ExecutionPlan>,
        ctx: &SessionContext,
        col_idx: usize,
    ) -> Result<Vec<i64>> {
        let batches = collect(plan, ctx.task_ctx()).await?;
        assert_eq!(batches.len(), 1);
        let array = batches[0]
            .column(col_idx)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        Ok(array.values().to_vec())
    }

    fn wrap_foreign_scalar_udf(udf: impl ScalarUDFImpl + 'static) -> ScalarUDF {
        let mut ffi_udf = FFI_ScalarUDF::from(Arc::new(ScalarUDF::from(udf)));
        ffi_udf.library_marker_id = crate::mock_foreign_marker_id;
        let foreign_impl: Arc<dyn ScalarUDFImpl> = (&ffi_udf).into();
        assert!(foreign_impl.is::<ForeignScalarUDF>());
        ScalarUDF::new_from_shared_impl(foreign_impl)
    }

    fn wrap_foreign_aggregate_udf(udaf: impl AggregateUDFImpl + 'static) -> AggregateUDF {
        let mut ffi_udaf = FFI_AggregateUDF::from(Arc::new(AggregateUDF::from(udaf)));
        ffi_udaf.library_marker_id = crate::mock_foreign_marker_id;
        let foreign_impl: Arc<dyn AggregateUDFImpl> = (&ffi_udaf).into();
        assert!(foreign_impl.is::<ForeignAggregateUDF>());
        AggregateUDF::new_from_shared_impl(foreign_impl)
    }

    fn wrap_foreign_window_udf(udwf: impl WindowUDFImpl + 'static) -> WindowUDF {
        let mut ffi_udwf = FFI_WindowUDF::from(Arc::new(WindowUDF::from(udwf)));
        ffi_udwf.library_marker_id = crate::mock_foreign_marker_id;
        let foreign_impl: Arc<dyn WindowUDFImpl> = (&ffi_udwf).into();
        assert!(foreign_impl.is::<ForeignWindowUDF>());
        WindowUDF::new_from_shared_impl(foreign_impl)
    }

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct ScaleBy {
        name: String,
        factor: i64,
        signature: Signature,
    }

    impl ScaleBy {
        fn new(name: &str, factor: i64) -> Self {
            Self {
                name: name.to_string(),
                factor,
                signature: Signature::exact(vec![DataType::Int64], Volatility::Immutable),
            }
        }
    }

    impl ScalarUDFImpl for ScaleBy {
        fn name(&self) -> &str {
            &self.name
        }

        fn signature(&self) -> &Signature {
            &self.signature
        }

        fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
            Ok(DataType::Int64)
        }

        fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
            let ColumnarValue::Array(array) = &args.args[0] else {
                return exec_err!("expected an array");
            };
            let array = array.as_any().downcast_ref::<Int64Array>().unwrap();
            let out: Int64Array =
                array.iter().map(|v| v.map(|v| v * self.factor)).collect();
            Ok(ColumnarValue::Array(Arc::new(out)))
        }

        fn try_encode_state(
            &self,
            _ctx: &FunctionEncodeCtx<'_>,
        ) -> Result<Option<UDFState>> {
            Ok(Some(Self::encode_state(encode_named_i64(
                &self.name,
                self.factor,
            ))))
        }
    }

    impl ScalarUdfFromProto for ScaleBy {
        const NAME: &'static str = "datafusion.ffi.tests.ScaleBy";

        fn try_from_proto(
            payload: &[u8],
            _ctx: &FunctionDecodeCtx<'_>,
        ) -> Result<Arc<ScalarUDF>> {
            let (name, factor) = decode_named_i64(payload);
            Ok(Arc::new(ScalarUDF::new_from_impl(Self::new(&name, factor))))
        }
    }

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct SumScaled {
        name: String,
        factor: i64,
        signature: Signature,
    }

    impl SumScaled {
        fn new(name: &str, factor: i64) -> Self {
            Self {
                name: name.to_string(),
                factor,
                signature: Signature::exact(vec![DataType::Int64], Volatility::Immutable),
            }
        }
    }

    impl AggregateUDFImpl for SumScaled {
        fn name(&self) -> &str {
            &self.name
        }

        fn signature(&self) -> &Signature {
            &self.signature
        }

        fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
            Ok(DataType::Int64)
        }

        fn accumulator(
            &self,
            _acc_args: AccumulatorArgs,
        ) -> Result<Box<dyn Accumulator>> {
            Ok(Box::new(SumScaledAcc {
                factor: self.factor,
                sum: 0,
            }))
        }

        fn try_encode_state(
            &self,
            _ctx: &FunctionEncodeCtx<'_>,
        ) -> Result<Option<UDFState>> {
            Ok(Some(Self::encode_state(encode_named_i64(
                &self.name,
                self.factor,
            ))))
        }
    }

    impl AggregateUdfFromProto for SumScaled {
        const NAME: &'static str = "datafusion.ffi.tests.SumScaled";

        fn try_from_proto(
            payload: &[u8],
            _ctx: &FunctionDecodeCtx<'_>,
        ) -> Result<Arc<AggregateUDF>> {
            let (name, factor) = decode_named_i64(payload);
            Ok(Arc::new(AggregateUDF::new_from_impl(Self::new(
                &name, factor,
            ))))
        }
    }

    #[derive(Debug)]
    struct SumScaledAcc {
        factor: i64,
        sum: i64,
    }

    impl Accumulator for SumScaledAcc {
        fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
            let values = values[0].as_any().downcast_ref::<Int64Array>().unwrap();
            self.sum += values.iter().flatten().sum::<i64>() * self.factor;
            Ok(())
        }

        fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
            let states = states[0].as_any().downcast_ref::<Int64Array>().unwrap();
            self.sum += states.iter().flatten().sum::<i64>();
            Ok(())
        }

        fn evaluate(&mut self) -> Result<ScalarValue> {
            Ok(ScalarValue::Int64(Some(self.sum)))
        }

        fn state(&mut self) -> Result<Vec<ScalarValue>> {
            Ok(vec![ScalarValue::Int64(Some(self.sum))])
        }

        fn size(&self) -> usize {
            size_of_val(self)
        }
    }

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct RowTimes {
        name: String,
        factor: i64,
        signature: Signature,
    }

    impl RowTimes {
        fn new(name: &str, factor: i64) -> Self {
            Self {
                name: name.to_string(),
                factor,
                signature: Signature::nullary(Volatility::Immutable),
            }
        }
    }

    impl WindowUDFImpl for RowTimes {
        fn name(&self) -> &str {
            &self.name
        }

        fn signature(&self) -> &Signature {
            &self.signature
        }

        fn partition_evaluator(
            &self,
            _args: PartitionEvaluatorArgs,
        ) -> Result<Box<dyn PartitionEvaluator>> {
            Ok(Box::new(RowTimesEvaluator {
                factor: self.factor,
            }))
        }

        fn field(&self, field_args: WindowUDFFieldArgs) -> Result<Arc<Field>> {
            Ok(Arc::new(Field::new(
                field_args.name(),
                DataType::Int64,
                false,
            )))
        }

        fn try_encode_state(
            &self,
            _ctx: &FunctionEncodeCtx<'_>,
        ) -> Result<Option<UDFState>> {
            Ok(Some(Self::encode_state(encode_named_i64(
                &self.name,
                self.factor,
            ))))
        }
    }

    impl WindowUdfFromProto for RowTimes {
        const NAME: &'static str = "datafusion.ffi.tests.RowTimes";

        fn try_from_proto(
            payload: &[u8],
            _ctx: &FunctionDecodeCtx<'_>,
        ) -> Result<Arc<WindowUDF>> {
            let (name, factor) = decode_named_i64(payload);
            Ok(Arc::new(WindowUDF::new_from_impl(Self::new(&name, factor))))
        }
    }

    #[derive(Debug)]
    struct RowTimesEvaluator {
        factor: i64,
    }

    impl PartitionEvaluator for RowTimesEvaluator {
        fn evaluate_all(
            &mut self,
            _values: &[ArrayRef],
            num_rows: usize,
        ) -> Result<ArrayRef> {
            Ok(Arc::new(Int64Array::from_iter_values(
                (1..=num_rows as i64).map(|n| n * self.factor),
            )))
        }
    }

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct FailingEncodeScalarUdf(Signature);

    impl ScalarUDFImpl for FailingEncodeScalarUdf {
        fn name(&self) -> &str {
            "failing_encode_scalar"
        }

        fn signature(&self) -> &Signature {
            &self.0
        }

        fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
            Ok(DataType::Int64)
        }

        fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
            exec_err!("not meant to be invoked")
        }

        fn try_encode_state(
            &self,
            _ctx: &FunctionEncodeCtx<'_>,
        ) -> Result<Option<UDFState>> {
            exec_err!("scalar state encoding failed")
        }
    }

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct FailingEncodeAggregateUdf(Signature);

    impl AggregateUDFImpl for FailingEncodeAggregateUdf {
        fn name(&self) -> &str {
            "failing_encode_aggregate"
        }

        fn signature(&self) -> &Signature {
            &self.0
        }

        fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
            Ok(DataType::Int64)
        }

        fn accumulator(
            &self,
            _acc_args: AccumulatorArgs,
        ) -> Result<Box<dyn Accumulator>> {
            exec_err!("not meant to be invoked")
        }

        fn try_encode_state(
            &self,
            _ctx: &FunctionEncodeCtx<'_>,
        ) -> Result<Option<UDFState>> {
            exec_err!("aggregate state encoding failed")
        }
    }

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct FailingEncodeWindowUdf(Signature);

    impl WindowUDFImpl for FailingEncodeWindowUdf {
        fn name(&self) -> &str {
            "failing_encode_window"
        }

        fn signature(&self) -> &Signature {
            &self.0
        }

        fn partition_evaluator(
            &self,
            _args: PartitionEvaluatorArgs,
        ) -> Result<Box<dyn PartitionEvaluator>> {
            exec_err!("not meant to be invoked")
        }

        fn field(&self, field_args: WindowUDFFieldArgs) -> Result<Arc<Field>> {
            Ok(Arc::new(Field::new(
                field_args.name(),
                DataType::Int64,
                false,
            )))
        }

        fn try_encode_state(
            &self,
            _ctx: &FunctionEncodeCtx<'_>,
        ) -> Result<Option<UDFState>> {
            exec_err!("window state encoding failed")
        }
    }

    #[test]
    fn test_ffi_udf_state_roundtrip() {
        let non_empty = UDFState {
            type_name: Cow::Borrowed("my.plugin.State"),
            payload: vec![1, 2, 3, 4],
        };
        let ffi_state = FFI_UDFState::from(non_empty.clone());
        assert_eq!(UDFState::from(ffi_state), non_empty);

        let empty_payload = UDFState {
            type_name: Cow::Owned("my.plugin.Empty".to_string()),
            payload: Vec::new(),
        };
        let ffi_empty = FFI_UDFState::from(empty_payload.clone());
        assert_eq!(UDFState::from(ffi_empty), empty_payload);
    }

    #[test]
    fn test_stateless_foreign_udfs_return_none() -> Result<()> {
        let ctx = FunctionEncodeCtx::new();

        let scalar =
            wrap_foreign_scalar_udf(datafusion::functions::math::abs::AbsFunc::new());
        assert_eq!(scalar.try_encode_state(&ctx)?, None);

        let aggregate =
            wrap_foreign_aggregate_udf(datafusion::functions_aggregate::sum::Sum::new());
        assert_eq!(aggregate.try_encode_state(&ctx)?, None);

        let window = wrap_foreign_window_udf(
            datafusion::functions_window::lead_lag::WindowShift::lag(),
        );
        assert_eq!(window.try_encode_state(&ctx)?, None);

        Ok(())
    }

    #[test]
    fn test_failing_try_encode_state_propagates_across_ffi() {
        let ctx = FunctionEncodeCtx::new();
        let sig = Signature::exact(vec![DataType::Int64], Volatility::Immutable);

        let scalar = wrap_foreign_scalar_udf(FailingEncodeScalarUdf(sig.clone()));
        let err = scalar.try_encode_state(&ctx).unwrap_err();
        assert_contains!(err.to_string(), "scalar state encoding failed");

        let aggregate =
            wrap_foreign_aggregate_udf(FailingEncodeAggregateUdf(sig.clone()));
        let err = aggregate.try_encode_state(&ctx).unwrap_err();
        assert_contains!(err.to_string(), "aggregate state encoding failed");

        let window = wrap_foreign_window_udf(FailingEncodeWindowUdf(Signature::nullary(
            Volatility::Immutable,
        )));
        let err = window.try_encode_state(&ctx).unwrap_err();
        assert_contains!(err.to_string(), "window state encoding failed");
    }

    #[tokio::test]
    async fn test_foreign_stateful_scalar_udf_plan_roundtrip() -> Result<()> {
        let schema = int64_schema();
        let foreign_udf = wrap_foreign_scalar_udf(ScaleBy::new("scale_by_7", 7));
        let expr: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::try_new(
            Arc::new(foreign_udf),
            vec![col("x", &schema)?],
            &schema,
            Arc::new(Default::default()),
        )?);
        let plan: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
            vec![(expr, "scale_by_7".to_string())],
            memory_source(vec![1, 2, 3])?,
        )?);

        let bytes = physical_plan_to_bytes(plan)?;

        let mut worker_config = SessionConfig::new();
        worker_config.update_extension(ScaleBy::register_proto)?;
        let worker_ctx = SessionContext::new_with_config(worker_config);
        assert!(
            worker_ctx
                .state()
                .scalar_functions()
                .get("scale_by_7")
                .is_none()
        );

        let decoded = physical_plan_from_bytes(&bytes, &worker_ctx.task_ctx())?;
        assert_eq!(
            run_i64_column(decoded, &worker_ctx, 0).await?,
            vec![7, 14, 21]
        );

        let unconfigured_worker = SessionContext::new();
        let err = physical_plan_from_bytes(&bytes, &unconfigured_worker.task_ctx())
            .unwrap_err();
        assert_contains!(err.to_string(), ScaleBy::NAME);

        Ok(())
    }

    #[tokio::test]
    async fn test_foreign_stateful_scalar_udf_encode_error_fails_plan_serialization()
    -> Result<()> {
        let schema = int64_schema();
        let foreign_udf = wrap_foreign_scalar_udf(FailingEncodeScalarUdf(
            Signature::exact(vec![DataType::Int64], Volatility::Immutable),
        ));
        let expr: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::try_new(
            Arc::new(foreign_udf),
            vec![col("x", &schema)?],
            &schema,
            Arc::new(Default::default()),
        )?);
        let plan: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
            vec![(expr, "failing_encode_scalar".to_string())],
            memory_source(vec![1, 2, 3])?,
        )?);

        let err = physical_plan_to_bytes(plan).unwrap_err();
        assert_contains!(err.to_string(), "scalar state encoding failed");

        Ok(())
    }

    #[tokio::test]
    async fn test_foreign_stateful_aggregate_udf_plan_roundtrip() -> Result<()> {
        let schema = int64_schema();
        let foreign_udaf = wrap_foreign_aggregate_udf(SumScaled::new("sum_by_5", 5));
        let aggr_expr = Arc::new(
            AggregateExprBuilder::new(Arc::new(foreign_udaf), vec![col("x", &schema)?])
                .schema(Arc::clone(&schema))
                .alias("sum_by_5")
                .build()?,
        );
        let plan: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
            AggregateMode::Single,
            PhysicalGroupBy::new_single(vec![]),
            vec![aggr_expr],
            vec![None],
            memory_source(vec![1, 2, 3])?,
            schema,
        )?);

        let bytes = physical_plan_to_bytes(plan)?;

        let mut worker_config = SessionConfig::new();
        worker_config.update_extension(SumScaled::register_proto)?;
        let worker_ctx = SessionContext::new_with_config(worker_config);
        assert!(
            worker_ctx
                .state()
                .aggregate_functions()
                .get("sum_by_5")
                .is_none()
        );

        let decoded = physical_plan_from_bytes(&bytes, &worker_ctx.task_ctx())?;
        assert_eq!(run_i64_column(decoded, &worker_ctx, 0).await?, vec![30]);

        let unconfigured_worker = SessionContext::new();
        let err = physical_plan_from_bytes(&bytes, &unconfigured_worker.task_ctx())
            .unwrap_err();
        assert_contains!(err.to_string(), SumScaled::NAME);

        Ok(())
    }

    #[tokio::test]
    async fn test_foreign_stateful_window_udf_plan_roundtrip() -> Result<()> {
        let schema = int64_schema();
        let foreign_udwf = wrap_foreign_window_udf(RowTimes::new("row_times_4", 4));
        let udwf_expr = create_udwf_window_expr(
            &Arc::new(foreign_udwf),
            &[],
            &schema,
            "row_times_4".to_string(),
            false,
        )?;
        let window_expr = Arc::new(StandardWindowExpr::new(
            udwf_expr,
            &[],
            &[],
            Arc::new(WindowFrame::new(None)),
        ));
        let plan: Arc<dyn ExecutionPlan> = Arc::new(WindowAggExec::try_new(
            vec![window_expr],
            memory_source(vec![10, 20, 30])?,
            false,
        )?);

        let bytes = physical_plan_to_bytes(plan)?;

        let mut worker_config = SessionConfig::new();
        worker_config.update_extension(RowTimes::register_proto)?;
        let worker_ctx = SessionContext::new_with_config(worker_config);
        assert!(
            worker_ctx
                .state()
                .window_functions()
                .get("row_times_4")
                .is_none()
        );

        let decoded = physical_plan_from_bytes(&bytes, &worker_ctx.task_ctx())?;
        assert_eq!(
            run_i64_column(decoded, &worker_ctx, 1).await?,
            vec![4, 8, 12]
        );

        let unconfigured_worker = SessionContext::new();
        let err = physical_plan_from_bytes(&bytes, &unconfigured_worker.task_ctx())
            .unwrap_err();
        assert_contains!(err.to_string(), RowTimes::NAME);

        Ok(())
    }
}
