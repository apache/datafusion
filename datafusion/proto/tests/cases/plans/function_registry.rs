// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Stateful scalar, aggregate, window, and higher-order functions decoded
//! through `ProtoDecoderRegistry` instead of `PhysicalExtensionCodec`.

use std::sync::Arc;

use arrow::array::{Array, Int64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::SessionContext;
use datafusion_common::Result;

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

async fn run_i64_columns(
    plan: Arc<dyn ExecutionPlan>,
    ctx: &SessionContext,
) -> Result<Vec<Vec<i64>>> {
    let batches = collect(plan, ctx.task_ctx()).await?;
    assert_eq!(batches.len(), 1);
    Ok(batches[0]
        .columns()
        .iter()
        .map(|c| {
            let c = c.as_any().downcast_ref::<Int64Array>().unwrap();
            c.values().to_vec()
        })
        .collect())
}

mod scalar {
    use super::*;
    use datafusion::physical_expr::async_scalar_function::AsyncFuncExpr;
    use datafusion::physical_plan::async_func::AsyncFuncExec;
    use datafusion::physical_plan::expressions::col;
    use datafusion::physical_plan::projection::ProjectionExec;
    use datafusion::prelude::SessionConfig;
    use datafusion_common::{exec_err, not_impl_err};
    use datafusion_execution::proto::{
        FunctionDecodeCtx, FunctionEncodeCtx, ScalarUdfFromProto, UDFState,
    };
    use datafusion_expr::async_udf::{AsyncScalarUDF, AsyncScalarUDFImpl};
    use datafusion_expr::{
        ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
        Volatility,
    };
    use datafusion_physical_expr::ScalarFunctionExpr;
    use datafusion_physical_expr_common::physical_expr::PhysicalExpr;
    use datafusion_proto::bytes::{physical_plan_from_bytes, physical_plan_to_bytes};
    use datafusion_proto::physical_plan::DefaultPhysicalExtensionCodec;
    use datafusion_proto::physical_plan::from_proto::parse_physical_expr;
    use datafusion_proto::physical_plan::to_proto::serialize_physical_expr;
    use datafusion_proto::protobuf::physical_expr_node::ExprType;
    use datafusion_proto::protobuf::{
        ExtensionFunctionNode, physical_scalar_udf_node::Function,
    };

    /// Multiplies `x` by `factor`. Supports both sync and async execution by
    /// encoding `ctx.is_async()` alongside `name` and `factor`.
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
            ctx: &FunctionEncodeCtx<'_>,
        ) -> Result<Option<UDFState>> {
            let mut payload = Vec::with_capacity(9 + self.name.len());
            payload.push(u8::from(ctx.is_async()));
            payload.extend_from_slice(&encode_named_i64(&self.name, self.factor));
            Ok(Some(Self::encode_state(payload)))
        }
    }

    #[async_trait::async_trait]
    impl AsyncScalarUDFImpl for ScaleBy {
        async fn invoke_async_with_args(
            &self,
            args: ScalarFunctionArgs,
        ) -> Result<ColumnarValue> {
            self.invoke_with_args(args)
        }
    }

    impl ScalarUdfFromProto for ScaleBy {
        const NAME: &'static str = "datafusion.tests.ScaleBy";

        fn try_from_proto(
            payload: &[u8],
            _ctx: &FunctionDecodeCtx<'_>,
        ) -> Result<Arc<ScalarUDF>> {
            let (&is_async, rest) = payload
                .split_first()
                .ok_or_else(|| datafusion_common::internal_datafusion_err!("empty"))?;
            let (name, factor) = decode_named_i64(rest);
            let inner = ScaleBy::new(&name, factor);
            if is_async != 0 {
                Ok(Arc::new(
                    AsyncScalarUDF::new(Arc::new(inner)).into_scalar_udf(),
                ))
            } else {
                Ok(Arc::new(ScalarUDF::new_from_impl(inner)))
            }
        }
    }

    /// Fixed-name self-encoded UDF with a zero-byte payload.
    #[derive(Debug, PartialEq, Eq, Hash)]
    struct EmptyPayloadUdf(Signature);

    impl EmptyPayloadUdf {
        fn new() -> Self {
            Self(Signature::exact(
                vec![DataType::Int64],
                Volatility::Immutable,
            ))
        }
    }

    impl ScalarUDFImpl for EmptyPayloadUdf {
        fn name(&self) -> &str {
            "empty_payload"
        }
        fn signature(&self) -> &Signature {
            &self.0
        }
        fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
            Ok(DataType::Int64)
        }
        fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
            let ColumnarValue::Array(array) = &args.args[0] else {
                return exec_err!("expected an array");
            };
            let array = array.as_any().downcast_ref::<Int64Array>().unwrap();
            let out: Int64Array = array.iter().map(|v| v.map(|v| v + 100)).collect();
            Ok(ColumnarValue::Array(Arc::new(out)))
        }
        fn try_encode_state(
            &self,
            _ctx: &FunctionEncodeCtx<'_>,
        ) -> Result<Option<UDFState>> {
            Ok(Some(Self::encode_state(Vec::new())))
        }
    }

    impl ScalarUdfFromProto for EmptyPayloadUdf {
        const NAME: &'static str = "datafusion.tests.EmptyPayloadUdf";

        fn try_from_proto(
            payload: &[u8],
            _ctx: &FunctionDecodeCtx<'_>,
        ) -> Result<Arc<ScalarUDF>> {
            assert!(payload.is_empty());
            Ok(Arc::new(ScalarUDF::new_from_impl(Self::new())))
        }
    }

    fn call(udf: ScalarUDF) -> Result<Arc<dyn PhysicalExpr>> {
        let schema = int64_schema();
        Ok(Arc::new(ScalarFunctionExpr::try_new(
            Arc::new(udf),
            vec![col("x", &schema)?],
            &schema,
            Arc::new(Default::default()),
        )?))
    }

    fn project(udfs: Vec<ScalarUDF>) -> Result<Arc<dyn ExecutionPlan>> {
        let source = memory_source(vec![1, 2, 3])?;
        let exprs = udfs
            .into_iter()
            .map(|udf| {
                let name = udf.name().to_string();
                Ok((call(udf)?, name))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Arc::new(ProjectionExec::try_new(exprs, source)?))
    }

    fn async_plan(udf: ScalarUDF) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = int64_schema();
        let source = memory_source(vec![1, 2, 3])?;
        let async_expr =
            Arc::new(AsyncFuncExpr::try_new("__async_fn_0", call(udf)?, &schema)?);
        Ok(Arc::new(AsyncFuncExec::try_new(vec![async_expr], source)?))
    }

    fn registry_session() -> Result<SessionContext> {
        let mut config = SessionConfig::new();
        config.update_extension(ScaleBy::register_proto)?;
        config.update_extension(EmptyPayloadUdf::register_proto)?;
        Ok(SessionContext::new_with_config(config))
    }

    #[tokio::test]
    async fn one_type_two_sql_names_and_alias_round_trip() -> Result<()> {
        let plan = project(vec![
            ScalarUDF::new_from_impl(ScaleBy::new("scale_by_7", 7)).with_aliases(["sb7"]),
            ScalarUDF::new_from_impl(ScaleBy::new("scale_by_3", 3)),
        ])?;
        let bytes = physical_plan_to_bytes(plan)?;

        let ctx = registry_session()?;
        assert!(ctx.state().scalar_functions().get("scale_by_7").is_none());
        let decoded = physical_plan_from_bytes(&bytes, &ctx.task_ctx())?;
        assert_eq!(
            run_i64_columns(decoded, &ctx).await?,
            vec![vec![7, 14, 21], vec![3, 6, 9]]
        );
        Ok(())
    }

    #[tokio::test]
    async fn empty_payload_self_encoded_udf_round_trips() -> Result<()> {
        let udf = ScalarUDF::new_from_impl(EmptyPayloadUdf::new());
        let node = serialize_physical_expr(
            &call(udf.clone())?,
            &DefaultPhysicalExtensionCodec {},
        )?;
        let Some(ExprType::ScalarUdf(node)) = node.expr_type else {
            panic!("expected PhysicalScalarUdfNode");
        };
        assert_eq!(
            node.function,
            Some(Function::Extension(ExtensionFunctionNode {
                name: EmptyPayloadUdf::NAME.to_string(),
                payload: Vec::new(),
            }))
        );
        assert_eq!(node.fun_definition, None);

        let bytes = physical_plan_to_bytes(project(vec![udf])?)?;
        let ctx = registry_session()?;
        assert!(
            ctx.state()
                .scalar_functions()
                .get("empty_payload")
                .is_none()
        );
        let decoded = physical_plan_from_bytes(&bytes, &ctx.task_ctx())?;
        assert_eq!(
            run_i64_columns(decoded, &ctx).await?,
            vec![vec![101, 102, 103]]
        );
        Ok(())
    }

    #[tokio::test]
    async fn dual_sync_and_async_stateful_udf_round_trips_via_ctx_is_async() -> Result<()>
    {
        let sync_udf = ScalarUDF::new_from_impl(ScaleBy::new("scale_sync", 4));
        let async_udf = AsyncScalarUDF::new(Arc::new(ScaleBy::new("scale_async", 4)))
            .into_scalar_udf();

        let sync_bytes = physical_plan_to_bytes(project(vec![sync_udf])?)?;
        let async_bytes = physical_plan_to_bytes(async_plan(async_udf)?)?;

        let ctx = registry_session()?;
        let decoded_sync = physical_plan_from_bytes(&sync_bytes, &ctx.task_ctx())?;
        assert_eq!(
            run_i64_columns(decoded_sync, &ctx).await?,
            vec![vec![4, 8, 12]]
        );

        let decoded_async = physical_plan_from_bytes(&async_bytes, &ctx.task_ctx())?;
        assert_eq!(
            run_i64_columns(decoded_async, &ctx).await?,
            vec![vec![1, 2, 3], vec![4, 8, 12]]
        );
        Ok(())
    }

    #[test]
    fn async_func_exec_rejects_decoder_returning_sync_udf() -> Result<()> {
        #[derive(Debug, PartialEq, Eq, Hash)]
        struct BrokenAsyncDecoder(Signature);
        impl ScalarUDFImpl for BrokenAsyncDecoder {
            fn name(&self) -> &str {
                "broken"
            }
            fn signature(&self) -> &Signature {
                &self.0
            }
            fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
                Ok(DataType::Int64)
            }
            fn invoke_with_args(
                &self,
                _args: ScalarFunctionArgs,
            ) -> Result<ColumnarValue> {
                not_impl_err!("unused")
            }
        }
        impl ScalarUdfFromProto for BrokenAsyncDecoder {
            const NAME: &'static str = ScaleBy::NAME;
            fn try_from_proto(
                _payload: &[u8],
                _ctx: &FunctionDecodeCtx<'_>,
            ) -> Result<Arc<ScalarUDF>> {
                Ok(Arc::new(ScalarUDF::new_from_impl(ScaleBy::new(
                    "scale_async",
                    1,
                ))))
            }
        }

        let udf = AsyncScalarUDF::new(Arc::new(ScaleBy::new("scale_async", 4)))
            .into_scalar_udf();
        let bytes = physical_plan_to_bytes(async_plan(udf)?)?;
        let mut config = SessionConfig::new();
        config.update_extension(BrokenAsyncDecoder::register_proto)?;
        let ctx = SessionContext::new_with_config(config);

        let err = physical_plan_from_bytes(&bytes, &ctx.task_ctx()).unwrap_err();
        assert!(
            err.to_string().contains(
                "AsyncFuncExec expects an AsyncScalarUDF for 'scale_async', \
                 but the decoded function is synchronous"
            ),
            "{err}"
        );
        Ok(())
    }

    #[test]
    fn unregistered_type_name_errors() -> Result<()> {
        let plan = project(vec![ScalarUDF::new_from_impl(ScaleBy::new(
            "scale_by_7",
            7,
        ))])?;
        let bytes = physical_plan_to_bytes(plan)?;
        let mut config = SessionConfig::new();
        config.update_extension(EmptyPayloadUdf::register_proto)?;
        let ctx = SessionContext::new_with_config(config);
        let err = physical_plan_from_bytes(&bytes, &ctx.task_ctx()).unwrap_err();
        assert!(
            err.to_string().contains(
                "No decoder is registered for the scalar function type \
                 'datafusion.tests.ScaleBy'"
            ),
            "{err}"
        );
        assert!(
            err.to_string().contains(
                "Registered scalar function types: datafusion.tests.EmptyPayloadUdf"
            ),
            "{err}"
        );
        Ok(())
    }

    #[test]
    fn extension_paired_with_legacy_fun_definition_errors() -> Result<()> {
        let udf = ScalarUDF::new_from_impl(EmptyPayloadUdf::new());
        let mut proto =
            serialize_physical_expr(&call(udf)?, &DefaultPhysicalExtensionCodec {})?;
        let Some(ExprType::ScalarUdf(node)) = proto.expr_type.as_mut() else {
            panic!("expected PhysicalScalarUdfNode");
        };
        node.fun_definition = Some(b"legacy".to_vec());

        let ctx = registry_session()?;
        let err = parse_physical_expr(
            &proto,
            &ctx.task_ctx(),
            &int64_schema(),
            &DefaultPhysicalExtensionCodec {},
        )
        .unwrap_err();
        assert!(err.to_string().contains("legacy fun_definition"), "{err}");
        Ok(())
    }
}

mod aggregate {
    use super::*;
    use arrow::array::ArrayRef;
    use datafusion::physical_expr::aggregate::{
        AggregateExprBuilder, AggregateFunctionExpr,
    };
    use datafusion::physical_plan::aggregates::{
        AggregateExec, AggregateMode, PhysicalGroupBy,
    };
    use datafusion::physical_plan::expressions::col;
    use datafusion::physical_plan::windows::{PlainAggregateWindowExpr, WindowAggExec};
    use datafusion::prelude::SessionConfig;
    use datafusion_common::ScalarValue;
    use datafusion_execution::proto::{
        AggregateUdfFromProto, FunctionDecodeCtx, FunctionEncodeCtx, UDFState,
    };
    use datafusion_expr::function::AccumulatorArgs;
    use datafusion_expr::{
        Accumulator, AggregateUDF, AggregateUDFImpl, Signature, Volatility, WindowFrame,
    };
    use datafusion_proto::bytes::{physical_plan_from_bytes, physical_plan_to_bytes};
    use datafusion_proto::physical_plan::{
        AsExecutionPlan, DefaultPhysicalExtensionCodec,
    };
    use datafusion_proto::protobuf::physical_aggregate_expr_node::AggregateFunction;
    use datafusion_proto::protobuf::physical_expr_node::ExprType;
    use datafusion_proto::protobuf::physical_plan_node::PhysicalPlanType;
    use datafusion_proto::protobuf::{ExtensionFunctionNode, PhysicalPlanNode};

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
        fn accumulator(&self, _args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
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
        const NAME: &'static str = "datafusion.tests.SumScaled";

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

    fn agg_expr(udaf: AggregateUDF) -> Result<Arc<AggregateFunctionExpr>> {
        let schema = int64_schema();
        let alias = udaf.name().to_string();
        Ok(Arc::new(
            AggregateExprBuilder::new(Arc::new(udaf), vec![col("x", &schema)?])
                .schema(schema)
                .alias(alias)
                .build()?,
        ))
    }

    #[tokio::test]
    async fn stateful_udaf_round_trips_in_aggregate_and_window_exec() -> Result<()> {
        let mut config = SessionConfig::new();
        config.update_extension(SumScaled::register_proto)?;
        let ctx = SessionContext::new_with_config(config);
        assert!(ctx.state().aggregate_functions().get("sum_by_7").is_none());

        // AggregateExec with two SQL names + alias wrapper
        let exprs = vec![
            agg_expr(
                AggregateUDF::new_from_impl(SumScaled::new("sum_by_7", 7))
                    .with_aliases(["sb7"]),
            )?,
            agg_expr(AggregateUDF::new_from_impl(SumScaled::new("sum_by_3", 3)))?,
        ];
        let agg_plan: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
            AggregateMode::Single,
            PhysicalGroupBy::new(vec![], vec![], vec![], false),
            exprs,
            vec![None, None],
            memory_source(vec![1, 2, 3])?,
            int64_schema(),
        )?);

        let node = PhysicalPlanNode::try_from_physical_plan(
            Arc::clone(&agg_plan),
            &DefaultPhysicalExtensionCodec {},
        )?;
        let Some(PhysicalPlanType::Aggregate(agg_node)) = node.physical_plan_type else {
            panic!("expected AggregateExecNode");
        };
        let wire: Vec<_> = agg_node
            .aggr_expr
            .into_iter()
            .map(|e| match e.expr_type {
                Some(ExprType::AggregateExpr(n)) => {
                    (n.aggregate_function, n.fun_definition)
                }
                other => panic!("expected AggregateExpr, got {other:?}"),
            })
            .collect();
        assert_eq!(
            wire,
            vec![
                (
                    Some(AggregateFunction::Extension(ExtensionFunctionNode {
                        name: SumScaled::NAME.to_string(),
                        payload: encode_named_i64("sum_by_7", 7),
                    })),
                    None,
                ),
                (
                    Some(AggregateFunction::Extension(ExtensionFunctionNode {
                        name: SumScaled::NAME.to_string(),
                        payload: encode_named_i64("sum_by_3", 3),
                    })),
                    None,
                ),
            ]
        );

        let bytes = physical_plan_to_bytes(agg_plan)?;
        let decoded = physical_plan_from_bytes(&bytes, &ctx.task_ctx())?;
        assert_eq!(
            run_i64_columns(decoded, &ctx).await?,
            vec![vec![42], vec![18]]
        );

        // PlainAggregateWindowExpr inside WindowAggExec
        let win_expr = Arc::new(PlainAggregateWindowExpr::new(
            agg_expr(AggregateUDF::new_from_impl(SumScaled::new("sum_by_7", 7)))?,
            &[],
            &[],
            Arc::new(WindowFrame::new(None)),
            None,
        ));
        let win_plan: Arc<dyn ExecutionPlan> = Arc::new(WindowAggExec::try_new(
            vec![win_expr],
            memory_source(vec![1, 2, 3])?,
            false,
        )?);
        let bytes = physical_plan_to_bytes(win_plan)?;
        let decoded = physical_plan_from_bytes(&bytes, &ctx.task_ctx())?;
        assert_eq!(
            run_i64_columns(decoded, &ctx).await?,
            vec![vec![1, 2, 3], vec![42, 42, 42]]
        );
        Ok(())
    }
}

mod window {
    use super::*;
    use arrow::array::ArrayRef;
    use arrow::datatypes::FieldRef;
    use datafusion::physical_expr::window::StandardWindowExpr;
    use datafusion::physical_plan::windows::{WindowAggExec, create_udwf_window_expr};
    use datafusion::prelude::SessionConfig;
    use datafusion_execution::proto::{
        FunctionDecodeCtx, FunctionEncodeCtx, UDFState, WindowUdfFromProto,
    };
    use datafusion_expr::function::{PartitionEvaluatorArgs, WindowUDFFieldArgs};
    use datafusion_expr::{
        PartitionEvaluator, Signature, Volatility, WindowFrame, WindowUDF, WindowUDFImpl,
    };
    use datafusion_proto::bytes::{physical_plan_from_bytes, physical_plan_to_bytes};
    use datafusion_proto::physical_plan::{
        AsExecutionPlan, DefaultPhysicalExtensionCodec,
    };
    use datafusion_proto::protobuf::physical_plan_node::PhysicalPlanType;
    use datafusion_proto::protobuf::physical_window_expr_node::WindowFunction;
    use datafusion_proto::protobuf::{ExtensionFunctionNode, PhysicalPlanNode};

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
                signature: Signature::exact(vec![], Volatility::Immutable),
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
        fn field(&self, field_args: WindowUDFFieldArgs) -> Result<FieldRef> {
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
        const NAME: &'static str = "datafusion.tests.RowTimes";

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

    #[tokio::test]
    async fn stateful_udwf_round_trips_in_window_exec() -> Result<()> {
        let schema = int64_schema();
        let udwfs = vec![
            WindowUDF::new_from_impl(RowTimes::new("row_times_7", 7))
                .with_aliases(["rt7"]),
            WindowUDF::new_from_impl(RowTimes::new("row_times_3", 3)),
        ];
        let exprs = udwfs
            .into_iter()
            .map(|udwf| {
                let name = udwf.name().to_string();
                let expr =
                    create_udwf_window_expr(&Arc::new(udwf), &[], &schema, name, false)?;
                Ok(Arc::new(StandardWindowExpr::new(
                    expr,
                    &[],
                    &[],
                    Arc::new(WindowFrame::new(None)),
                )) as _)
            })
            .collect::<Result<Vec<_>>>()?;
        let plan: Arc<dyn ExecutionPlan> = Arc::new(WindowAggExec::try_new(
            exprs,
            memory_source(vec![10, 20, 30])?,
            false,
        )?);

        let node = PhysicalPlanNode::try_from_physical_plan(
            Arc::clone(&plan),
            &DefaultPhysicalExtensionCodec {},
        )?;
        let Some(PhysicalPlanType::Window(window)) = node.physical_plan_type else {
            panic!("expected WindowAggExecNode");
        };
        let wire: Vec<_> = window
            .window_expr
            .into_iter()
            .map(|n| (n.window_function, n.fun_definition))
            .collect();
        assert_eq!(
            wire,
            vec![
                (
                    Some(WindowFunction::ExtensionWindowFunction(
                        ExtensionFunctionNode {
                            name: RowTimes::NAME.to_string(),
                            payload: encode_named_i64("row_times_7", 7),
                        }
                    )),
                    None,
                ),
                (
                    Some(WindowFunction::ExtensionWindowFunction(
                        ExtensionFunctionNode {
                            name: RowTimes::NAME.to_string(),
                            payload: encode_named_i64("row_times_3", 3),
                        }
                    )),
                    None,
                ),
            ]
        );

        let bytes = physical_plan_to_bytes(plan)?;
        let mut config = SessionConfig::new();
        config.update_extension(RowTimes::register_proto)?;
        let ctx = SessionContext::new_with_config(config);
        assert!(ctx.state().window_functions().get("row_times_7").is_none());
        let decoded = physical_plan_from_bytes(&bytes, &ctx.task_ctx())?;
        assert_eq!(
            run_i64_columns(decoded, &ctx).await?,
            vec![vec![10, 20, 30], vec![7, 14, 21], vec![3, 6, 9]]
        );
        Ok(())
    }
}

mod higher_order {
    use super::*;
    use arrow::array::ListArray;
    use arrow::datatypes::FieldRef;
    use datafusion::functions_nested::array_transform::ArrayTransform;
    use datafusion::physical_plan::projection::ProjectionExec;
    use datafusion::prelude::SessionConfig;
    use datafusion_execution::proto::{
        FunctionDecodeCtx, FunctionEncodeCtx, HigherOrderUdfFromProto, UDFState,
    };
    use datafusion_expr::{
        ColumnarValue, HigherOrderFunctionArgs, HigherOrderReturnFieldArgs,
        HigherOrderSignature, HigherOrderUDF, HigherOrderUDFImpl,
        LambdaParametersProgress, ValueOrLambda,
    };
    use datafusion_physical_expr::HigherOrderFunctionExpr;
    use datafusion_proto::bytes::{physical_plan_from_bytes, physical_plan_to_bytes};
    use datafusion_proto::physical_plan::DefaultPhysicalExtensionCodec;
    use datafusion_proto::physical_plan::to_proto::serialize_physical_expr;
    use datafusion_proto::protobuf::ExtensionFunctionNode;
    use datafusion_proto::protobuf::physical_expr_node::ExprType;
    use datafusion_proto::protobuf::physical_higher_order_udf_node::Function;

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct OffsetTransform {
        name: String,
        offset: i64,
        inner: ArrayTransform,
    }

    impl OffsetTransform {
        fn new(name: &str, offset: i64) -> Self {
            Self {
                name: name.to_string(),
                offset,
                inner: ArrayTransform::new(),
            }
        }
    }

    impl HigherOrderUDFImpl for OffsetTransform {
        fn name(&self) -> &str {
            &self.name
        }
        fn signature(&self) -> &HigherOrderSignature {
            self.inner.signature()
        }
        fn coerce_value_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
            self.inner.coerce_value_types(arg_types)
        }
        fn lambda_parameters(
            &self,
            step: usize,
            fields: &[ValueOrLambda<FieldRef, Option<FieldRef>>],
        ) -> Result<LambdaParametersProgress> {
            self.inner.lambda_parameters(step, fields)
        }
        fn return_field_from_args(
            &self,
            args: HigherOrderReturnFieldArgs,
        ) -> Result<FieldRef> {
            self.inner.return_field_from_args(args)
        }
        fn invoke_with_args(
            &self,
            args: HigherOrderFunctionArgs,
        ) -> Result<ColumnarValue> {
            let result = self.inner.invoke_with_args(args)?;
            let ColumnarValue::Array(arr) = result else {
                return Ok(result);
            };
            let list = arr.as_any().downcast_ref::<ListArray>().unwrap();
            let values = list.values().as_any().downcast_ref::<Int64Array>().unwrap();
            let shifted: Int64Array =
                values.iter().map(|v| v.map(|v| v + self.offset)).collect();
            let DataType::List(field) = list.data_type() else {
                unreachable!()
            };
            Ok(ColumnarValue::Array(Arc::new(ListArray::new(
                Arc::clone(field),
                list.offsets().clone(),
                Arc::new(shifted),
                list.nulls().cloned(),
            ))))
        }
        fn try_encode_state(
            &self,
            _ctx: &FunctionEncodeCtx<'_>,
        ) -> Result<Option<UDFState>> {
            Ok(Some(Self::encode_state(encode_named_i64(
                &self.name,
                self.offset,
            ))))
        }
    }

    impl HigherOrderUdfFromProto for OffsetTransform {
        const NAME: &'static str = "datafusion.tests.OffsetTransform";

        fn try_from_proto(
            payload: &[u8],
            _ctx: &FunctionDecodeCtx<'_>,
        ) -> Result<Arc<HigherOrderUDF>> {
            let (name, offset) = decode_named_i64(payload);
            Ok(Arc::new(HigherOrderUDF::new_from_impl(Self::new(
                &name, offset,
            ))))
        }
    }

    #[tokio::test]
    async fn stateful_hof_round_trips() -> Result<()> {
        let plan_ctx = SessionContext::new_with_config(
            SessionConfig::new().set_str("datafusion.sql_parser.dialect", "duckdb"),
        );
        plan_ctx.register_higher_order_function(Arc::new(
            HigherOrderUDF::new_from_impl(OffsetTransform::new("offset_10", 10))
                .with_aliases(["o10"]),
        ));
        plan_ctx.register_higher_order_function(Arc::new(HigherOrderUDF::new_from_impl(
            OffsetTransform::new("offset_100", 100),
        )));
        let plan = plan_ctx
            .sql(
                "SELECT offset_10(a, x -> x * 2) AS y0, offset_100(a, x -> x * 2) AS y1 \
                 FROM (VALUES (make_array(1, 2, 3))) t(a)",
            )
            .await?
            .create_physical_plan()
            .await?;

        let projection = plan
            .as_ref()
            .downcast_ref::<ProjectionExec>()
            .expect("expected ProjectionExec");
        let expr = Arc::clone(&projection.expr()[0].expr);
        assert!(expr.downcast_ref::<HigherOrderFunctionExpr>().is_some());
        let proto = serialize_physical_expr(&expr, &DefaultPhysicalExtensionCodec {})?;
        let Some(ExprType::HigherOrderUdf(node)) = proto.expr_type else {
            panic!("expected PhysicalHigherOrderUdfNode");
        };
        assert_eq!(
            (node.function, node.fun_definition),
            (
                Some(Function::Extension(ExtensionFunctionNode {
                    name: OffsetTransform::NAME.to_string(),
                    payload: encode_named_i64("offset_10", 10),
                })),
                None,
            )
        );

        let bytes = physical_plan_to_bytes(plan)?;
        let mut config = SessionConfig::new();
        config.update_extension(OffsetTransform::register_proto)?;
        let decode_ctx = SessionContext::new_with_config(config);
        let decoded = physical_plan_from_bytes(&bytes, &decode_ctx.task_ctx())?;
        let batches = collect(decoded, decode_ctx.task_ctx()).await?;
        assert_eq!(batches.len(), 1);
        let cols: Vec<Vec<i64>> = batches[0]
            .columns()
            .iter()
            .map(|c| {
                let list = c.as_any().downcast_ref::<ListArray>().unwrap();
                list.value(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect();
        assert_eq!(cols, vec![vec![12, 14, 16], vec![102, 104, 106]]);
        Ok(())
    }
}
