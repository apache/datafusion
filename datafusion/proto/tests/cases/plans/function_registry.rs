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
    use datafusion::execution::TaskContext;
    use datafusion::physical_expr::async_scalar_function::AsyncFuncExpr;
    use datafusion::physical_plan::async_func::AsyncFuncExec;
    use datafusion::physical_plan::expressions::col;
    use datafusion::physical_plan::projection::ProjectionExec;
    use datafusion::prelude::SessionConfig;
    use datafusion_common::{exec_err, internal_err, not_impl_err};
    use datafusion_execution::proto::{
        FunctionDecodeCtx, FunctionEncodeCtx, ScalarUdfFromProto, UDFState,
    };
    use datafusion_expr::async_udf::{AsyncScalarUDF, AsyncScalarUDFImpl};
    use datafusion_expr::{
        ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
        Volatility, create_udf,
    };
    use datafusion_physical_expr::ScalarFunctionExpr;
    use datafusion_physical_expr_common::physical_expr::PhysicalExpr;
    use datafusion_proto::bytes::{
        physical_plan_from_bytes, physical_plan_from_bytes_with_extension_codec,
        physical_plan_to_bytes, physical_plan_to_bytes_with_extension_codec,
    };
    use datafusion_proto::physical_plan::from_proto::parse_physical_expr;
    use datafusion_proto::physical_plan::to_proto::serialize_physical_expr;
    use datafusion_proto::physical_plan::{
        DefaultPhysicalExtensionCodec, PhysicalExtensionCodec,
        PhysicalProtoConverterExtension,
    };
    use datafusion_proto::protobuf::physical_expr_node::ExprType;
    use datafusion_proto::protobuf::{
        ExtensionFunctionNode, physical_scalar_udf_node::Function,
    };

    /// `scale_by(x)` multiplies `x` by `factor`. Supports both synchronous and
    /// async execution by encoding `ctx.is_async()` alongside `factor`.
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

    /// Async-only stateful UDF with a fixed SQL name: always rebuilds wrapped
    /// in `AsyncScalarUDF` without serializing a SQL name.
    #[derive(Debug, PartialEq, Eq, Hash)]
    struct AsyncAddOffset {
        offset: i64,
        signature: Signature,
    }

    impl AsyncAddOffset {
        fn new(offset: i64) -> Self {
            Self {
                offset,
                signature: Signature::exact(vec![DataType::Int64], Volatility::Immutable),
            }
        }
    }

    impl ScalarUDFImpl for AsyncAddOffset {
        fn name(&self) -> &str {
            "add_offset"
        }
        fn signature(&self) -> &Signature {
            &self.signature
        }
        fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
            Ok(DataType::Int64)
        }
        fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
            not_impl_err!("async only")
        }
        fn try_encode_state(
            &self,
            _ctx: &FunctionEncodeCtx<'_>,
        ) -> Result<Option<UDFState>> {
            Ok(Some(Self::encode_state(self.offset.to_le_bytes().to_vec())))
        }
    }

    #[async_trait::async_trait]
    impl AsyncScalarUDFImpl for AsyncAddOffset {
        async fn invoke_async_with_args(
            &self,
            args: ScalarFunctionArgs,
        ) -> Result<ColumnarValue> {
            let ColumnarValue::Array(array) = &args.args[0] else {
                return exec_err!("expected an array");
            };
            let array = array.as_any().downcast_ref::<Int64Array>().unwrap();
            let out: Int64Array =
                array.iter().map(|v| v.map(|v| v + self.offset)).collect();
            Ok(ColumnarValue::Array(Arc::new(out)))
        }
    }

    impl ScalarUdfFromProto for AsyncAddOffset {
        const NAME: &'static str = "datafusion.tests.AsyncAddOffset";

        fn try_from_proto(
            payload: &[u8],
            _ctx: &FunctionDecodeCtx<'_>,
        ) -> Result<Arc<ScalarUDF>> {
            let offset = i64::from_le_bytes(payload.try_into().unwrap());
            Ok(Arc::new(
                AsyncScalarUDF::new(Arc::new(Self::new(offset))).into_scalar_udf(),
            ))
        }
    }

    /// A self-encoded UDF with a zero-byte payload, proving an empty payload
    /// still routes through `ProtoDecoderRegistry` instead of `FunctionRegistry`.
    #[derive(Debug, PartialEq, Eq, Hash)]
    struct EmptyPayloadUdf {
        signature: Signature,
    }

    impl EmptyPayloadUdf {
        fn new() -> Self {
            Self {
                signature: Signature::exact(vec![DataType::Int64], Volatility::Immutable),
            }
        }
    }

    impl ScalarUDFImpl for EmptyPayloadUdf {
        fn name(&self) -> &str {
            "empty_payload"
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
        config.update_extension(AsyncAddOffset::register_proto)?;
        config.update_extension(EmptyPayloadUdf::register_proto)?;
        Ok(SessionContext::new_with_config(config))
    }

    #[tokio::test]
    async fn one_type_two_sql_names_round_trip() -> Result<()> {
        let plan = project(vec![
            ScalarUDF::new_from_impl(ScaleBy::new("scale_by_7", 7)),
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
    async fn aliased_stateful_udf_round_trips() -> Result<()> {
        let udf =
            ScalarUDF::new_from_impl(ScaleBy::new("scale_by_5", 5)).with_aliases(["sb5"]);
        let bytes = physical_plan_to_bytes(project(vec![udf])?)?;
        let ctx = registry_session()?;
        let decoded = physical_plan_from_bytes(&bytes, &ctx.task_ctx())?;
        assert_eq!(run_i64_columns(decoded, &ctx).await?, vec![vec![5, 10, 15]]);
        Ok(())
    }

    #[tokio::test]
    async fn async_only_stateful_udf_round_trips_and_executes() -> Result<()> {
        let udf =
            AsyncScalarUDF::new(Arc::new(AsyncAddOffset::new(10))).into_scalar_udf();
        let bytes = physical_plan_to_bytes(async_plan(udf)?)?;
        let ctx = registry_session()?;
        let decoded = physical_plan_from_bytes(&bytes, &ctx.task_ctx())?;
        assert_eq!(
            run_i64_columns(decoded, &ctx).await?,
            vec![vec![1, 2, 3], vec![11, 12, 13]]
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

    /// A broken decoder that returns a synchronous `ScalarUDF` for a function
    /// encoded inside `AsyncFuncExec` must fail at decode time.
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
        fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
            not_impl_err!("unused")
        }
    }

    impl ScalarUdfFromProto for BrokenAsyncDecoder {
        const NAME: &'static str = AsyncAddOffset::NAME;

        fn try_from_proto(
            _payload: &[u8],
            _ctx: &FunctionDecodeCtx<'_>,
        ) -> Result<Arc<ScalarUDF>> {
            Ok(Arc::new(ScalarUDF::new_from_impl(ScaleBy::new(
                "add_offset",
                1,
            ))))
        }
    }

    #[test]
    fn async_func_exec_rejects_decoder_returning_sync_udf() -> Result<()> {
        let udf =
            AsyncScalarUDF::new(Arc::new(AsyncAddOffset::new(10))).into_scalar_udf();
        let bytes = physical_plan_to_bytes(async_plan(udf)?)?;
        let mut config = SessionConfig::new();
        config.update_extension(BrokenAsyncDecoder::register_proto)?;
        let ctx = SessionContext::new_with_config(config);

        let err = physical_plan_from_bytes(&bytes, &ctx.task_ctx()).unwrap_err();
        assert!(
            err.to_string().contains(
                "AsyncFuncExec expects an AsyncScalarUDF for 'add_offset', \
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
        config.update_extension(AsyncAddOffset::register_proto)?;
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
                "Registered scalar function types: datafusion.tests.AsyncAddOffset"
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

    #[tokio::test]
    async fn stateless_udf_round_trips_by_name() -> Result<()> {
        let udf = create_udf(
            "plus_one",
            vec![DataType::Int64],
            DataType::Int64,
            Volatility::Immutable,
            Arc::new(|args: &[ColumnarValue]| {
                let ColumnarValue::Array(a) = &args[0] else {
                    unreachable!()
                };
                let a = a.as_any().downcast_ref::<Int64Array>().unwrap();
                let out: Int64Array = a.iter().map(|v| v.map(|v| v + 1)).collect();
                Ok(ColumnarValue::Array(Arc::new(out)))
            }),
        );
        let node = serialize_physical_expr(
            &call(udf.clone())?,
            &DefaultPhysicalExtensionCodec {},
        )?;
        let Some(ExprType::ScalarUdf(node)) = node.expr_type else {
            panic!()
        };
        assert_eq!(node.function, Some(Function::Name("plus_one".to_string())));
        assert_eq!(node.fun_definition, None);

        let bytes = physical_plan_to_bytes(project(vec![udf.clone()])?)?;
        let ctx = SessionContext::new();
        ctx.register_udf(udf);
        let decoded = physical_plan_from_bytes(&bytes, &ctx.task_ctx())?;
        assert_eq!(run_i64_columns(decoded, &ctx).await?, vec![vec![2, 3, 4]]);
        Ok(())
    }

    #[derive(Debug)]
    struct NameCodec;
    impl PhysicalExtensionCodec for NameCodec {
        fn try_decode(
            &self,
            _buf: &[u8],
            _inputs: &[Arc<dyn ExecutionPlan>],
            _ctx: &TaskContext,
            _proto_converter: &dyn PhysicalProtoConverterExtension,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            internal_err!("unused")
        }

        fn try_encode(
            &self,
            _node: Arc<dyn ExecutionPlan>,
            _buf: &mut Vec<u8>,
            _proto_converter: &dyn PhysicalProtoConverterExtension,
        ) -> Result<()> {
            internal_err!("unused")
        }

        fn try_encode_udf(&self, node: &ScalarUDF, buf: &mut Vec<u8>) -> Result<()> {
            if node.name() == "codec_scale" {
                buf.extend_from_slice(&11i64.to_le_bytes());
            }
            Ok(())
        }

        fn try_decode_udf(&self, name: &str, buf: &[u8]) -> Result<Arc<ScalarUDF>> {
            let factor = i64::from_le_bytes(buf.try_into().unwrap());
            Ok(Arc::new(ScalarUDF::new_from_impl(CodecScale(
                ScaleBy::new(name, factor),
            ))))
        }
    }

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct CodecScale(ScaleBy);
    impl ScalarUDFImpl for CodecScale {
        fn name(&self) -> &str {
            self.0.name()
        }
        fn signature(&self) -> &Signature {
            self.0.signature()
        }
        fn return_type(&self, t: &[DataType]) -> Result<DataType> {
            self.0.return_type(t)
        }
        fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
            self.0.invoke_with_args(args)
        }
    }

    #[tokio::test]
    async fn codec_written_definition_still_uses_codec() -> Result<()> {
        let udf = ScalarUDF::new_from_impl(CodecScale(ScaleBy::new("codec_scale", 11)));
        let node = serialize_physical_expr(&call(udf.clone())?, &NameCodec)?;
        let Some(ExprType::ScalarUdf(node)) = node.expr_type else {
            panic!()
        };
        assert_eq!(
            node.function,
            Some(Function::Name("codec_scale".to_string()))
        );
        assert_eq!(node.fun_definition, Some(11i64.to_le_bytes().to_vec()));

        let bytes =
            physical_plan_to_bytes_with_extension_codec(project(vec![udf])?, &NameCodec)?;
        let ctx = registry_session()?;
        let decoded = physical_plan_from_bytes_with_extension_codec(
            &bytes,
            &ctx.task_ctx(),
            &NameCodec,
        )?;
        assert_eq!(
            run_i64_columns(decoded, &ctx).await?,
            vec![vec![11, 22, 33]]
        );
        Ok(())
    }
}

mod aggregate {
    use super::*;
    use arrow::array::ArrayRef;
    use datafusion::execution::TaskContext;
    use datafusion::physical_expr::aggregate::{
        AggregateExprBuilder, AggregateFunctionExpr,
    };
    use datafusion::physical_plan::aggregates::{
        AggregateExec, AggregateMode, PhysicalGroupBy,
    };
    use datafusion::physical_plan::expressions::col;
    use datafusion::physical_plan::windows::{PlainAggregateWindowExpr, WindowAggExec};
    use datafusion::prelude::SessionConfig;
    use datafusion_common::{ScalarValue, internal_err, not_impl_err};
    use datafusion_execution::proto::{
        AggregateUdfFromProto, FunctionDecodeCtx, FunctionEncodeCtx, UDFState,
    };
    use datafusion_expr::function::AccumulatorArgs;
    use datafusion_expr::{
        Accumulator, AggregateUDF, AggregateUDFImpl, Signature, Volatility, WindowFrame,
    };
    use datafusion_functions_aggregate::sum::sum_udaf;
    use datafusion_proto::bytes::{
        physical_plan_from_bytes, physical_plan_from_bytes_with_extension_codec,
        physical_plan_to_bytes, physical_plan_to_bytes_with_extension_codec,
    };
    use datafusion_proto::physical_plan::{
        AsExecutionPlan, DefaultPhysicalExtensionCodec, PhysicalExtensionCodec,
        PhysicalProtoConverterExtension,
    };
    use datafusion_proto::protobuf::physical_expr_node::ExprType;
    use datafusion_proto::protobuf::physical_plan_node::PhysicalPlanType;
    use datafusion_proto::protobuf::{PhysicalAggregateExprNode, PhysicalPlanNode};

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

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct OtherAgg(Signature);
    impl AggregateUDFImpl for OtherAgg {
        fn name(&self) -> &str {
            "other_agg"
        }
        fn signature(&self) -> &Signature {
            &self.0
        }
        fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
            Ok(DataType::Int64)
        }
        fn accumulator(&self, _args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
            not_impl_err!("unused")
        }
    }
    impl AggregateUdfFromProto for OtherAgg {
        const NAME: &'static str = "datafusion.tests.OtherAgg";
        fn try_from_proto(
            _payload: &[u8],
            _ctx: &FunctionDecodeCtx<'_>,
        ) -> Result<Arc<AggregateUDF>> {
            internal_err!("unused")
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

    fn aggregate(udafs: Vec<AggregateUDF>) -> Result<Arc<dyn ExecutionPlan>> {
        let exprs = udafs
            .into_iter()
            .map(agg_expr)
            .collect::<Result<Vec<_>>>()?;
        let filters = vec![None; exprs.len()];
        Ok(Arc::new(AggregateExec::try_new(
            AggregateMode::Single,
            PhysicalGroupBy::new(vec![], vec![], vec![], false),
            exprs,
            filters,
            memory_source(vec![1, 2, 3])?,
            int64_schema(),
        )?))
    }

    fn window(udaf: AggregateUDF) -> Result<Arc<dyn ExecutionPlan>> {
        let expr = Arc::new(PlainAggregateWindowExpr::new(
            agg_expr(udaf)?,
            &[],
            &[],
            Arc::new(WindowFrame::new(None)),
            None,
        ));
        Ok(Arc::new(WindowAggExec::try_new(
            vec![expr],
            memory_source(vec![1, 2, 3])?,
            false,
        )?))
    }

    fn registry_session() -> Result<SessionContext> {
        let mut config = SessionConfig::new();
        config.update_extension(SumScaled::register_proto)?;
        config.update_extension(OtherAgg::register_proto)?;
        Ok(SessionContext::new_with_config(config))
    }

    fn aggregate_nodes(
        plan: Arc<dyn ExecutionPlan>,
        codec: &dyn PhysicalExtensionCodec,
    ) -> Result<Vec<PhysicalAggregateExprNode>> {
        let node = PhysicalPlanNode::try_from_physical_plan(plan, codec)?;
        let Some(PhysicalPlanType::Aggregate(agg)) = node.physical_plan_type else {
            panic!("expected AggregateExecNode");
        };
        Ok(agg
            .aggr_expr
            .into_iter()
            .map(|e| match e.expr_type {
                Some(ExprType::AggregateExpr(node)) => node,
                other => panic!("expected an aggregate expr, got {other:?}"),
            })
            .collect())
    }

    #[tokio::test]
    async fn one_type_two_sql_names_round_trip_in_aggregate_exec() -> Result<()> {
        let plan = aggregate(vec![
            AggregateUDF::new_from_impl(SumScaled::new("sum_by_7", 7)),
            AggregateUDF::new_from_impl(SumScaled::new("sum_by_3", 3)),
        ])?;
        use datafusion_proto::protobuf::ExtensionFunctionNode;
        use datafusion_proto::protobuf::physical_aggregate_expr_node::AggregateFunction;

        let nodes =
            aggregate_nodes(Arc::clone(&plan), &DefaultPhysicalExtensionCodec {})?;
        assert_eq!(
            nodes
                .iter()
                .map(|n| (n.aggregate_function.clone(), n.fun_definition.clone()))
                .collect::<Vec<_>>(),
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

        let bytes = physical_plan_to_bytes(plan)?;
        let ctx = registry_session()?;
        assert!(ctx.state().aggregate_functions().get("sum_by_7").is_none());
        let decoded = physical_plan_from_bytes(&bytes, &ctx.task_ctx())?;
        assert_eq!(
            run_i64_columns(decoded, &ctx).await?,
            vec![vec![42], vec![18]]
        );
        Ok(())
    }

    #[tokio::test]
    async fn stateful_udaf_round_trips_in_window_exec() -> Result<()> {
        let plan = window(AggregateUDF::new_from_impl(SumScaled::new("sum_by_7", 7)))?;
        let bytes = physical_plan_to_bytes(plan)?;
        let ctx = registry_session()?;
        let decoded = physical_plan_from_bytes(&bytes, &ctx.task_ctx())?;
        assert_eq!(
            run_i64_columns(decoded, &ctx).await?,
            vec![vec![1, 2, 3], vec![42, 42, 42]]
        );
        Ok(())
    }

    #[tokio::test]
    async fn aliased_stateful_udaf_round_trips() -> Result<()> {
        let udaf = AggregateUDF::new_from_impl(SumScaled::new("sum_by_5", 5))
            .with_aliases(["sb5"]);
        let bytes = physical_plan_to_bytes(aggregate(vec![udaf])?)?;
        let ctx = registry_session()?;
        let decoded = physical_plan_from_bytes(&bytes, &ctx.task_ctx())?;
        assert_eq!(run_i64_columns(decoded, &ctx).await?, vec![vec![30]]);
        Ok(())
    }

    #[test]
    fn unregistered_type_name_errors() -> Result<()> {
        let plan = aggregate(vec![AggregateUDF::new_from_impl(SumScaled::new(
            "sum_by_7", 7,
        ))])?;
        let bytes = physical_plan_to_bytes(plan)?;
        let mut config = SessionConfig::new();
        config.update_extension(OtherAgg::register_proto)?;
        let ctx = SessionContext::new_with_config(config);
        let err = physical_plan_from_bytes(&bytes, &ctx.task_ctx()).unwrap_err();
        assert!(
            err.to_string().contains(
                "No decoder is registered for the aggregate function type \
                 'datafusion.tests.SumScaled'. Register it with \
                 `AggregateUdfFromProto::register_proto`"
            ),
            "{err}"
        );
        assert!(
            err.to_string().contains(
                "Registered aggregate function types: datafusion.tests.OtherAgg"
            ),
            "{err}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn stateless_udaf_round_trips_by_name() -> Result<()> {
        let sum = Arc::unwrap_or_clone(sum_udaf());
        let plan = aggregate(vec![sum])?;
        use datafusion_proto::protobuf::physical_aggregate_expr_node::AggregateFunction;

        let nodes =
            aggregate_nodes(Arc::clone(&plan), &DefaultPhysicalExtensionCodec {})?;
        assert_eq!(
            (
                nodes[0].aggregate_function.clone(),
                nodes[0].fun_definition.clone(),
            ),
            (
                Some(AggregateFunction::UserDefinedAggrFunction(
                    "sum".to_string()
                )),
                None,
            )
        );

        let bytes = physical_plan_to_bytes(plan)?;
        let ctx = SessionContext::new();
        let decoded = physical_plan_from_bytes(&bytes, &ctx.task_ctx())?;
        assert_eq!(run_i64_columns(decoded, &ctx).await?, vec![vec![6]]);
        Ok(())
    }

    #[derive(Debug)]
    struct FactorCodec;
    impl PhysicalExtensionCodec for FactorCodec {
        fn try_decode(
            &self,
            _buf: &[u8],
            _inputs: &[Arc<dyn ExecutionPlan>],
            _ctx: &TaskContext,
            _proto_converter: &dyn PhysicalProtoConverterExtension,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            internal_err!("unused")
        }
        fn try_encode(
            &self,
            _node: Arc<dyn ExecutionPlan>,
            _buf: &mut Vec<u8>,
            _proto_converter: &dyn PhysicalProtoConverterExtension,
        ) -> Result<()> {
            internal_err!("unused")
        }
        fn try_encode_udaf(&self, node: &AggregateUDF, buf: &mut Vec<u8>) -> Result<()> {
            if node.name() == "codec_sum" {
                buf.extend_from_slice(&11i64.to_le_bytes());
            }
            Ok(())
        }
        fn try_decode_udaf(&self, name: &str, buf: &[u8]) -> Result<Arc<AggregateUDF>> {
            let factor = i64::from_le_bytes(buf.try_into().unwrap());
            Ok(Arc::new(AggregateUDF::new_from_impl(CodecSum(
                SumScaled::new(name, factor),
            ))))
        }
    }

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct CodecSum(SumScaled);
    impl AggregateUDFImpl for CodecSum {
        fn name(&self) -> &str {
            self.0.name()
        }
        fn signature(&self) -> &Signature {
            self.0.signature()
        }
        fn return_type(&self, t: &[DataType]) -> Result<DataType> {
            self.0.return_type(t)
        }
        fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
            self.0.accumulator(args)
        }
    }

    #[tokio::test]
    async fn codec_written_definition_still_uses_codec() -> Result<()> {
        let udaf = AggregateUDF::new_from_impl(CodecSum(SumScaled::new("codec_sum", 11)));
        let plan = aggregate(vec![udaf])?;
        use datafusion_proto::protobuf::physical_aggregate_expr_node::AggregateFunction;

        let nodes = aggregate_nodes(Arc::clone(&plan), &FactorCodec)?;
        assert_eq!(
            (
                nodes[0].aggregate_function.clone(),
                nodes[0].fun_definition.clone(),
            ),
            (
                Some(AggregateFunction::UserDefinedAggrFunction(
                    "codec_sum".to_string()
                )),
                Some(11i64.to_le_bytes().to_vec()),
            )
        );

        let bytes = physical_plan_to_bytes_with_extension_codec(plan, &FactorCodec)?;
        let ctx = registry_session()?;
        let decoded = physical_plan_from_bytes_with_extension_codec(
            &bytes,
            &ctx.task_ctx(),
            &FactorCodec,
        )?;
        assert_eq!(run_i64_columns(decoded, &ctx).await?, vec![vec![66]]);
        Ok(())
    }
}

mod window {
    use super::*;
    use arrow::array::ArrayRef;
    use arrow::datatypes::FieldRef;
    use datafusion::execution::TaskContext;
    use datafusion::functions_window::row_number::row_number_udwf;
    use datafusion::physical_expr::window::StandardWindowExpr;
    use datafusion::physical_plan::windows::{WindowAggExec, create_udwf_window_expr};
    use datafusion::prelude::SessionConfig;
    use datafusion_common::{internal_err, not_impl_err};
    use datafusion_execution::proto::{
        FunctionDecodeCtx, FunctionEncodeCtx, UDFState, WindowUdfFromProto,
    };
    use datafusion_expr::function::{PartitionEvaluatorArgs, WindowUDFFieldArgs};
    use datafusion_expr::{
        PartitionEvaluator, Signature, Volatility, WindowFrame, WindowUDF, WindowUDFImpl,
    };
    use datafusion_proto::bytes::{
        physical_plan_from_bytes, physical_plan_from_bytes_with_extension_codec,
        physical_plan_to_bytes, physical_plan_to_bytes_with_extension_codec,
    };
    use datafusion_proto::physical_plan::{
        AsExecutionPlan, DefaultPhysicalExtensionCodec, PhysicalExtensionCodec,
        PhysicalProtoConverterExtension,
    };
    use datafusion_proto::protobuf::physical_plan_node::PhysicalPlanType;
    use datafusion_proto::protobuf::{PhysicalPlanNode, PhysicalWindowExprNode};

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

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct OtherWindow(Signature);
    impl WindowUDFImpl for OtherWindow {
        fn name(&self) -> &str {
            "other_window"
        }
        fn signature(&self) -> &Signature {
            &self.0
        }
        fn partition_evaluator(
            &self,
            _args: PartitionEvaluatorArgs,
        ) -> Result<Box<dyn PartitionEvaluator>> {
            not_impl_err!("unused")
        }
        fn field(&self, field_args: WindowUDFFieldArgs) -> Result<FieldRef> {
            Ok(Arc::new(Field::new(
                field_args.name(),
                DataType::Int64,
                false,
            )))
        }
    }
    impl WindowUdfFromProto for OtherWindow {
        const NAME: &'static str = "datafusion.tests.OtherWindow";
        fn try_from_proto(
            _payload: &[u8],
            _ctx: &FunctionDecodeCtx<'_>,
        ) -> Result<Arc<WindowUDF>> {
            internal_err!("unused")
        }
    }

    fn window(udwfs: Vec<WindowUDF>) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = int64_schema();
        let source = memory_source(vec![10, 20, 30])?;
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
        Ok(Arc::new(WindowAggExec::try_new(exprs, source, false)?))
    }

    fn registry_session() -> Result<SessionContext> {
        let mut config = SessionConfig::new();
        config.update_extension(RowTimes::register_proto)?;
        config.update_extension(OtherWindow::register_proto)?;
        Ok(SessionContext::new_with_config(config))
    }

    fn window_nodes(
        plan: Arc<dyn ExecutionPlan>,
        codec: &dyn PhysicalExtensionCodec,
    ) -> Result<Vec<PhysicalWindowExprNode>> {
        let node = PhysicalPlanNode::try_from_physical_plan(plan, codec)?;
        let Some(PhysicalPlanType::Window(window)) = node.physical_plan_type else {
            panic!("expected WindowAggExecNode");
        };
        Ok(window.window_expr)
    }

    #[tokio::test]
    async fn one_type_two_sql_names_round_trip_in_window_exec() -> Result<()> {
        let plan = window(vec![
            WindowUDF::new_from_impl(RowTimes::new("row_times_7", 7)),
            WindowUDF::new_from_impl(RowTimes::new("row_times_3", 3)),
        ])?;
        use datafusion_proto::protobuf::ExtensionFunctionNode;
        use datafusion_proto::protobuf::physical_window_expr_node::WindowFunction;

        let nodes = window_nodes(Arc::clone(&plan), &DefaultPhysicalExtensionCodec {})?;
        assert_eq!(
            nodes
                .iter()
                .map(|n| (n.window_function.clone(), n.fun_definition.clone()))
                .collect::<Vec<_>>(),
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
        let ctx = registry_session()?;
        assert!(ctx.state().window_functions().get("row_times_7").is_none());
        let decoded = physical_plan_from_bytes(&bytes, &ctx.task_ctx())?;
        assert_eq!(
            run_i64_columns(decoded, &ctx).await?,
            vec![vec![10, 20, 30], vec![7, 14, 21], vec![3, 6, 9]]
        );
        Ok(())
    }

    #[tokio::test]
    async fn aliased_stateful_udwf_round_trips() -> Result<()> {
        let udwf = WindowUDF::new_from_impl(RowTimes::new("row_times_5", 5))
            .with_aliases(["rt5"]);
        let bytes = physical_plan_to_bytes(window(vec![udwf])?)?;
        let ctx = registry_session()?;
        let decoded = physical_plan_from_bytes(&bytes, &ctx.task_ctx())?;
        assert_eq!(
            run_i64_columns(decoded, &ctx).await?,
            vec![vec![10, 20, 30], vec![5, 10, 15]]
        );
        Ok(())
    }

    #[test]
    fn unregistered_type_name_errors() -> Result<()> {
        let plan = window(vec![WindowUDF::new_from_impl(RowTimes::new(
            "row_times_7",
            7,
        ))])?;
        let bytes = physical_plan_to_bytes(plan)?;
        let mut config = SessionConfig::new();
        config.update_extension(OtherWindow::register_proto)?;
        let ctx = SessionContext::new_with_config(config);
        let err = physical_plan_from_bytes(&bytes, &ctx.task_ctx()).unwrap_err();
        assert!(
            err.to_string().contains(
                "No decoder is registered for the window function type \
                 'datafusion.tests.RowTimes'. Register it with \
                 `WindowUdfFromProto::register_proto`"
            ),
            "{err}"
        );
        assert!(
            err.to_string().contains(
                "Registered window function types: datafusion.tests.OtherWindow"
            ),
            "{err}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn stateless_udwf_round_trips_by_name() -> Result<()> {
        let row_number = Arc::unwrap_or_clone(row_number_udwf());
        let plan = window(vec![row_number])?;
        use datafusion_proto::protobuf::physical_window_expr_node::WindowFunction;

        let nodes = window_nodes(Arc::clone(&plan), &DefaultPhysicalExtensionCodec {})?;
        assert_eq!(
            (
                nodes[0].window_function.clone(),
                nodes[0].fun_definition.clone(),
            ),
            (
                Some(WindowFunction::UserDefinedWindowFunction(
                    "row_number".to_string()
                )),
                None,
            )
        );

        let bytes = physical_plan_to_bytes(plan)?;
        let ctx = SessionContext::new();
        let decoded = physical_plan_from_bytes(&bytes, &ctx.task_ctx())?;
        let batches = collect(decoded, ctx.task_ctx()).await?;
        let row_number = batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<arrow::array::UInt64Array>()
            .unwrap();
        assert_eq!(row_number.values().to_vec(), vec![1, 2, 3]);
        Ok(())
    }

    #[derive(Debug)]
    struct FactorCodec;
    impl PhysicalExtensionCodec for FactorCodec {
        fn try_decode(
            &self,
            _buf: &[u8],
            _inputs: &[Arc<dyn ExecutionPlan>],
            _ctx: &TaskContext,
            _proto_converter: &dyn PhysicalProtoConverterExtension,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            internal_err!("unused")
        }
        fn try_encode(
            &self,
            _node: Arc<dyn ExecutionPlan>,
            _buf: &mut Vec<u8>,
            _proto_converter: &dyn PhysicalProtoConverterExtension,
        ) -> Result<()> {
            internal_err!("unused")
        }
        fn try_encode_udwf(&self, node: &WindowUDF, buf: &mut Vec<u8>) -> Result<()> {
            if node.name() == "codec_rows" {
                buf.extend_from_slice(&11i64.to_le_bytes());
            }
            Ok(())
        }
        fn try_decode_udwf(&self, name: &str, buf: &[u8]) -> Result<Arc<WindowUDF>> {
            let factor = i64::from_le_bytes(buf.try_into().unwrap());
            Ok(Arc::new(WindowUDF::new_from_impl(CodecRows(
                RowTimes::new(name, factor),
            ))))
        }
    }

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct CodecRows(RowTimes);
    impl WindowUDFImpl for CodecRows {
        fn name(&self) -> &str {
            self.0.name()
        }
        fn signature(&self) -> &Signature {
            self.0.signature()
        }
        fn partition_evaluator(
            &self,
            args: PartitionEvaluatorArgs,
        ) -> Result<Box<dyn PartitionEvaluator>> {
            self.0.partition_evaluator(args)
        }
        fn field(&self, field_args: WindowUDFFieldArgs) -> Result<FieldRef> {
            self.0.field(field_args)
        }
    }

    #[tokio::test]
    async fn codec_written_definition_still_uses_codec() -> Result<()> {
        let udwf = WindowUDF::new_from_impl(CodecRows(RowTimes::new("codec_rows", 11)));
        let plan = window(vec![udwf])?;
        use datafusion_proto::protobuf::physical_window_expr_node::WindowFunction;

        let nodes = window_nodes(Arc::clone(&plan), &FactorCodec)?;
        assert_eq!(
            (
                nodes[0].window_function.clone(),
                nodes[0].fun_definition.clone(),
            ),
            (
                Some(WindowFunction::UserDefinedWindowFunction(
                    "codec_rows".to_string()
                )),
                Some(11i64.to_le_bytes().to_vec()),
            )
        );

        let bytes = physical_plan_to_bytes_with_extension_codec(plan, &FactorCodec)?;
        let ctx = registry_session()?;
        let decoded = physical_plan_from_bytes_with_extension_codec(
            &bytes,
            &ctx.task_ctx(),
            &FactorCodec,
        )?;
        assert_eq!(
            run_i64_columns(decoded, &ctx).await?,
            vec![vec![10, 20, 30], vec![11, 22, 33]]
        );
        Ok(())
    }
}

mod higher_order {
    use super::*;
    use arrow::array::ListArray;
    use arrow::datatypes::FieldRef;
    use datafusion::execution::TaskContext;
    use datafusion::functions_nested::array_transform::ArrayTransform;
    use datafusion::physical_plan::projection::ProjectionExec;
    use datafusion::prelude::SessionConfig;
    use datafusion_common::{internal_err, not_impl_err};
    use datafusion_execution::proto::{
        FunctionDecodeCtx, FunctionEncodeCtx, HigherOrderUdfFromProto, UDFState,
    };
    use datafusion_expr::{
        ColumnarValue, HigherOrderFunctionArgs, HigherOrderReturnFieldArgs,
        HigherOrderSignature, HigherOrderUDF, HigherOrderUDFImpl,
        LambdaParametersProgress, ValueOrLambda,
    };
    use datafusion_physical_expr::HigherOrderFunctionExpr;
    use datafusion_proto::bytes::{
        physical_plan_from_bytes, physical_plan_from_bytes_with_extension_codec,
        physical_plan_to_bytes, physical_plan_to_bytes_with_extension_codec,
    };
    use datafusion_proto::physical_plan::to_proto::serialize_physical_expr;
    use datafusion_proto::physical_plan::{
        DefaultPhysicalExtensionCodec, PhysicalExtensionCodec,
        PhysicalProtoConverterExtension,
    };
    use datafusion_proto::protobuf::PhysicalHigherOrderUdfNode;
    use datafusion_proto::protobuf::physical_expr_node::ExprType;

    /// Runs `array_transform` and adds `offset` to every Int64 element so the
    /// instance state directly determines the query output.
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
            let rebuilt = ListArray::new(
                Arc::clone(field),
                list.offsets().clone(),
                Arc::new(shifted),
                list.nulls().cloned(),
            );
            Ok(ColumnarValue::Array(Arc::new(rebuilt)))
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

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct OtherHof(HigherOrderSignature);
    impl HigherOrderUDFImpl for OtherHof {
        fn name(&self) -> &str {
            "other_hof"
        }
        fn signature(&self) -> &HigherOrderSignature {
            &self.0
        }
        fn coerce_value_types(&self, _arg_types: &[DataType]) -> Result<Vec<DataType>> {
            not_impl_err!("unused")
        }
        fn lambda_parameters(
            &self,
            _step: usize,
            _fields: &[ValueOrLambda<FieldRef, Option<FieldRef>>],
        ) -> Result<LambdaParametersProgress> {
            not_impl_err!("unused")
        }
        fn return_field_from_args(
            &self,
            _args: HigherOrderReturnFieldArgs,
        ) -> Result<FieldRef> {
            not_impl_err!("unused")
        }
        fn invoke_with_args(
            &self,
            _args: HigherOrderFunctionArgs,
        ) -> Result<ColumnarValue> {
            not_impl_err!("unused")
        }
    }
    impl HigherOrderUdfFromProto for OtherHof {
        const NAME: &'static str = "datafusion.tests.OtherHof";
        fn try_from_proto(
            _payload: &[u8],
            _ctx: &FunctionDecodeCtx<'_>,
        ) -> Result<Arc<HigherOrderUDF>> {
            internal_err!("unused")
        }
    }

    async fn plan_hofs(hofs: Vec<HigherOrderUDF>) -> Result<Arc<dyn ExecutionPlan>> {
        let ctx = SessionContext::new_with_config(
            SessionConfig::new().set_str("datafusion.sql_parser.dialect", "duckdb"),
        );
        let mut select_list = Vec::with_capacity(hofs.len());
        for (i, hof) in hofs.into_iter().enumerate() {
            let name = hof.name().to_string();
            ctx.register_higher_order_function(Arc::new(hof));
            select_list.push(format!("{name}(a, x -> x * 2) AS y{i}"));
        }
        ctx.sql(&format!(
            "SELECT {} FROM (VALUES (make_array(1, 2, 3))) t(a)",
            select_list.join(", ")
        ))
        .await?
        .create_physical_plan()
        .await
    }

    fn hof_node(
        plan: &Arc<dyn ExecutionPlan>,
        codec: &dyn PhysicalExtensionCodec,
    ) -> Result<PhysicalHigherOrderUdfNode> {
        let projection = plan
            .as_ref()
            .downcast_ref::<ProjectionExec>()
            .expect("expected ProjectionExec");
        let expr = Arc::clone(&projection.expr()[0].expr);
        assert!(expr.downcast_ref::<HigherOrderFunctionExpr>().is_some());
        let node = serialize_physical_expr(&expr, codec)?;
        let Some(ExprType::HigherOrderUdf(node)) = node.expr_type else {
            panic!("expected PhysicalHigherOrderUdfNode");
        };
        Ok(node)
    }

    fn registry_session() -> Result<SessionContext> {
        let mut config = SessionConfig::new();
        config.update_extension(OffsetTransform::register_proto)?;
        config.update_extension(OtherHof::register_proto)?;
        Ok(SessionContext::new_with_config(config))
    }

    async fn run_list_columns(
        plan: Arc<dyn ExecutionPlan>,
        ctx: &SessionContext,
    ) -> Result<Vec<Vec<i64>>> {
        let batches = collect(plan, ctx.task_ctx()).await?;
        assert_eq!(batches.len(), 1);
        Ok(batches[0]
            .columns()
            .iter()
            .map(|c| {
                let list = c.as_any().downcast_ref::<ListArray>().unwrap();
                assert_eq!(list.len(), 1);
                let values = list.value(0);
                values
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect())
    }

    #[tokio::test]
    async fn one_type_two_sql_names_round_trip() -> Result<()> {
        let plan = plan_hofs(vec![
            HigherOrderUDF::new_from_impl(OffsetTransform::new("offset_10", 10)),
            HigherOrderUDF::new_from_impl(OffsetTransform::new("offset_100", 100)),
        ])
        .await?;
        use datafusion_proto::protobuf::ExtensionFunctionNode;
        use datafusion_proto::protobuf::physical_higher_order_udf_node::Function;

        let node = hof_node(&plan, &DefaultPhysicalExtensionCodec {})?;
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
        let ctx = registry_session()?;
        let decoded = physical_plan_from_bytes(&bytes, &ctx.task_ctx())?;
        assert_eq!(
            run_list_columns(decoded, &ctx).await?,
            vec![vec![12, 14, 16], vec![102, 104, 106]]
        );
        Ok(())
    }

    #[tokio::test]
    async fn aliased_stateful_hof_round_trips() -> Result<()> {
        let hof = HigherOrderUDF::new_from_impl(OffsetTransform::new("offset_5", 5))
            .with_aliases(["o5"]);
        let bytes = physical_plan_to_bytes(plan_hofs(vec![hof]).await?)?;
        let ctx = registry_session()?;
        let decoded = physical_plan_from_bytes(&bytes, &ctx.task_ctx())?;
        assert_eq!(run_list_columns(decoded, &ctx).await?, vec![vec![7, 9, 11]]);
        Ok(())
    }

    #[tokio::test]
    async fn unregistered_type_name_errors() -> Result<()> {
        let plan = plan_hofs(vec![HigherOrderUDF::new_from_impl(OffsetTransform::new(
            "offset_10",
            10,
        ))])
        .await?;
        let bytes = physical_plan_to_bytes(plan)?;
        let mut config = SessionConfig::new();
        config.update_extension(OtherHof::register_proto)?;
        let ctx = SessionContext::new_with_config(config);
        let err = physical_plan_from_bytes(&bytes, &ctx.task_ctx()).unwrap_err();
        assert!(
            err.to_string().contains(
                "No decoder is registered for the higher-order function type \
                 'datafusion.tests.OffsetTransform'. Register it \
                 with `HigherOrderUdfFromProto::register_proto`"
            ),
            "{err}"
        );
        assert!(
            err.to_string().contains(
                "Registered higher-order function types: datafusion.tests.OtherHof"
            ),
            "{err}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn stateless_hof_round_trips_by_name() -> Result<()> {
        let plan =
            plan_hofs(vec![HigherOrderUDF::new_from_impl(ArrayTransform::new())]).await?;
        use datafusion_proto::protobuf::physical_higher_order_udf_node::Function;

        let node = hof_node(&plan, &DefaultPhysicalExtensionCodec {})?;
        assert_eq!(
            (node.function, node.fun_definition),
            (Some(Function::Name("array_transform".to_string())), None,)
        );

        let bytes = physical_plan_to_bytes(plan)?;
        let ctx = SessionContext::new();
        let decoded = physical_plan_from_bytes(&bytes, &ctx.task_ctx())?;
        assert_eq!(run_list_columns(decoded, &ctx).await?, vec![vec![2, 4, 6]]);
        Ok(())
    }

    #[derive(Debug)]
    struct OffsetCodec;
    impl PhysicalExtensionCodec for OffsetCodec {
        fn try_decode(
            &self,
            _buf: &[u8],
            _inputs: &[Arc<dyn ExecutionPlan>],
            _ctx: &TaskContext,
            _proto_converter: &dyn PhysicalProtoConverterExtension,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            internal_err!("unused")
        }
        fn try_encode(
            &self,
            _node: Arc<dyn ExecutionPlan>,
            _buf: &mut Vec<u8>,
            _proto_converter: &dyn PhysicalProtoConverterExtension,
        ) -> Result<()> {
            internal_err!("unused")
        }
        fn try_encode_higher_order_function(
            &self,
            node: &HigherOrderUDF,
            buf: &mut Vec<u8>,
        ) -> Result<()> {
            if node.name() == "codec_offset" {
                buf.extend_from_slice(&11i64.to_le_bytes());
            }
            Ok(())
        }
        fn try_decode_higher_order_function(
            &self,
            name: &str,
            buf: &[u8],
        ) -> Result<Arc<HigherOrderUDF>> {
            let offset = i64::from_le_bytes(buf.try_into().unwrap());
            Ok(Arc::new(HigherOrderUDF::new_from_impl(CodecOffset(
                OffsetTransform::new(name, offset),
            ))))
        }
    }

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct CodecOffset(OffsetTransform);
    impl HigherOrderUDFImpl for CodecOffset {
        fn name(&self) -> &str {
            self.0.name()
        }
        fn signature(&self) -> &HigherOrderSignature {
            self.0.signature()
        }
        fn coerce_value_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
            self.0.coerce_value_types(arg_types)
        }
        fn lambda_parameters(
            &self,
            step: usize,
            fields: &[ValueOrLambda<FieldRef, Option<FieldRef>>],
        ) -> Result<LambdaParametersProgress> {
            self.0.lambda_parameters(step, fields)
        }
        fn return_field_from_args(
            &self,
            args: HigherOrderReturnFieldArgs,
        ) -> Result<FieldRef> {
            self.0.return_field_from_args(args)
        }
        fn invoke_with_args(
            &self,
            args: HigherOrderFunctionArgs,
        ) -> Result<ColumnarValue> {
            self.0.invoke_with_args(args)
        }
    }

    #[tokio::test]
    async fn codec_written_definition_still_uses_codec() -> Result<()> {
        let plan = plan_hofs(vec![HigherOrderUDF::new_from_impl(CodecOffset(
            OffsetTransform::new("codec_offset", 11),
        ))])
        .await?;
        use datafusion_proto::protobuf::physical_higher_order_udf_node::Function;

        let node = hof_node(&plan, &OffsetCodec)?;
        assert_eq!(
            (node.function, node.fun_definition),
            (
                Some(Function::Name("codec_offset".to_string())),
                Some(11i64.to_le_bytes().to_vec()),
            )
        );

        let bytes = physical_plan_to_bytes_with_extension_codec(plan, &OffsetCodec)?;
        let ctx = registry_session()?;
        let decoded = physical_plan_from_bytes_with_extension_codec(
            &bytes,
            &ctx.task_ctx(),
            &OffsetCodec,
        )?;
        assert_eq!(
            run_list_columns(decoded, &ctx).await?,
            vec![vec![13, 15, 17]]
        );
        Ok(())
    }
}
