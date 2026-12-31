// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Stateful scalar, aggregate, window, and higher-order functions in logical
//! plans decoded through `ProtoDecoderRegistry` instead of
//! `LogicalExtensionCodec`.

use std::any::Any;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, Int64Array, ListArray};
use arrow::datatypes::{DataType, Field, FieldRef, SchemaRef};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_catalog::TableProvider;
use datafusion_common::{
    Result, ScalarValue, TableReference, exec_err, internal_datafusion_err, not_impl_err,
    plan_err,
};
use datafusion_execution::TaskContext;
use datafusion_execution::proto::{
    AggregateUdfFromProto, FunctionDecodeCtx, FunctionEncodeCtx, HigherOrderUdfFromProto,
    ScalarUdfFromProto, UDFState, WindowUdfFromProto,
};
use datafusion_expr::async_udf::{AsyncScalarUDF, AsyncScalarUDFImpl};
use datafusion_expr::expr::{WindowFunction, WindowFunctionDefinition};
use datafusion_expr::function::{
    AccumulatorArgs, PartitionEvaluatorArgs, WindowUDFFieldArgs,
};
use datafusion_expr::logical_plan::Extension;
use datafusion_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, ColumnarValue, Expr, ExprFunctionExt,
    HigherOrderFunctionArgs, HigherOrderReturnFieldArgs, HigherOrderSignature,
    HigherOrderUDF, HigherOrderUDFImpl, LambdaParametersProgress, LogicalPlan,
    LogicalPlanBuilder, PartitionEvaluator, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl,
    Signature, ValueOrLambda, Volatility, WindowFrame, WindowUDF, WindowUDFImpl, col,
    lit,
};
use datafusion_proto::bytes::{
    Serializeable, logical_plan_from_bytes, logical_plan_from_bytes_with_extension_codec,
    logical_plan_to_bytes, logical_plan_to_bytes_with_extension_codec,
};
use datafusion_proto::logical_plan::from_proto::parse_expr;
use datafusion_proto::logical_plan::to_proto::serialize_expr;
use datafusion_proto::logical_plan::{
    DefaultLogicalExtensionCodec, LogicalExtensionCodec,
};
use datafusion_proto::protobuf::logical_expr_node::ExprType;
use datafusion_proto::protobuf::{
    ExtensionFunctionNode, aggregate_udf_expr_node, higher_order_udf_expr_node,
    scalar_udf_expr_node, window_expr_node,
};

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

fn values_plan(values: &[i64]) -> Result<LogicalPlan> {
    let rows = values.iter().map(|v| vec![lit(*v)]).collect();
    LogicalPlanBuilder::values(rows)?
        .project(vec![col("column1").alias("x")])?
        .build()
}

async fn run_i64_columns(
    plan: LogicalPlan,
    ctx: &SessionContext,
) -> Result<Vec<Vec<i64>>> {
    let df = ctx.execute_logical_plan(plan).await?;
    let batches = df.collect().await?;
    let mut cols: Vec<Vec<i64>> = Vec::new();
    for batch in batches {
        if cols.is_empty() {
            cols.resize_with(batch.num_columns(), Vec::new);
        }
        for (idx, column) in batch.columns().iter().enumerate() {
            let arr = column.as_any().downcast_ref::<Int64Array>().unwrap();
            cols[idx].extend_from_slice(arr.values());
        }
    }
    Ok(cols)
}

mod scalar {
    use super::*;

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
        const NAME: &'static str = "datafusion.tests.logical.ScaleBy";

        fn try_from_proto(
            payload: &[u8],
            _ctx: &FunctionDecodeCtx<'_>,
        ) -> Result<Arc<ScalarUDF>> {
            let (&is_async, rest) = payload
                .split_first()
                .ok_or_else(|| internal_datafusion_err!("empty"))?;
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
        const NAME: &'static str = "datafusion.tests.logical.EmptyPayloadUdf";

        fn try_from_proto(
            payload: &[u8],
            _ctx: &FunctionDecodeCtx<'_>,
        ) -> Result<Arc<ScalarUDF>> {
            assert!(payload.is_empty());
            Ok(Arc::new(ScalarUDF::new_from_impl(Self::new())))
        }
    }

    /// Stateless scalar UDF resolved by SQL name from `FunctionRegistry`.
    #[derive(Debug, PartialEq, Eq, Hash)]
    struct StatelessAddTen(Signature);

    impl StatelessAddTen {
        fn new() -> Self {
            Self(Signature::exact(
                vec![DataType::Int64],
                Volatility::Immutable,
            ))
        }
    }

    impl ScalarUDFImpl for StatelessAddTen {
        fn name(&self) -> &str {
            "stateless_add_ten"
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
            let out: Int64Array = array.iter().map(|v| v.map(|v| v + 10)).collect();
            Ok(ColumnarValue::Array(Arc::new(out)))
        }
    }

    /// Legacy stateful UDF serialized only via `LogicalExtensionCodec`.
    #[derive(Debug, PartialEq, Eq, Hash)]
    struct LegacyAdd {
        offset: i64,
        signature: Signature,
    }

    impl LegacyAdd {
        fn new(offset: i64) -> Self {
            Self {
                offset,
                signature: Signature::exact(vec![DataType::Int64], Volatility::Immutable),
            }
        }
    }

    impl ScalarUDFImpl for LegacyAdd {
        fn name(&self) -> &str {
            "legacy_add"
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
                array.iter().map(|v| v.map(|v| v + self.offset)).collect();
            Ok(ColumnarValue::Array(Arc::new(out)))
        }
    }

    #[derive(Debug)]
    struct LegacyAddCodec;

    impl LogicalExtensionCodec for LegacyAddCodec {
        fn try_decode(
            &self,
            _buf: &[u8],
            _inputs: &[LogicalPlan],
            _ctx: &TaskContext,
        ) -> Result<Extension> {
            not_impl_err!("unused")
        }
        fn try_encode(&self, _node: &Extension, _buf: &mut Vec<u8>) -> Result<()> {
            not_impl_err!("unused")
        }
        fn try_decode_table_provider(
            &self,
            _buf: &[u8],
            _table_ref: &TableReference,
            _schema: SchemaRef,
            _ctx: &TaskContext,
        ) -> Result<Arc<dyn TableProvider>> {
            not_impl_err!("unused")
        }
        fn try_encode_table_provider(
            &self,
            _table_ref: &TableReference,
            _node: Arc<dyn TableProvider>,
            _buf: &mut Vec<u8>,
        ) -> Result<()> {
            not_impl_err!("unused")
        }
        fn try_encode_udf(&self, node: &ScalarUDF, buf: &mut Vec<u8>) -> Result<()> {
            if let Some(legacy) =
                (node.inner().as_ref() as &dyn Any).downcast_ref::<LegacyAdd>()
            {
                buf.extend_from_slice(&legacy.offset.to_le_bytes());
            }
            Ok(())
        }
        fn try_decode_udf(&self, name: &str, buf: &[u8]) -> Result<Arc<ScalarUDF>> {
            if name == "legacy_add" {
                let offset = i64::from_le_bytes(buf.try_into().unwrap());
                return Ok(Arc::new(ScalarUDF::new_from_impl(LegacyAdd::new(offset))));
            }
            not_impl_err!("unknown udf {name}")
        }
    }

    /// Scalar UDF whose `try_encode_state` returns an error.
    #[derive(Debug, PartialEq, Eq, Hash)]
    struct FailingEncodeUdf(Signature);

    impl FailingEncodeUdf {
        fn new() -> Self {
            Self(Signature::exact(
                vec![DataType::Int64],
                Volatility::Immutable,
            ))
        }
    }

    impl ScalarUDFImpl for FailingEncodeUdf {
        fn name(&self) -> &str {
            "failing_encode"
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
        fn try_encode_state(
            &self,
            _ctx: &FunctionEncodeCtx<'_>,
        ) -> Result<Option<UDFState>> {
            plan_err!("cannot serialize secret state")
        }
    }

    fn registry_session() -> Result<SessionContext> {
        let mut config = SessionConfig::new();
        config.update_extension(ScaleBy::register_proto)?;
        config.update_extension(EmptyPayloadUdf::register_proto)?;
        Ok(SessionContext::new_with_config(config))
    }

    fn project_udfs(udfs: Vec<ScalarUDF>) -> Result<LogicalPlan> {
        let exprs: Vec<Expr> = udfs
            .into_iter()
            .enumerate()
            .map(|(i, udf)| udf.call(vec![col("x")]).alias(format!("c{i}")))
            .collect();
        LogicalPlanBuilder::from(values_plan(&[1, 2, 3])?)
            .project(exprs)?
            .build()
    }

    #[tokio::test]
    async fn one_type_two_sql_names_and_alias_round_trip() -> Result<()> {
        let plan = project_udfs(vec![
            ScalarUDF::new_from_impl(ScaleBy::new("scale_by_7", 7)).with_aliases(["sb7"]),
            ScalarUDF::new_from_impl(ScaleBy::new("scale_by_3", 3)),
        ])?;
        let bytes = logical_plan_to_bytes(&plan)?;

        let ctx = registry_session()?;
        assert!(ctx.state().scalar_functions().get("scale_by_7").is_none());
        let decoded = logical_plan_from_bytes(&bytes, &ctx.task_ctx())?;
        assert_eq!(
            run_i64_columns(decoded, &ctx).await?,
            vec![vec![7, 14, 21], vec![3, 6, 9]]
        );
        Ok(())
    }

    #[tokio::test]
    async fn empty_payload_self_encoded_udf_round_trips() -> Result<()> {
        let udf = ScalarUDF::new_from_impl(EmptyPayloadUdf::new());
        let expr = udf.call(vec![col("x")]);
        let proto = serialize_expr(&expr, &DefaultLogicalExtensionCodec {})?;
        let Some(ExprType::ScalarUdfExpr(node)) = proto.expr_type else {
            panic!("expected ScalarUdfExprNode");
        };
        assert_eq!(
            node.function,
            Some(scalar_udf_expr_node::Function::Extension(
                ExtensionFunctionNode {
                    name: EmptyPayloadUdf::NAME.to_string(),
                    payload: Vec::new(),
                }
            ))
        );
        assert_eq!(node.fun_definition, None);

        let bytes = logical_plan_to_bytes(&project_udfs(vec![udf])?)?;
        let ctx = registry_session()?;
        assert!(
            ctx.state()
                .scalar_functions()
                .get("empty_payload")
                .is_none()
        );
        let decoded = logical_plan_from_bytes(&bytes, &ctx.task_ctx())?;
        assert_eq!(
            run_i64_columns(decoded, &ctx).await?,
            vec![vec![101, 102, 103]]
        );
        Ok(())
    }

    #[tokio::test]
    async fn dual_sync_and_async_stateful_udf_round_trips() -> Result<()> {
        let sync_udf = ScalarUDF::new_from_impl(ScaleBy::new("scale_sync", 4));
        let async_udf = AsyncScalarUDF::new(Arc::new(ScaleBy::new("scale_async", 5)))
            .into_scalar_udf();

        let plan = project_udfs(vec![sync_udf, async_udf])?;
        let bytes = logical_plan_to_bytes(&plan)?;

        let ctx = registry_session()?;
        let decoded = logical_plan_from_bytes(&bytes, &ctx.task_ctx())?;
        assert_eq!(
            run_i64_columns(decoded, &ctx).await?,
            vec![vec![4, 8, 12], vec![5, 10, 15]]
        );
        Ok(())
    }

    #[test]
    fn expr_serializeable_round_trips_stateful_udf() -> Result<()> {
        let udf = ScalarUDF::new_from_impl(ScaleBy::new("scale_expr", 9));
        let expr = udf.call(vec![col("x")]);
        let bytes = expr.to_bytes()?;
        let ctx = registry_session()?;
        let decoded = Expr::from_bytes_with_ctx(&bytes, &ctx.task_ctx())?;
        assert_eq!(expr, decoded);
        Ok(())
    }

    #[tokio::test]
    async fn stateless_by_name_lookup_round_trips() -> Result<()> {
        let udf = ScalarUDF::new_from_impl(StatelessAddTen::new());
        let expr = udf.call(vec![col("x")]);
        let proto = serialize_expr(&expr, &DefaultLogicalExtensionCodec {})?;
        let Some(ExprType::ScalarUdfExpr(node)) = proto.expr_type else {
            panic!("expected ScalarUdfExprNode");
        };
        assert_eq!(
            node.function,
            Some(scalar_udf_expr_node::Function::FunName(
                "stateless_add_ten".to_string()
            ))
        );
        assert_eq!(node.fun_definition, None);

        let bytes = logical_plan_to_bytes(&project_udfs(vec![udf])?)?;
        let ctx = SessionContext::new();
        ctx.register_udf(ScalarUDF::new_from_impl(StatelessAddTen::new()));
        let decoded = logical_plan_from_bytes(&bytes, &ctx.task_ctx())?;
        assert_eq!(
            run_i64_columns(decoded, &ctx).await?,
            vec![vec![11, 12, 13]]
        );
        Ok(())
    }

    #[tokio::test]
    async fn coexists_with_legacy_logical_extension_codec() -> Result<()> {
        let plan = project_udfs(vec![
            ScalarUDF::new_from_impl(ScaleBy::new("scale_by_7", 7)),
            ScalarUDF::new_from_impl(LegacyAdd::new(50)),
        ])?;
        let bytes = logical_plan_to_bytes_with_extension_codec(&plan, &LegacyAddCodec)?;

        let ctx = registry_session()?;
        let decoded = logical_plan_from_bytes_with_extension_codec(
            &bytes,
            &ctx.task_ctx(),
            &LegacyAddCodec,
        )?;
        assert_eq!(
            run_i64_columns(decoded, &ctx).await?,
            vec![vec![7, 14, 21], vec![51, 52, 53]]
        );
        Ok(())
    }

    #[cfg(feature = "json")]
    #[tokio::test]
    async fn json_round_trip_stateful_udf() -> Result<()> {
        use datafusion_proto::bytes::{logical_plan_from_json, logical_plan_to_json};

        let plan = project_udfs(vec![ScalarUDF::new_from_impl(ScaleBy::new(
            "scale_json",
            6,
        ))])?;
        let json = logical_plan_to_json(&plan)?;
        let ctx = registry_session()?;
        let decoded = logical_plan_from_json(&json, &ctx.task_ctx())?;
        assert_eq!(run_i64_columns(decoded, &ctx).await?, vec![vec![6, 12, 18]]);
        Ok(())
    }

    #[test]
    fn unregistered_type_name_errors() -> Result<()> {
        let plan = project_udfs(vec![ScalarUDF::new_from_impl(ScaleBy::new(
            "scale_by_7",
            7,
        ))])?;
        let bytes = logical_plan_to_bytes(&plan)?;
        let mut config = SessionConfig::new();
        config.update_extension(EmptyPayloadUdf::register_proto)?;
        let ctx = SessionContext::new_with_config(config);
        let err = logical_plan_from_bytes(&bytes, &ctx.task_ctx()).unwrap_err();
        assert!(
            err.to_string().contains(
                "No decoder is registered for the scalar function type \
                 'datafusion.tests.logical.ScaleBy'"
            ),
            "{err}"
        );
        assert!(
            err.to_string().contains(
                "Registered scalar function types: datafusion.tests.logical.EmptyPayloadUdf"
            ),
            "{err}"
        );
        Ok(())
    }

    #[test]
    fn try_encode_state_error_propagates() -> Result<()> {
        let plan = project_udfs(vec![ScalarUDF::new_from_impl(FailingEncodeUdf::new())])?;
        let err = logical_plan_to_bytes(&plan).unwrap_err();
        assert!(
            err.to_string().contains("cannot serialize secret state"),
            "{err}"
        );
        Ok(())
    }

    #[test]
    fn extension_paired_with_legacy_fun_definition_errors() -> Result<()> {
        let udf = ScalarUDF::new_from_impl(EmptyPayloadUdf::new());
        let mut proto =
            serialize_expr(&udf.call(vec![col("x")]), &DefaultLogicalExtensionCodec {})?;
        let Some(ExprType::ScalarUdfExpr(node)) = proto.expr_type.as_mut() else {
            panic!("expected ScalarUdfExprNode");
        };
        node.fun_definition = Some(b"legacy".to_vec());

        let ctx = registry_session()?;
        let err = parse_expr(&proto, &ctx.task_ctx(), &DefaultLogicalExtensionCodec {})
            .unwrap_err();
        assert!(err.to_string().contains("legacy fun_definition"), "{err}");
        Ok(())
    }

    #[test]
    fn missing_function_oneof_errors() -> Result<()> {
        let udf = ScalarUDF::new_from_impl(EmptyPayloadUdf::new());
        let mut proto =
            serialize_expr(&udf.call(vec![col("x")]), &DefaultLogicalExtensionCodec {})?;
        let Some(ExprType::ScalarUdfExpr(node)) = proto.expr_type.as_mut() else {
            panic!("expected ScalarUdfExprNode");
        };
        node.function = None;

        let ctx = registry_session()?;
        let err = parse_expr(&proto, &ctx.task_ctx(), &DefaultLogicalExtensionCodec {})
            .unwrap_err();
        assert!(
            err.to_string().contains("ScalarUdfExprNode.function"),
            "{err}"
        );
        Ok(())
    }
}

mod aggregate {
    use super::*;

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
        const NAME: &'static str = "datafusion.tests.logical.SumScaled";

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

    fn registry_session() -> Result<SessionContext> {
        let mut config = SessionConfig::new();
        config.update_extension(SumScaled::register_proto)?;
        Ok(SessionContext::new_with_config(config))
    }

    #[tokio::test]
    async fn stateful_udaf_round_trips_in_aggregate_and_window() -> Result<()> {
        let udaf7 = AggregateUDF::new_from_impl(SumScaled::new("sum_by_7", 7))
            .with_aliases(["sb7"]);
        let udaf3 = AggregateUDF::new_from_impl(SumScaled::new("sum_by_3", 3));

        // Verify wire representation for AggregateUdfExprNode.
        let agg_expr = udaf7.call(vec![col("x")]);
        let proto = serialize_expr(&agg_expr, &DefaultLogicalExtensionCodec {})?;
        let Some(ExprType::AggregateUdfExpr(node)) = proto.expr_type else {
            panic!("expected AggregateUdfExprNode");
        };
        assert_eq!(
            node.function,
            Some(aggregate_udf_expr_node::Function::Extension(
                ExtensionFunctionNode {
                    name: SumScaled::NAME.to_string(),
                    payload: encode_named_i64("sum_by_7", 7),
                }
            ))
        );
        assert_eq!(node.fun_definition, None);

        // Logical Aggregate plan with two SQL names + alias wrapper.
        let agg_plan = LogicalPlanBuilder::from(values_plan(&[1, 2, 3])?)
            .aggregate(
                Vec::<Expr>::new(),
                vec![
                    udaf7.call(vec![col("x")]).alias("a"),
                    udaf3.call(vec![col("x")]).alias("b"),
                ],
            )?
            .build()?;
        let bytes = logical_plan_to_bytes(&agg_plan)?;

        let ctx = registry_session()?;
        assert!(ctx.state().aggregate_functions().get("sum_by_7").is_none());
        let decoded = logical_plan_from_bytes(&bytes, &ctx.task_ctx())?;
        assert_eq!(
            run_i64_columns(decoded, &ctx).await?,
            vec![vec![42], vec![18]]
        );

        // Logical Window plan with an AggregateUDF window function.
        let win_expr = Expr::from(WindowFunction::new(
            WindowFunctionDefinition::AggregateUDF(Arc::new(
                AggregateUDF::new_from_impl(SumScaled::new("sum_by_7", 7)),
            )),
            vec![col("x")],
        ))
        .window_frame(WindowFrame::new(None))
        .build()?;
        let win_proto = serialize_expr(&win_expr, &DefaultLogicalExtensionCodec {})?;
        let Some(ExprType::WindowExpr(win_node)) = win_proto.expr_type else {
            panic!("expected WindowExprNode");
        };
        assert_eq!(
            win_node.window_function,
            Some(window_expr_node::WindowFunction::ExtensionUdaf(
                ExtensionFunctionNode {
                    name: SumScaled::NAME.to_string(),
                    payload: encode_named_i64("sum_by_7", 7),
                }
            ))
        );
        assert_eq!(win_node.fun_definition, None);

        let win_plan = LogicalPlanBuilder::from(values_plan(&[1, 2, 3])?)
            .window(vec![win_expr])?
            .build()?;
        let bytes = logical_plan_to_bytes(&win_plan)?;
        let decoded = logical_plan_from_bytes(&bytes, &ctx.task_ctx())?;
        assert_eq!(
            run_i64_columns(decoded, &ctx).await?,
            vec![vec![1, 2, 3], vec![42, 42, 42]]
        );
        Ok(())
    }

    #[test]
    fn unregistered_aggregate_decoder_errors() -> Result<()> {
        let udaf = AggregateUDF::new_from_impl(SumScaled::new("sum_by_7", 7));
        let plan = LogicalPlanBuilder::from(values_plan(&[1, 2, 3])?)
            .aggregate(Vec::<Expr>::new(), vec![udaf.call(vec![col("x")])])?
            .build()?;
        let bytes = logical_plan_to_bytes(&plan)?;
        let ctx = SessionContext::new();
        let err = logical_plan_from_bytes(&bytes, &ctx.task_ctx()).unwrap_err();
        assert!(
            err.to_string().contains(
                "No decoder is registered for the aggregate function type \
                 'datafusion.tests.logical.SumScaled'"
            ),
            "{err}"
        );
        Ok(())
    }

    #[test]
    fn aggregate_and_window_udaf_reject_extension_with_fun_definition() -> Result<()> {
        let ctx = registry_session()?;
        let udaf = AggregateUDF::new_from_impl(SumScaled::new("sum_by_7", 7));

        let mut agg_proto =
            serialize_expr(&udaf.call(vec![col("x")]), &DefaultLogicalExtensionCodec {})?;
        let Some(ExprType::AggregateUdfExpr(node)) = agg_proto.expr_type.as_mut() else {
            panic!("expected AggregateUdfExprNode");
        };
        node.fun_definition = Some(b"legacy".to_vec());
        let err = parse_expr(
            &agg_proto,
            &ctx.task_ctx(),
            &DefaultLogicalExtensionCodec {},
        )
        .unwrap_err();
        assert!(err.to_string().contains("legacy fun_definition"), "{err}");

        let win_expr = Expr::from(WindowFunction::new(
            WindowFunctionDefinition::AggregateUDF(Arc::new(udaf)),
            vec![col("x")],
        ))
        .window_frame(WindowFrame::new(None))
        .build()?;
        let mut win_proto = serialize_expr(&win_expr, &DefaultLogicalExtensionCodec {})?;
        let Some(ExprType::WindowExpr(node)) = win_proto.expr_type.as_mut() else {
            panic!("expected WindowExprNode");
        };
        node.fun_definition = Some(b"legacy".to_vec());
        let err = parse_expr(
            &win_proto,
            &ctx.task_ctx(),
            &DefaultLogicalExtensionCodec {},
        )
        .unwrap_err();
        assert!(err.to_string().contains("legacy fun_definition"), "{err}");
        Ok(())
    }
}

mod window {
    use super::*;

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
        const NAME: &'static str = "datafusion.tests.logical.RowTimes";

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
    async fn stateful_udwf_round_trips_in_logical_window() -> Result<()> {
        let udwf7 = WindowUDF::new_from_impl(RowTimes::new("row_times_7", 7))
            .with_aliases(["rt7"]);
        let udwf3 = WindowUDF::new_from_impl(RowTimes::new("row_times_3", 3));

        let expr7 = Expr::from(WindowFunction::new(
            WindowFunctionDefinition::WindowUDF(Arc::new(udwf7)),
            vec![],
        ))
        .window_frame(WindowFrame::new(None))
        .build()?;
        let expr3 = Expr::from(WindowFunction::new(
            WindowFunctionDefinition::WindowUDF(Arc::new(udwf3)),
            vec![],
        ))
        .window_frame(WindowFrame::new(None))
        .build()?;

        let proto = serialize_expr(&expr7, &DefaultLogicalExtensionCodec {})?;
        let Some(ExprType::WindowExpr(node)) = proto.expr_type else {
            panic!("expected WindowExprNode");
        };
        assert_eq!(
            node.window_function,
            Some(window_expr_node::WindowFunction::ExtensionUdwf(
                ExtensionFunctionNode {
                    name: RowTimes::NAME.to_string(),
                    payload: encode_named_i64("row_times_7", 7),
                }
            ))
        );
        assert_eq!(node.fun_definition, None);

        let plan = LogicalPlanBuilder::from(values_plan(&[10, 20, 30])?)
            .window(vec![expr7, expr3])?
            .build()?;
        let bytes = logical_plan_to_bytes(&plan)?;

        let mut config = SessionConfig::new();
        config.update_extension(RowTimes::register_proto)?;
        let ctx = SessionContext::new_with_config(config);
        assert!(ctx.state().window_functions().get("row_times_7").is_none());
        let decoded = logical_plan_from_bytes(&bytes, &ctx.task_ctx())?;
        assert_eq!(
            run_i64_columns(decoded, &ctx).await?,
            vec![vec![10, 20, 30], vec![7, 14, 21], vec![3, 6, 9]]
        );
        Ok(())
    }

    #[test]
    fn unregistered_window_decoder_and_malformed_fun_definition_error() -> Result<()> {
        let udwf = WindowUDF::new_from_impl(RowTimes::new("row_times_7", 7));
        let expr = Expr::from(WindowFunction::new(
            WindowFunctionDefinition::WindowUDF(Arc::new(udwf)),
            vec![],
        ))
        .window_frame(WindowFrame::new(None))
        .build()?;

        let plan = LogicalPlanBuilder::from(values_plan(&[10, 20, 30])?)
            .window(vec![expr.clone()])?
            .build()?;
        let bytes = logical_plan_to_bytes(&plan)?;
        let empty_ctx = SessionContext::new();
        let err = logical_plan_from_bytes(&bytes, &empty_ctx.task_ctx()).unwrap_err();
        assert!(
            err.to_string().contains(
                "No decoder is registered for the window function type \
                 'datafusion.tests.logical.RowTimes'"
            ),
            "{err}"
        );

        let mut proto = serialize_expr(&expr, &DefaultLogicalExtensionCodec {})?;
        let Some(ExprType::WindowExpr(node)) = proto.expr_type.as_mut() else {
            panic!("expected WindowExprNode");
        };
        node.fun_definition = Some(b"legacy".to_vec());

        let mut config = SessionConfig::new();
        config.update_extension(RowTimes::register_proto)?;
        let ctx = SessionContext::new_with_config(config);
        let err = parse_expr(&proto, &ctx.task_ctx(), &DefaultLogicalExtensionCodec {})
            .unwrap_err();
        assert!(err.to_string().contains("legacy fun_definition"), "{err}");
        Ok(())
    }
}

mod higher_order {
    use super::*;
    use datafusion::functions_nested::array_transform::ArrayTransform;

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
        const NAME: &'static str = "datafusion.tests.logical.OffsetTransform";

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
    async fn stateful_hof_round_trips_in_logical_plan() -> Result<()> {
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
            .into_unoptimized_plan();

        let LogicalPlan::Projection(proj) = &plan else {
            panic!("expected Projection");
        };
        let Expr::Alias(alias) = &proj.expr[0] else {
            panic!("expected Alias");
        };
        let proto = serialize_expr(&alias.expr, &DefaultLogicalExtensionCodec {})?;
        let Some(ExprType::HigherOrderUdfExpr(node)) = proto.expr_type else {
            panic!("expected HigherOrderUdfExprNode");
        };
        assert_eq!(
            (node.function, node.fun_definition),
            (
                Some(higher_order_udf_expr_node::Function::Extension(
                    ExtensionFunctionNode {
                        name: OffsetTransform::NAME.to_string(),
                        payload: encode_named_i64("offset_10", 10),
                    }
                )),
                None,
            )
        );

        let bytes = logical_plan_to_bytes(&plan)?;
        let mut config = SessionConfig::new();
        config.update_extension(OffsetTransform::register_proto)?;
        let decode_ctx = SessionContext::new_with_config(config);
        let decoded = logical_plan_from_bytes(&bytes, &decode_ctx.task_ctx())?;
        let batches = decode_ctx
            .execute_logical_plan(decoded)
            .await?
            .collect()
            .await?;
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

        // Malformed extension + legacy fun_definition must be rejected.
        let mut malformed =
            serialize_expr(&alias.expr, &DefaultLogicalExtensionCodec {})?;
        let Some(ExprType::HigherOrderUdfExpr(node)) = malformed.expr_type.as_mut()
        else {
            panic!("expected HigherOrderUdfExprNode");
        };
        node.fun_definition = Some(b"legacy".to_vec());
        let err = parse_expr(
            &malformed,
            &decode_ctx.task_ctx(),
            &DefaultLogicalExtensionCodec {},
        )
        .unwrap_err();
        assert!(err.to_string().contains("legacy fun_definition"), "{err}");

        // Unregistered higher-order decoder produces a diagnostic error.
        let empty_ctx = SessionContext::new();
        let err = logical_plan_from_bytes(&bytes, &empty_ctx.task_ctx()).unwrap_err();
        assert!(
            err.to_string().contains(
                "No decoder is registered for the higher-order function type \
                 'datafusion.tests.logical.OffsetTransform'"
            ),
            "{err}"
        );
        Ok(())
    }
}
