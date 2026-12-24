// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! FFI-safe context for forwarding [`PhysicalExpr::try_to_proto`] across FFI
//! boundaries.

use std::ffi::c_void;
use std::sync::Arc;

use datafusion_common::{Result, ffi_datafusion_err};
use datafusion_physical_expr_common::physical_expr::PhysicalExpr;
use datafusion_physical_expr_common::physical_expr::proto_encode::{
    PhysicalExprEncode, PhysicalExprEncodeCtx,
};
use datafusion_proto::protobuf::PhysicalExprNode;
use prost::Message;
use stabby::vec::Vec as SVec;

use crate::physical_expr::FFI_PhysicalExpr;
use crate::util::{FFI_Option, FFI_Result};
use crate::{df_result, sresult};

/// FFI-safe encode context passed to [`FFI_PhysicalExpr::try_to_proto`].
///
/// The host borrows its [`PhysicalExprEncodeCtx`] into `private_data` for the
/// duration of a single `try_to_proto` call so provider-side expressions can
/// encode child expressions through the host encoder.
#[repr(C)]
#[derive(Debug)]
pub struct FFI_PhysicalExprEncodeCtx {
    /// Encode a child expression into prost-encoded [`PhysicalExprNode`] bytes.
    pub encode_child:
        unsafe extern "C" fn(&Self, expr: FFI_PhysicalExpr) -> FFI_Result<SVec<u8>>,

    /// Internal pointer to the host [`PhysicalExprEncodeCtx`].
    /// Valid only for the duration of the `try_to_proto` call.
    pub private_data: *const c_void,
}

impl FFI_PhysicalExprEncodeCtx {
    /// Runs `f` with a borrowed `FFI_PhysicalExprEncodeCtx` backed by `ctx`.
    pub(crate) fn with_ctx<R>(
        ctx: &PhysicalExprEncodeCtx<'_>,
        f: impl FnOnce(&Self) -> R,
    ) -> R {
        let ffi_ctx = Self {
            encode_child: encode_child_fn_wrapper,
            private_data: std::ptr::from_ref(ctx).cast::<c_void>(),
        };
        f(&ffi_ctx)
    }
}

unsafe extern "C" fn encode_child_fn_wrapper(
    ctx: &FFI_PhysicalExprEncodeCtx,
    expr: FFI_PhysicalExpr,
) -> FFI_Result<SVec<u8>> {
    let encode_ctx = unsafe { &*ctx.private_data.cast::<PhysicalExprEncodeCtx<'_>>() };
    let child: Arc<dyn PhysicalExpr> = (&expr).into();
    sresult!(
        encode_ctx
            .encode_child(&child)
            .map(|node| SVec::from(node.encode_to_vec().as_slice()))
    )
}

/// Decodes prost-encoded [`PhysicalExprNode`] bytes returned across FFI.
pub(crate) fn decode_physical_expr_node(bytes: &[u8]) -> Result<PhysicalExprNode> {
    PhysicalExprNode::decode(bytes)
        .map_err(|e| ffi_datafusion_err!("Failed to decode PhysicalExprNode: {e}"))
}

/// Provider-side [`PhysicalExprEncode`] adapter backed by a host
/// [`FFI_PhysicalExprEncodeCtx`].
struct FfiPhysicalExprEncoder<'a> {
    ctx: &'a FFI_PhysicalExprEncodeCtx,
}

impl PhysicalExprEncode for FfiPhysicalExprEncoder<'_> {
    fn encode(&self, expr: &Arc<dyn PhysicalExpr>) -> Result<PhysicalExprNode> {
        let ffi_child = FFI_PhysicalExpr::from(Arc::clone(expr));
        let bytes = unsafe { df_result!((self.ctx.encode_child)(self.ctx, ffi_child))? };
        decode_physical_expr_node(bytes.as_slice())
    }
}

/// Invokes `expr.try_to_proto` on the provider side using the host encode
/// context and encodes the resulting optional [`PhysicalExprNode`] as bytes.
pub(crate) fn try_to_proto_with_ffi_ctx(
    expr: &dyn PhysicalExpr,
    ctx: &FFI_PhysicalExprEncodeCtx,
) -> FFI_Result<FFI_Option<SVec<u8>>> {
    let encoder = FfiPhysicalExprEncoder { ctx };
    let encode_ctx = PhysicalExprEncodeCtx::new(&encoder);
    sresult!(expr.try_to_proto(&encode_ctx).map(|opt| {
        opt.map(|node| SVec::from(node.encode_to_vec().as_slice()))
            .into()
    }))
}

#[cfg(test)]
mod tests {
    use std::fmt::{Display, Formatter};
    use std::sync::Arc;

    use arrow::array::{Int32Array, record_batch};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::projection::ProjectionExec;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use datafusion_common::{Result, internal_err};
    use datafusion_expr::ColumnarValue;
    use datafusion_physical_expr::expressions::Column;
    use datafusion_physical_expr::proto::{
        ExtensionExprFromProto, PhysicalExprDecodeCtx, PhysicalExprEncodeCtx,
        extension_expr_node,
    };
    use datafusion_physical_expr_common::expect_expr_variant;
    use datafusion_physical_expr_common::physical_expr::PhysicalExpr;
    use datafusion_physical_expr_common::physical_expr::proto_encode::PhysicalExprEncode;
    use datafusion_proto::bytes::{physical_plan_from_bytes, physical_plan_to_bytes};
    use datafusion_proto::protobuf::{PhysicalExprNode, physical_expr_node};

    use crate::physical_expr::FFI_PhysicalExpr;

    fn make_foreign(expr: Arc<dyn PhysicalExpr>) -> Arc<dyn PhysicalExpr> {
        let mut ffi_expr = FFI_PhysicalExpr::from(expr);
        ffi_expr.library_marker_id = crate::mock_foreign_marker_id;
        (&ffi_expr).into()
    }

    /// Custom extension expression that wraps one child and carries a string tag.
    #[derive(Debug)]
    struct TaggedFfiExpr {
        tag: String,
        child: Arc<dyn PhysicalExpr>,
    }

    impl PartialEq for TaggedFfiExpr {
        fn eq(&self, other: &Self) -> bool {
            self.tag == other.tag && self.child.eq(&other.child)
        }
    }

    impl Eq for TaggedFfiExpr {}

    impl std::hash::Hash for TaggedFfiExpr {
        fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
            self.tag.hash(state);
            self.child.hash(state);
        }
    }

    impl Display for TaggedFfiExpr {
        fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
            write!(f, "tagged({}, {})", self.tag, self.child)
        }
    }

    impl PhysicalExpr for TaggedFfiExpr {
        fn data_type(&self, input_schema: &Schema) -> Result<DataType> {
            self.child.data_type(input_schema)
        }

        fn nullable(&self, input_schema: &Schema) -> Result<bool> {
            self.child.nullable(input_schema)
        }

        fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
            self.child.evaluate(batch)
        }

        fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
            vec![&self.child]
        }

        fn with_new_children(
            self: Arc<Self>,
            mut children: Vec<Arc<dyn PhysicalExpr>>,
        ) -> Result<Arc<dyn PhysicalExpr>> {
            Ok(Arc::new(Self {
                tag: self.tag.clone(),
                child: children.remove(0),
            }))
        }

        fn fmt_sql(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
            Display::fmt(self, f)
        }

        fn try_to_proto(
            &self,
            ctx: &PhysicalExprEncodeCtx<'_>,
        ) -> Result<Option<PhysicalExprNode>> {
            Ok(Some(extension_expr_node::<Self>(
                ctx,
                self.tag.as_bytes().to_vec(),
                self.children(),
            )?))
        }
    }

    impl ExtensionExprFromProto for TaggedFfiExpr {
        const NAME: &'static str = "datafusion_ffi.tests.TaggedFfiExpr";

        fn try_from_proto(
            node: &PhysicalExprNode,
            ctx: &PhysicalExprDecodeCtx<'_>,
        ) -> Result<Arc<dyn PhysicalExpr>> {
            let extension = expect_expr_variant!(
                node,
                physical_expr_node::ExprType::Extension,
                "Extension"
            );
            let tag = String::from_utf8(extension.expr.clone())
                .map_err(|e| datafusion_common::internal_datafusion_err!("{e}"))?;
            let mut children = ctx.decode_children_expressions(&extension.inputs)?;
            Ok(Arc::new(Self {
                tag,
                child: children.remove(0),
            }))
        }
    }

    /// Expression that relies on the default `PhysicalExpr::try_to_proto` returning `Ok(None)`.
    #[derive(Debug, Clone, PartialEq, Eq, Hash)]
    struct DefaultNoneExpr;

    impl Display for DefaultNoneExpr {
        fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
            write!(f, "default_none")
        }
    }

    impl PhysicalExpr for DefaultNoneExpr {
        fn data_type(&self, _input_schema: &Schema) -> Result<DataType> {
            Ok(DataType::Int32)
        }

        fn nullable(&self, _input_schema: &Schema) -> Result<bool> {
            Ok(false)
        }

        fn evaluate(&self, _batch: &RecordBatch) -> Result<ColumnarValue> {
            internal_err!("not used")
        }

        fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
            vec![]
        }

        fn with_new_children(
            self: Arc<Self>,
            _children: Vec<Arc<dyn PhysicalExpr>>,
        ) -> Result<Arc<dyn PhysicalExpr>> {
            Ok(self)
        }

        fn fmt_sql(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
            Display::fmt(self, f)
        }
    }

    /// Expression whose `try_to_proto` always fails on the provider side.
    #[derive(Debug, Clone, PartialEq, Eq, Hash)]
    struct FailingProtoExpr;

    impl Display for FailingProtoExpr {
        fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
            write!(f, "failing_proto")
        }
    }

    impl PhysicalExpr for FailingProtoExpr {
        fn data_type(&self, _input_schema: &Schema) -> Result<DataType> {
            Ok(DataType::Int32)
        }

        fn nullable(&self, _input_schema: &Schema) -> Result<bool> {
            Ok(false)
        }

        fn evaluate(&self, _batch: &RecordBatch) -> Result<ColumnarValue> {
            internal_err!("not used")
        }

        fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
            vec![]
        }

        fn with_new_children(
            self: Arc<Self>,
            _children: Vec<Arc<dyn PhysicalExpr>>,
        ) -> Result<Arc<dyn PhysicalExpr>> {
            Ok(self)
        }

        fn fmt_sql(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
            Display::fmt(self, f)
        }

        fn try_to_proto(
            &self,
            _ctx: &PhysicalExprEncodeCtx<'_>,
        ) -> Result<Option<PhysicalExprNode>> {
            internal_err!("provider encode failure")
        }
    }

    struct FailingChildEncoder;

    impl PhysicalExprEncode for FailingChildEncoder {
        fn encode(&self, _expr: &Arc<dyn PhysicalExpr>) -> Result<PhysicalExprNode> {
            internal_err!("host child encode failure")
        }
    }

    #[test]
    fn custom_extension_expr_roundtrips_across_ffi_via_proto_decoder_registry()
    -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let original: Arc<dyn PhysicalExpr> = Arc::new(TaggedFfiExpr {
            tag: "ffi_tag".to_string(),
            child: Arc::new(Column::new("a", 0)),
        });
        let foreign_expr = make_foreign(original);

        let plan = Arc::new(ProjectionExec::try_new(
            vec![(foreign_expr, "a".to_string())],
            Arc::new(EmptyExec::new(Arc::clone(&schema))),
        )?);

        let bytes = physical_plan_to_bytes(plan)?;

        let mut config = SessionConfig::new();
        config.update_extension(TaggedFfiExpr::register_proto)?;
        let ctx = SessionContext::new_with_config(config);

        let decoded_plan = physical_plan_from_bytes(&bytes, &ctx.task_ctx())?;
        let projection = decoded_plan
            .downcast_ref::<ProjectionExec>()
            .expect("decoded plan should be ProjectionExec");
        let decoded_expr = &projection.expr()[0].expr;
        let tagged = decoded_expr
            .downcast_ref::<TaggedFfiExpr>()
            .expect("decoded expr should be TaggedFfiExpr");

        assert_eq!(tagged.tag, "ffi_tag");
        let child_col = tagged
            .child
            .downcast_ref::<Column>()
            .expect("child should be Column");
        assert_eq!(child_col.name(), "a");
        assert_eq!(child_col.index(), 0);

        let batch = record_batch!(("a", Int32, [10, 20, 30]))?;
        let result = decoded_expr
            .evaluate(&batch)?
            .into_array(batch.num_rows())?;
        let values = result
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("result should be Int32Array");
        assert_eq!(values.values(), &[10, 20, 30]);

        Ok(())
    }

    #[test]
    fn nested_foreign_extension_expr_roundtrips_across_ffi() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let inner = make_foreign(Arc::new(TaggedFfiExpr {
            tag: "inner".to_string(),
            child: make_foreign(Arc::new(Column::new("a", 0))),
        }));
        let outer = make_foreign(Arc::new(TaggedFfiExpr {
            tag: "outer".to_string(),
            child: inner,
        }));

        let plan = Arc::new(ProjectionExec::try_new(
            vec![(outer, "a".to_string())],
            Arc::new(EmptyExec::new(Arc::clone(&schema))),
        )?);

        let bytes = physical_plan_to_bytes(plan)?;

        let mut config = SessionConfig::new();
        config.update_extension(TaggedFfiExpr::register_proto)?;
        let ctx = SessionContext::new_with_config(config);

        let decoded_plan = physical_plan_from_bytes(&bytes, &ctx.task_ctx())?;
        let projection = decoded_plan
            .downcast_ref::<ProjectionExec>()
            .expect("decoded plan should be ProjectionExec");
        let decoded_outer = projection.expr()[0]
            .expr
            .downcast_ref::<TaggedFfiExpr>()
            .expect("outer expr should be TaggedFfiExpr");
        assert_eq!(decoded_outer.tag, "outer");

        let decoded_inner = decoded_outer
            .child
            .downcast_ref::<TaggedFfiExpr>()
            .expect("inner expr should be TaggedFfiExpr");
        assert_eq!(decoded_inner.tag, "inner");

        let child_col = decoded_inner
            .child
            .downcast_ref::<Column>()
            .expect("leaf child should be Column");
        assert_eq!(child_col.name(), "a");
        assert_eq!(child_col.index(), 0);

        Ok(())
    }

    #[test]
    fn default_none_physical_expr_returns_none_across_ffi() -> Result<()> {
        let foreign_expr = make_foreign(Arc::new(DefaultNoneExpr));
        let encoder = FailingChildEncoder;
        let ctx = PhysicalExprEncodeCtx::new(&encoder);

        assert_eq!(foreign_expr.try_to_proto(&ctx)?, None);
        Ok(())
    }

    #[test]
    fn builtin_physical_expr_roundtrips_across_ffi() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let foreign_col = make_foreign(Arc::new(Column::new("a", 0)));

        let encoder = FailingChildEncoder;
        let encode_ctx = PhysicalExprEncodeCtx::new(&encoder);
        let node = foreign_col
            .try_to_proto(&encode_ctx)?
            .expect("Column::try_to_proto should return Some(node)");
        assert!(matches!(
            node.expr_type,
            Some(physical_expr_node::ExprType::Column(_))
        ));

        let plan = Arc::new(ProjectionExec::try_new(
            vec![(foreign_col, "a".to_string())],
            Arc::new(EmptyExec::new(schema)),
        )?);
        let bytes = physical_plan_to_bytes(plan)?;

        let ctx = SessionContext::new();
        let decoded_plan = physical_plan_from_bytes(&bytes, &ctx.task_ctx())?;
        let projection = decoded_plan
            .downcast_ref::<ProjectionExec>()
            .expect("decoded plan should be ProjectionExec");
        let decoded_col = projection.expr()[0]
            .expr
            .downcast_ref::<Column>()
            .expect("decoded expr should be Column");
        assert_eq!(decoded_col.name(), "a");
        assert_eq!(decoded_col.index(), 0);

        Ok(())
    }

    #[test]
    fn try_to_proto_propagates_provider_error_across_ffi() {
        let foreign_expr = make_foreign(Arc::new(FailingProtoExpr));
        let encoder = FailingChildEncoder;
        let ctx = PhysicalExprEncodeCtx::new(&encoder);

        let err = foreign_expr
            .try_to_proto(&ctx)
            .expect_err("provider error should propagate");
        assert!(
            err.to_string().contains("provider encode failure"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn try_to_proto_propagates_child_encode_error_across_ffi() {
        let foreign_expr = make_foreign(Arc::new(TaggedFfiExpr {
            tag: "child_fails".to_string(),
            child: Arc::new(Column::new("a", 0)),
        }));
        let encoder = FailingChildEncoder;
        let ctx = PhysicalExprEncodeCtx::new(&encoder);

        let err = foreign_expr
            .try_to_proto(&ctx)
            .expect_err("host child encode error should propagate");
        assert!(
            err.to_string().contains("host child encode failure"),
            "unexpected error: {err}"
        );
    }
}
