// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::ffi::c_void;
use std::sync::Arc;

use datafusion_common::{DataFusionError, Result};
use datafusion_expr::{AggregateUDF, ScalarUDF, WindowUDF};
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_plan::ExecutionPlan;
use datafusion_physical_plan::proto::{ExecutionPlanEncode, ExecutionPlanEncodeCtx};
use datafusion_proto::protobuf::{PhysicalExprNode, PhysicalPlanNode};
use prost::Message;
use stabby::vec::Vec as SVec;
use tokio::runtime::Handle;

use crate::execution_plan::FFI_ExecutionPlan;
use crate::physical_expr::FFI_PhysicalExpr;
use crate::util::FFI_Result;
use crate::{df_result, sresult_return};

/// A stable FFI representation of [`ExecutionPlanEncodeCtx`] borrowed for the
/// duration of a single [`ExecutionPlan::try_to_proto`] call across FFI.
///
/// The host constructs this struct via [`Self::with_ctx`] and passes a shared
/// reference to the provider. The provider uses `encode_plan` and `encode_expr`
/// to delegate recursive serialization of child plans and physical expressions
/// back to the host's central protobuf serializer.
#[repr(C)]
#[derive(Debug)]
pub struct FFI_ExecutionPlanEncodeCtx {
    /// Encode a child execution plan into prost-encoded [`PhysicalPlanNode`]
    /// bytes.
    pub encode_plan:
        unsafe extern "C" fn(&Self, plan: FFI_ExecutionPlan) -> FFI_Result<SVec<u8>>,

    /// Encode a physical expression into prost-encoded [`PhysicalExprNode`]
    /// bytes.
    pub encode_expr:
        unsafe extern "C" fn(&Self, expr: FFI_PhysicalExpr) -> FFI_Result<SVec<u8>>,

    /// Borrowed pointer to the host's [`ExecutionPlanEncodeCtx`]. Only valid
    /// for the duration of the [`Self::with_ctx`] callback.
    pub private_data: *const c_void,
}

impl FFI_ExecutionPlanEncodeCtx {
    /// Run `f` with an [`FFI_ExecutionPlanEncodeCtx`] that borrows `ctx` for
    /// the duration of the call.
    pub fn with_ctx<R>(
        ctx: &ExecutionPlanEncodeCtx<'_>,
        f: impl FnOnce(&Self) -> R,
    ) -> R {
        let ffi_ctx = Self {
            encode_plan: encode_plan_fn_wrapper,
            encode_expr: encode_expr_fn_wrapper,
            private_data: std::ptr::from_ref(ctx).cast::<c_void>(),
        };
        f(&ffi_ctx)
    }

    fn inner(&self) -> &ExecutionPlanEncodeCtx<'_> {
        unsafe { &*self.private_data.cast::<ExecutionPlanEncodeCtx<'_>>() }
    }
}

unsafe extern "C" fn encode_plan_fn_wrapper(
    ctx: &FFI_ExecutionPlanEncodeCtx,
    plan: FFI_ExecutionPlan,
) -> FFI_Result<SVec<u8>> {
    let plan: Arc<dyn ExecutionPlan> = sresult_return!((&plan).try_into());
    let node = sresult_return!(ctx.inner().encode_child(&plan));
    FFI_Result::Ok(SVec::from(node.encode_to_vec().as_slice()))
}

unsafe extern "C" fn encode_expr_fn_wrapper(
    ctx: &FFI_ExecutionPlanEncodeCtx,
    expr: FFI_PhysicalExpr,
) -> FFI_Result<SVec<u8>> {
    let expr: Arc<dyn PhysicalExpr> = (&expr).into();
    let node = sresult_return!(ctx.inner().encode_expr(&expr));
    FFI_Result::Ok(SVec::from(node.encode_to_vec().as_slice()))
}

/// Provider-side [`ExecutionPlanEncode`] adapter that forwards child-plan and
/// expression serialization to the host through [`FFI_ExecutionPlanEncodeCtx`].
pub(crate) struct ForeignExecutionPlanEncode<'a> {
    ctx: &'a FFI_ExecutionPlanEncodeCtx,
    runtime: Option<Handle>,
}

impl<'a> ForeignExecutionPlanEncode<'a> {
    pub(crate) fn new(
        ctx: &'a FFI_ExecutionPlanEncodeCtx,
        runtime: Option<Handle>,
    ) -> Self {
        Self { ctx, runtime }
    }
}

impl ExecutionPlanEncode for ForeignExecutionPlanEncode<'_> {
    fn encode_plan(&self, plan: &Arc<dyn ExecutionPlan>) -> Result<PhysicalPlanNode> {
        let ffi_plan = FFI_ExecutionPlan::new(Arc::clone(plan), self.runtime.clone());
        let bytes = df_result!(unsafe { (self.ctx.encode_plan)(self.ctx, ffi_plan) })?;
        PhysicalPlanNode::decode(bytes.as_slice()).map_err(|e| {
            DataFusionError::Plan(format!(
                "failed to decode PhysicalPlanNode from FFI: {e}"
            ))
        })
    }

    fn encode_expr(&self, expr: &Arc<dyn PhysicalExpr>) -> Result<PhysicalExprNode> {
        let ffi_expr = FFI_PhysicalExpr::from(Arc::clone(expr));
        let bytes = df_result!(unsafe { (self.ctx.encode_expr)(self.ctx, ffi_expr) })?;
        PhysicalExprNode::decode(bytes.as_slice()).map_err(|e| {
            DataFusionError::Plan(format!(
                "failed to decode PhysicalExprNode from FFI: {e}"
            ))
        })
    }

    // Bytes-only function hooks are deprecated in favor of self-encoded
    // function state (handled by the default `encode_udaf_definition` and
    // `encode_udwf_definition` methods on this trait). Returning `Ok(None)`
    // preserves by-name encoding for built-in functions.
    fn encode_udf(&self, _udf: &ScalarUDF) -> Result<Option<Vec<u8>>> {
        Ok(None)
    }

    fn encode_udaf(&self, _udaf: &AggregateUDF) -> Result<Option<Vec<u8>>> {
        Ok(None)
    }

    fn encode_udwf(&self, _udwf: &WindowUDF) -> Result<Option<Vec<u8>>> {
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use std::fmt::Formatter;
    use std::sync::Arc;

    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::prelude::{SessionConfig, SessionContext};
    use datafusion_common::tree_node::TreeNodeRecursion;
    use datafusion_common::{
        DataFusionError, Result, ScalarValue, internal_err, plan_err,
    };
    use datafusion_execution::{SendableRecordBatchStream, TaskContext};
    use datafusion_expr::{AggregateUDF, Operator, ScalarUDF, WindowUDF};
    use datafusion_physical_expr::expressions::{BinaryExpr, Column, Literal};
    use datafusion_physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
    use datafusion_physical_plan::empty::EmptyExec as BuiltinEmptyExec;
    use datafusion_physical_plan::execution_plan::{Boundedness, EmissionType};
    use datafusion_physical_plan::proto::{
        ExecutionPlanDecodeCtx, ExecutionPlanEncode, ExecutionPlanEncodeCtx,
        ExtensionPlanFromProto,
    };
    use datafusion_physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties,
        ReplaceChildrenOptions,
    };
    use datafusion_proto::bytes::{physical_plan_from_bytes, physical_plan_to_bytes};
    use datafusion_proto::protobuf::physical_plan_node::PhysicalPlanType;
    use datafusion_proto::protobuf::{PhysicalExprNode, PhysicalPlanNode};
    use prost::Message;

    use crate::execution_plan::{FFI_ExecutionPlan, ForeignExecutionPlan};

    fn wrap_as_foreign(plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        let mut ffi_plan = FFI_ExecutionPlan::new(plan, None);
        ffi_plan.library_marker_id = crate::mock_foreign_marker_id;
        let foreign: Arc<dyn ExecutionPlan> = (&ffi_plan).try_into()?;
        assert!(foreign.is::<ForeignExecutionPlan>());
        Ok(foreign)
    }

    #[derive(Debug)]
    struct TaggedFilterExec {
        tag: String,
        predicate: Arc<dyn PhysicalExpr>,
        input: Arc<dyn ExecutionPlan>,
        properties: Arc<PlanProperties>,
    }

    impl TaggedFilterExec {
        fn new(
            tag: impl Into<String>,
            predicate: Arc<dyn PhysicalExpr>,
            input: Arc<dyn ExecutionPlan>,
        ) -> Self {
            let properties = Arc::new(PlanProperties::new(
                EquivalenceProperties::new(input.schema()),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            ));
            Self {
                tag: tag.into(),
                predicate,
                input,
                properties,
            }
        }
    }

    impl DisplayAs for TaggedFilterExec {
        fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
            write!(f, "TaggedFilterExec: tag={}", self.tag)
        }
    }

    impl ExecutionPlan for TaggedFilterExec {
        fn name(&self) -> &'static str {
            "TaggedFilterExec"
        }

        fn properties(&self) -> &Arc<PlanProperties> {
            &self.properties
        }

        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![&self.input]
        }

        fn apply_expressions(
            &self,
            f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
        ) -> Result<TreeNodeRecursion> {
            f(&self.predicate)
        }

        fn with_new_children(
            self: Arc<Self>,
            mut children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            if children.len() != 1 {
                return internal_err!("TaggedFilterExec expects 1 child");
            }
            Ok(Arc::new(Self::new(
                self.tag.clone(),
                Arc::clone(&self.predicate),
                children.remove(0),
            )))
        }

        fn execute(
            &self,
            _partition: usize,
            _context: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            unimplemented!("test plan only exercises proto serialization")
        }

        fn try_to_proto(
            &self,
            ctx: &ExecutionPlanEncodeCtx<'_>,
        ) -> Result<Option<PhysicalPlanNode>> {
            let tag_bytes = self.tag.as_bytes();
            let expr_bytes = ctx.encode_expr(&self.predicate)?.encode_to_vec();
            let mut payload = Vec::with_capacity(4 + tag_bytes.len() + expr_bytes.len());
            payload.extend_from_slice(&(tag_bytes.len() as u32).to_le_bytes());
            payload.extend_from_slice(tag_bytes);
            payload.extend_from_slice(&expr_bytes);

            Ok(Some(ctx.extension_node::<Self>(payload, self.children())?))
        }
    }

    impl ExtensionPlanFromProto for TaggedFilterExec {
        const NAME: &'static str = "datafusion-ffi-test.TaggedFilterExec";

        fn try_from_proto(
            node: &PhysicalPlanNode,
            ctx: &ExecutionPlanDecodeCtx<'_>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            let Some(PhysicalPlanType::Extension(extension)) = &node.physical_plan_type
            else {
                return internal_err!("PhysicalPlanNode is not an Extension");
            };
            let mut children = ctx.decode_children(&extension.inputs)?;
            if children.len() != 1 {
                return internal_err!("TaggedFilterExec expects 1 child");
            }
            let input = children.remove(0);

            if extension.node.len() < 4 {
                return internal_err!("TaggedFilterExec payload too short");
            }
            let tag_len = u32::from_le_bytes(
                extension.node[..4].try_into().expect("4-byte length"),
            ) as usize;
            let tag_end = 4 + tag_len;
            if extension.node.len() < tag_end {
                return internal_err!("TaggedFilterExec tag length out of bounds");
            }
            let tag = String::from_utf8(extension.node[4..tag_end].to_vec())
                .map_err(|e| DataFusionError::Plan(format!("invalid UTF-8 tag: {e}")))?;
            let expr_node = PhysicalExprNode::decode(&extension.node[tag_end..])
                .map_err(|e| DataFusionError::Plan(format!("invalid expr proto: {e}")))?;
            let predicate = ctx.decode_expr(&expr_node, input.schema().as_ref())?;

            Ok(Arc::new(Self::new(tag, predicate, input)))
        }
    }

    #[derive(Debug)]
    struct FailingProtoExec {
        message: String,
        properties: Arc<PlanProperties>,
    }

    impl FailingProtoExec {
        fn new(message: impl Into<String>) -> Self {
            let schema = Arc::new(Schema::empty());
            let properties = Arc::new(PlanProperties::new(
                EquivalenceProperties::new(schema),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            ));
            Self {
                message: message.into(),
                properties,
            }
        }
    }

    impl DisplayAs for FailingProtoExec {
        fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
            write!(f, "FailingProtoExec")
        }
    }

    impl ExecutionPlan for FailingProtoExec {
        fn name(&self) -> &'static str {
            "FailingProtoExec"
        }

        fn properties(&self) -> &Arc<PlanProperties> {
            &self.properties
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

        fn with_new_children(
            self: Arc<Self>,
            _children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            Ok(self)
        }

        fn replace_children(
            self: Arc<Self>,
            _children: Vec<Arc<dyn ExecutionPlan>>,
            _: ReplaceChildrenOptions,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            Ok(self)
        }

        fn execute(
            &self,
            _partition: usize,
            _context: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            unimplemented!("test plan only exercises proto serialization")
        }

        fn try_to_proto(
            &self,
            _ctx: &ExecutionPlanEncodeCtx<'_>,
        ) -> Result<Option<PhysicalPlanNode>> {
            plan_err!("{}", self.message)
        }
    }

    #[test]
    fn test_ffi_execution_plan_proto_roundtrip_via_registry() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let child: Arc<dyn ExecutionPlan> =
            Arc::new(BuiltinEmptyExec::new(Arc::clone(&schema)));
        let predicate: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Gt,
            Arc::new(Literal::new(ScalarValue::Int32(Some(42)))),
        ));
        let original = Arc::new(TaggedFilterExec::new(
            "ffi-tag",
            Arc::clone(&predicate),
            child,
        ));
        let foreign = wrap_as_foreign(original)?;

        let bytes = physical_plan_to_bytes(foreign)?;

        let mut config = SessionConfig::new();
        config.update_extension(TaggedFilterExec::register_proto)?;
        let session = SessionContext::new_with_config(config);
        let decoded = physical_plan_from_bytes(&bytes, session.task_ctx().as_ref())?;

        let decoded_exec = decoded
            .downcast_ref::<TaggedFilterExec>()
            .expect("decoded plan must be TaggedFilterExec");
        assert_eq!(decoded_exec.tag, "ffi-tag");
        assert_eq!(
            format!("{}", decoded_exec.predicate),
            format!("{predicate}")
        );
        let decoded_child = decoded_exec
            .input
            .downcast_ref::<BuiltinEmptyExec>()
            .expect("decoded child must be BuiltinEmptyExec");
        assert_eq!(decoded_child.schema(), schema);

        Ok(())
    }

    #[test]
    fn test_ffi_execution_plan_nested_foreign_children_roundtrip() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let leaf: Arc<dyn ExecutionPlan> =
            Arc::new(BuiltinEmptyExec::new(Arc::clone(&schema)));
        let predicate: Arc<dyn PhysicalExpr> = Arc::new(Column::new("a", 0));

        let inner = wrap_as_foreign(Arc::new(TaggedFilterExec::new(
            "inner",
            Arc::clone(&predicate),
            leaf,
        )))?;
        let outer = wrap_as_foreign(Arc::new(TaggedFilterExec::new(
            "outer",
            Arc::clone(&predicate),
            inner,
        )))?;

        let bytes = physical_plan_to_bytes(outer)?;

        let mut config = SessionConfig::new();
        config.update_extension(TaggedFilterExec::register_proto)?;
        let session = SessionContext::new_with_config(config);
        let decoded = physical_plan_from_bytes(&bytes, session.task_ctx().as_ref())?;

        let decoded_outer = decoded
            .downcast_ref::<TaggedFilterExec>()
            .expect("outer must be TaggedFilterExec");
        assert_eq!(decoded_outer.tag, "outer");
        let decoded_inner = decoded_outer
            .input
            .downcast_ref::<TaggedFilterExec>()
            .expect("inner must be TaggedFilterExec");
        assert_eq!(decoded_inner.tag, "inner");
        assert!(decoded_inner.input.is::<BuiltinEmptyExec>());

        Ok(())
    }

    #[test]
    fn test_ffi_execution_plan_try_to_proto_returns_none() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        // `crate::execution_plan::tests::EmptyExec` uses the default
        // `ExecutionPlan::try_to_proto`, which returns `Ok(None)`.
        let plan: Arc<dyn ExecutionPlan> =
            Arc::new(crate::execution_plan::tests::EmptyExec::new(schema));
        let foreign = wrap_as_foreign(plan)?;

        struct PanicEncoder;
        impl ExecutionPlanEncode for PanicEncoder {
            fn encode_plan(
                &self,
                _plan: &Arc<dyn ExecutionPlan>,
            ) -> Result<PhysicalPlanNode> {
                panic!("encode_plan must not be called when plan returns None")
            }

            fn encode_expr(
                &self,
                _expr: &Arc<dyn PhysicalExpr>,
            ) -> Result<PhysicalExprNode> {
                panic!("encode_expr must not be called when plan returns None")
            }

            fn encode_udf(&self, _udf: &ScalarUDF) -> Result<Option<Vec<u8>>> {
                Ok(None)
            }

            fn encode_udaf(&self, _udaf: &AggregateUDF) -> Result<Option<Vec<u8>>> {
                Ok(None)
            }

            fn encode_udwf(&self, _udwf: &WindowUDF) -> Result<Option<Vec<u8>>> {
                Ok(None)
            }
        }

        let encoder = PanicEncoder;
        let ctx = ExecutionPlanEncodeCtx::new(&encoder);
        assert!(foreign.try_to_proto(&ctx)?.is_none());

        // Without a codec or self-serialization, `physical_plan_to_bytes` fails.
        assert!(physical_plan_to_bytes(foreign).is_err());

        Ok(())
    }

    #[test]
    fn test_ffi_execution_plan_try_to_proto_propagates_error() -> Result<()> {
        let failing: Arc<dyn ExecutionPlan> =
            Arc::new(FailingProtoExec::new("provider encode failure"));
        let foreign = wrap_as_foreign(failing)?;

        let err = physical_plan_to_bytes(foreign)
            .expect_err("provider error must propagate across FFI");
        assert!(
            err.to_string().contains("provider encode failure"),
            "unexpected error: {err}"
        );

        Ok(())
    }

    #[test]
    fn test_ffi_execution_plan_try_to_proto_propagates_child_error() -> Result<()> {
        let failing_child: Arc<dyn ExecutionPlan> =
            Arc::new(FailingProtoExec::new("child encode failure"));
        let predicate: Arc<dyn PhysicalExpr> =
            Arc::new(Literal::new(ScalarValue::Int32(Some(1))));
        let parent = wrap_as_foreign(Arc::new(TaggedFilterExec::new(
            "parent",
            predicate,
            failing_child,
        )))?;

        let err = physical_plan_to_bytes(parent)
            .expect_err("child encode error must propagate back across FFI");
        assert!(
            err.to_string().contains("child encode failure"),
            "unexpected error: {err}"
        );

        Ok(())
    }
}
