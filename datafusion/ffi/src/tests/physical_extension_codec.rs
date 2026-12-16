// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! An extension plan and codec for the cross-library integration test.
//!
//! That test loads them from `datafusion-ffi-integration-tests`'s cdylib,
//! which links this crate, so they have to be reachable from here.

use std::sync::Arc;

use arrow::array::RecordBatch;
use arrow_schema::{Field, Schema};
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::{Result, exec_err, internal_datafusion_err};
use datafusion_execution::TaskContext;
use datafusion_physical_expr::EquivalenceProperties;
use datafusion_physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion_physical_plan::stream::RecordBatchStreamAdapter;
use datafusion_physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning,
    PhysicalExpr, PlanProperties, ReplaceChildrenOptions, SendableRecordBatchStream,
    apply_expression_roots,
};
use datafusion_proto::physical_plan::{
    PhysicalExtensionCodec, PhysicalPlanDecodeContext, PhysicalProtoConverterExtension,
};
use datafusion_proto::protobuf::PhysicalExprNode;
use prost::Message;

/// An extension plan carrying a single physical expression, so its codec
/// has to decode that expression itself. Executing it emits the
/// expression's value as a one-row batch, which is how the test reads it
/// back.
#[derive(Debug)]
pub struct ScalarSubqueryExprExec {
    expr: Arc<dyn PhysicalExpr>,
    child: Arc<dyn ExecutionPlan>,
    properties: Arc<PlanProperties>,
}

impl ScalarSubqueryExprExec {
    pub fn new(expr: Arc<dyn PhysicalExpr>, child: Arc<dyn ExecutionPlan>) -> Self {
        let field = expr
            .return_field(child.schema().as_ref())
            .expect("ScalarSubqueryExpr always returns a field");
        let schema = Arc::new(Schema::new(vec![Field::new(
            field.name(),
            field.data_type().clone(),
            field.is_nullable(),
        )]));
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Self {
            expr,
            child,
            properties,
        }
    }
}

impl DisplayAs for ScalarSubqueryExprExec {
    fn fmt_as(
        &self,
        _t: DisplayFormatType,
        f: &mut std::fmt::Formatter,
    ) -> std::fmt::Result {
        write!(f, "ScalarSubqueryExprExec")
    }
}

impl ExecutionPlan for ScalarSubqueryExprExec {
    fn name(&self) -> &str {
        "ScalarSubqueryExprExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.child]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        apply_expression_roots(std::slice::from_ref(&self.expr), f)
    }

    fn replace_children(
        self: Arc<Self>,
        _: Vec<Arc<dyn ExecutionPlan>>,
        _: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        unreachable!()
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

    /// `ScalarSubqueryExpr::evaluate` ignores its batch argument - it
    /// only reads its own cached result - so this evaluates it directly
    /// rather than pulling a batch from `child`, and always emits
    /// exactly one row regardless of what `child` would have produced.
    fn execute(
        &self,
        _partition: usize,
        _context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let schema = self.properties.eq_properties.schema();
        let empty_batch = RecordBatch::new_empty(self.child.schema());
        let value = self.expr.evaluate(&empty_batch)?;
        let array = value.into_array(1)?;
        let batch = RecordBatch::try_new(Arc::clone(schema), vec![array])?;
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(schema),
            futures::stream::once(async move { Ok(batch) }),
        )))
    }
}

#[derive(Clone, PartialEq, Message)]
struct ScalarSubqueryExprExecProto {
    #[prost(message, optional, tag = "1")]
    expr: Option<PhysicalExprNode>,
}

/// Decodes [`ScalarSubqueryExprExec`] through `try_decode_with_ctx`,
/// passing the decode context on to its expression. `try_decode` fails so
/// a caller that drops the context (by routing through the plain
/// `try_decode` FFI entry point instead of `try_decode_with_ctx`) is
/// caught by callers of this codec.
#[derive(Debug)]
pub struct ScalarSubqueryExprExecCodec;

impl PhysicalExtensionCodec for ScalarSubqueryExprExecCodec {
    fn try_decode(
        &self,
        _buf: &[u8],
        _inputs: &[Arc<dyn ExecutionPlan>],
        _ctx: &TaskContext,
        _proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        exec_err!("ScalarSubqueryExprExecCodec decodes through try_decode_with_ctx")
    }

    fn try_decode_with_ctx(
        &self,
        buf: &[u8],
        inputs: &[Arc<dyn ExecutionPlan>],
        ctx: &PhysicalPlanDecodeContext<'_>,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let proto = ScalarSubqueryExprExecProto::decode(buf).map_err(|e| {
            internal_datafusion_err!("failed to decode ScalarSubqueryExprExec: {e}")
        })?;
        let expr_proto = proto.expr.ok_or_else(|| {
            internal_datafusion_err!("ScalarSubqueryExprExec is missing its expr")
        })?;
        let schema = inputs[0].schema();
        let expr = proto_converter.proto_to_physical_expr(&expr_proto, &schema, ctx)?;
        Ok(Arc::new(ScalarSubqueryExprExec::new(
            expr,
            Arc::clone(&inputs[0]),
        )))
    }

    fn try_encode(
        &self,
        node: Arc<dyn ExecutionPlan>,
        buf: &mut Vec<u8>,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<()> {
        let exec = node
            .downcast_ref::<ScalarSubqueryExprExec>()
            .ok_or_else(|| internal_datafusion_err!("expected ScalarSubqueryExprExec"))?;
        let proto = ScalarSubqueryExprExecProto {
            expr: Some(proto_converter.physical_expr_to_proto(&exec.expr, self)?),
        };
        proto.encode(buf).map_err(|e| {
            internal_datafusion_err!("failed to encode ScalarSubqueryExprExec: {e}")
        })
    }
}
