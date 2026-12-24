// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! FFI wrappers for registering decoders in a host [`ProtoDecoderRegistry`].
//!
//! A dynamically loaded plugin registers its extension decoders into a host
//! session by receiving `&mut FFI_ProtoDecoderRegistry` from the host's
//! [`FFI_ProtoDecoderRegistry::with_registry`] call:
//!
//! ```rust,ignore
//! #[unsafe(no_mangle)]
//! pub extern "C" fn register_decoders(
//!     registry: &mut FFI_ProtoDecoderRegistry,
//! ) -> FFI_Result<()> {
//!     sresult!(registry.register_plan_proto::<MyExec>(None))
//! }
//! ```
//!
//! The host passes a mutable borrow of its [`ProtoDecoderRegistry`] into
//! [`FFI_ProtoDecoderRegistry::with_registry`]. Each decoder handle transfers
//! ownership to the host registry, and the host drops it through its `release`
//! function pointer when the registry is dropped.

use std::any::Any;
use std::ffi::c_void;
use std::sync::Arc;

use arrow::datatypes::Schema;
use arrow::ffi::FFI_ArrowSchema;
use datafusion_common::{Result, internal_datafusion_err, not_impl_err};
use datafusion_execution::TaskContext;
use datafusion_execution::proto::{
    AggregateUdfFromProto, FunctionDecodeCtx, ScalarUdfFromProto, WindowUdfFromProto,
    register_aggregate_udf_decoder, register_scalar_udf_decoder,
    register_window_udf_decoder,
};
use datafusion_expr::physical_planning_context::ScalarSubqueryResults;
use datafusion_expr::{
    AggregateUDF, AggregateUDFImpl, ScalarUDF, ScalarUDFImpl, WindowUDF, WindowUDFImpl,
};
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::proto::{
    ExtensionExprFromProto, PhysicalExprDecodeCtx, register_physical_expr_decoder,
};
use datafusion_physical_expr_common::physical_expr::proto_decode::PhysicalExprDecode;
use datafusion_physical_plan::ExecutionPlan;
use datafusion_physical_plan::materialized_cte::MaterializedCteBuffer;
use datafusion_physical_plan::proto::{
    ExecutionPlanDecode, ExecutionPlanDecodeCtx, ExtensionPlanFromProto,
    register_execution_plan_decoder,
};
use datafusion_proto_models::ProtoDecoderRegistry;
use datafusion_proto_models::protobuf::{PhysicalExprNode, PhysicalPlanNode};
use prost::Message;
use stabby::slice::Slice as SSlice;
use stabby::str::Str as SStr;
use tokio::runtime::Handle;

use crate::arrow_wrappers::WrappedSchema;
use crate::execution::FFI_TaskContext;
use crate::execution_plan::FFI_ExecutionPlan;
use crate::physical_expr::FFI_PhysicalExpr;
use crate::udaf::FFI_AggregateUDF;
use crate::udf::FFI_ScalarUDF;
use crate::udwf::FFI_WindowUDF;
use crate::util::{FFI_Option, FFI_Result};
use crate::{df_result, sresult, sresult_return};

fn clone_task_ctx(ctx: &TaskContext) -> Arc<TaskContext> {
    Arc::new(TaskContext::new(
        ctx.task_id(),
        ctx.session_id(),
        ctx.session_config().clone(),
        ctx.scalar_functions().clone(),
        ctx.higher_order_functions().clone(),
        ctx.aggregate_functions().clone(),
        ctx.window_functions().clone(),
        ctx.runtime_env(),
    ))
}

// ---------------------------------------------------------------------------
// FFI Decode Contexts (scoped borrows valid for a single decode call)
// ---------------------------------------------------------------------------

/// Borrowed FFI handle to a host [`PhysicalExprDecodeCtx`].
///
/// This struct is valid only for the duration of a single
/// [`FFI_PhysicalExprDecoder`] invocation. Do not store references to it
/// beyond that call.
#[repr(C)]
#[derive(Debug)]
pub struct FFI_PhysicalExprDecodeCtx {
    /// Return the input schema bound to this decode context.
    pub schema: unsafe extern "C" fn(&Self) -> FFI_Result<WrappedSchema>,

    /// Decode a prost-encoded [`PhysicalExprNode`] using the host decoder.
    pub decode_expr: unsafe extern "C" fn(
        &Self,
        node_bytes: SSlice<u8>,
    ) -> FFI_Result<FFI_PhysicalExpr>,

    /// Return the decoding session's [`TaskContext`], if available.
    pub task_ctx: unsafe extern "C" fn(&Self) -> FFI_Option<FFI_TaskContext>,

    /// Host-owned pointer to `&PhysicalExprDecodeCtx`.
    pub private_data: *const c_void,
}

impl FFI_PhysicalExprDecodeCtx {
    fn from_host(ctx: &PhysicalExprDecodeCtx<'_>) -> Self {
        Self {
            schema: expr_ctx_schema_wrapper,
            decode_expr: expr_ctx_decode_expr_wrapper,
            task_ctx: expr_ctx_task_ctx_wrapper,
            private_data: std::ptr::from_ref(ctx).cast::<c_void>(),
        }
    }

    unsafe fn host_ctx(&self) -> &PhysicalExprDecodeCtx<'_> {
        unsafe { &*self.private_data.cast::<PhysicalExprDecodeCtx<'_>>() }
    }
}

unsafe extern "C" fn expr_ctx_schema_wrapper(
    ctx: &FFI_PhysicalExprDecodeCtx,
) -> FFI_Result<WrappedSchema> {
    let host_ctx = unsafe { ctx.host_ctx() };
    let ffi_schema = sresult_return!(FFI_ArrowSchema::try_from(host_ctx.schema()));
    FFI_Result::Ok(WrappedSchema(ffi_schema))
}

unsafe extern "C" fn expr_ctx_decode_expr_wrapper(
    ctx: &FFI_PhysicalExprDecodeCtx,
    node_bytes: SSlice<u8>,
) -> FFI_Result<FFI_PhysicalExpr> {
    let host_ctx = unsafe { ctx.host_ctx() };
    let node = sresult_return!(PhysicalExprNode::decode(node_bytes.as_ref()).map_err(
        |e| internal_datafusion_err!("Failed to decode PhysicalExprNode bytes: {e}")
    ));
    let expr = sresult_return!(host_ctx.decode(&node));
    FFI_Result::Ok(FFI_PhysicalExpr::from(expr))
}

unsafe extern "C" fn expr_ctx_task_ctx_wrapper(
    ctx: &FFI_PhysicalExprDecodeCtx,
) -> FFI_Option<FFI_TaskContext> {
    let host_ctx = unsafe { ctx.host_ctx() };
    match host_ctx.session::<TaskContext>() {
        Some(tc) => FFI_Option::Some(FFI_TaskContext::from(clone_task_ctx(tc))),
        None => FFI_Option::None,
    }
}

struct ForeignPhysicalExprDecode<'a> {
    ctx: &'a FFI_PhysicalExprDecodeCtx,
    task_ctx: Option<Arc<TaskContext>>,
}

impl PhysicalExprDecode for ForeignPhysicalExprDecode<'_> {
    fn decode(
        &self,
        node: &PhysicalExprNode,
        _schema: &Schema,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        let bytes = node.encode_to_vec();
        let ffi_expr = df_result!(unsafe {
            (self.ctx.decode_expr)(self.ctx, bytes.as_slice().into())
        })?;
        Ok((&ffi_expr).into())
    }

    fn session(&self) -> Option<&dyn Any> {
        self.task_ctx.as_deref().map(|tc| tc as &dyn Any)
    }
}

/// Borrowed FFI handle to a host [`ExecutionPlanDecodeCtx`].
///
/// This struct is valid only for the duration of a single
/// [`FFI_ExecutionPlanDecoder`] invocation. Do not store references to it
/// beyond that call.
#[repr(C)]
#[derive(Debug)]
pub struct FFI_ExecutionPlanDecodeCtx {
    /// Decode a prost-encoded child [`PhysicalPlanNode`] using the host decoder.
    pub decode_plan: unsafe extern "C" fn(
        &Self,
        node_bytes: SSlice<u8>,
    ) -> FFI_Result<FFI_ExecutionPlan>,

    /// Decode a prost-encoded [`PhysicalExprNode`] against `input_schema`.
    pub decode_expr: unsafe extern "C" fn(
        &Self,
        node_bytes: SSlice<u8>,
        input_schema: WrappedSchema,
    ) -> FFI_Result<FFI_PhysicalExpr>,

    /// Return the decoding session's [`TaskContext`].
    pub task_ctx: unsafe extern "C" fn(&Self) -> FFI_TaskContext,

    /// Decode a scalar UDF by name and optional payload.
    pub decode_udf: unsafe extern "C" fn(
        &Self,
        name: SStr,
        payload: FFI_Option<SSlice<u8>>,
    ) -> FFI_Result<FFI_ScalarUDF>,

    /// Decode an aggregate UDF by name and optional payload.
    pub decode_udaf: unsafe extern "C" fn(
        &Self,
        name: SStr,
        payload: FFI_Option<SSlice<u8>>,
    ) -> FFI_Result<FFI_AggregateUDF>,

    /// Decode a window UDF by name and optional payload.
    pub decode_udwf: unsafe extern "C" fn(
        &Self,
        name: SStr,
        payload: FFI_Option<SSlice<u8>>,
    ) -> FFI_Result<FFI_WindowUDF>,

    /// Host-owned pointer to `&ExecutionPlanDecodeCtx`.
    pub private_data: *const c_void,
}

impl FFI_ExecutionPlanDecodeCtx {
    fn from_host(ctx: &ExecutionPlanDecodeCtx<'_>) -> Self {
        Self {
            decode_plan: plan_ctx_decode_plan_wrapper,
            decode_expr: plan_ctx_decode_expr_wrapper,
            task_ctx: plan_ctx_task_ctx_wrapper,
            decode_udf: plan_ctx_decode_udf_wrapper,
            decode_udaf: plan_ctx_decode_udaf_wrapper,
            decode_udwf: plan_ctx_decode_udwf_wrapper,
            private_data: std::ptr::from_ref(ctx).cast::<c_void>(),
        }
    }

    unsafe fn host_ctx(&self) -> &ExecutionPlanDecodeCtx<'_> {
        unsafe { &*self.private_data.cast::<ExecutionPlanDecodeCtx<'_>>() }
    }
}

unsafe extern "C" fn plan_ctx_decode_plan_wrapper(
    ctx: &FFI_ExecutionPlanDecodeCtx,
    node_bytes: SSlice<u8>,
) -> FFI_Result<FFI_ExecutionPlan> {
    let host_ctx = unsafe { ctx.host_ctx() };
    let node = sresult_return!(PhysicalPlanNode::decode(node_bytes.as_ref()).map_err(
        |e| internal_datafusion_err!("Failed to decode PhysicalPlanNode bytes: {e}")
    ));
    let plan = sresult_return!(host_ctx.decode_child(&node));
    FFI_Result::Ok(FFI_ExecutionPlan::new(plan, Handle::try_current().ok()))
}

unsafe extern "C" fn plan_ctx_decode_expr_wrapper(
    ctx: &FFI_ExecutionPlanDecodeCtx,
    node_bytes: SSlice<u8>,
    input_schema: WrappedSchema,
) -> FFI_Result<FFI_PhysicalExpr> {
    let host_ctx = unsafe { ctx.host_ctx() };
    let node = sresult_return!(PhysicalExprNode::decode(node_bytes.as_ref()).map_err(
        |e| internal_datafusion_err!("Failed to decode PhysicalExprNode bytes: {e}")
    ));
    let schema = sresult_return!(Schema::try_from(&input_schema.0));
    let expr = sresult_return!(host_ctx.decode_expr(&node, &schema));
    FFI_Result::Ok(FFI_PhysicalExpr::from(expr))
}

unsafe extern "C" fn plan_ctx_task_ctx_wrapper(
    ctx: &FFI_ExecutionPlanDecodeCtx,
) -> FFI_TaskContext {
    let host_ctx = unsafe { ctx.host_ctx() };
    FFI_TaskContext::from(clone_task_ctx(host_ctx.task_ctx()))
}

unsafe extern "C" fn plan_ctx_decode_udf_wrapper(
    ctx: &FFI_ExecutionPlanDecodeCtx,
    name: SStr,
    payload: FFI_Option<SSlice<u8>>,
) -> FFI_Result<FFI_ScalarUDF> {
    let host_ctx = unsafe { ctx.host_ctx() };
    let payload: Option<SSlice<u8>> = payload.into();
    let udf = sresult_return!(
        host_ctx.decode_udf(name.as_str(), payload.as_ref().map(|s| s.as_ref()))
    );
    FFI_Result::Ok(FFI_ScalarUDF::from(udf))
}

unsafe extern "C" fn plan_ctx_decode_udaf_wrapper(
    ctx: &FFI_ExecutionPlanDecodeCtx,
    name: SStr,
    payload: FFI_Option<SSlice<u8>>,
) -> FFI_Result<FFI_AggregateUDF> {
    let host_ctx = unsafe { ctx.host_ctx() };
    let payload: Option<SSlice<u8>> = payload.into();
    let udaf = sresult_return!(
        host_ctx.decode_udaf(name.as_str(), payload.as_ref().map(|s| s.as_ref()))
    );
    FFI_Result::Ok(FFI_AggregateUDF::from(udaf))
}

unsafe extern "C" fn plan_ctx_decode_udwf_wrapper(
    ctx: &FFI_ExecutionPlanDecodeCtx,
    name: SStr,
    payload: FFI_Option<SSlice<u8>>,
) -> FFI_Result<FFI_WindowUDF> {
    let host_ctx = unsafe { ctx.host_ctx() };
    let payload: Option<SSlice<u8>> = payload.into();
    let udwf = sresult_return!(
        host_ctx.decode_udwf(name.as_str(), payload.as_ref().map(|s| s.as_ref()))
    );
    FFI_Result::Ok(FFI_WindowUDF::from(udwf))
}

struct ForeignExecutionPlanDecode<'a> {
    ctx: &'a FFI_ExecutionPlanDecodeCtx,
    task_ctx: Arc<TaskContext>,
}

impl ExecutionPlanDecode for ForeignExecutionPlanDecode<'_> {
    fn decode_plan(&self, node: &PhysicalPlanNode) -> Result<Arc<dyn ExecutionPlan>> {
        let bytes = node.encode_to_vec();
        let ffi_plan = df_result!(unsafe {
            (self.ctx.decode_plan)(self.ctx, bytes.as_slice().into())
        })?;
        (&ffi_plan).try_into()
    }

    fn decode_plan_with_scalar_subquery_results(
        &self,
        _node: &PhysicalPlanNode,
        _results: ScalarSubqueryResults,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        not_impl_err!(
            "decode_plan_with_scalar_subquery_results is not supported across FFI"
        )
    }

    fn decode_expr(
        &self,
        node: &PhysicalExprNode,
        input_schema: &Schema,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        let bytes = node.encode_to_vec();
        let ffi_schema = WrappedSchema(FFI_ArrowSchema::try_from(input_schema)?);
        let ffi_expr = df_result!(unsafe {
            (self.ctx.decode_expr)(self.ctx, bytes.as_slice().into(), ffi_schema)
        })?;
        Ok((&ffi_expr).into())
    }

    fn task_ctx(&self) -> &TaskContext {
        self.task_ctx.as_ref()
    }

    fn decode_udf(&self, name: &str, payload: Option<&[u8]>) -> Result<Arc<ScalarUDF>> {
        let ffi_payload: FFI_Option<SSlice<u8>> = payload.map(Into::into).into();
        let ffi_udf = df_result!(unsafe {
            (self.ctx.decode_udf)(self.ctx, name.into(), ffi_payload)
        })?;
        let udf_impl: Arc<dyn ScalarUDFImpl> = (&ffi_udf).into();
        Ok(Arc::new(ScalarUDF::new_from_shared_impl(udf_impl)))
    }

    fn decode_udaf(
        &self,
        name: &str,
        payload: Option<&[u8]>,
    ) -> Result<Arc<AggregateUDF>> {
        let ffi_payload: FFI_Option<SSlice<u8>> = payload.map(Into::into).into();
        let ffi_udaf = df_result!(unsafe {
            (self.ctx.decode_udaf)(self.ctx, name.into(), ffi_payload)
        })?;
        let udaf_impl: Arc<dyn AggregateUDFImpl> = (&ffi_udaf).into();
        Ok(Arc::new(AggregateUDF::new_from_shared_impl(udaf_impl)))
    }

    fn decode_udwf(&self, name: &str, payload: Option<&[u8]>) -> Result<Arc<WindowUDF>> {
        let ffi_payload: FFI_Option<SSlice<u8>> = payload.map(Into::into).into();
        let ffi_udwf = df_result!(unsafe {
            (self.ctx.decode_udwf)(self.ctx, name.into(), ffi_payload)
        })?;
        let udwf_impl: Arc<dyn WindowUDFImpl> = (&ffi_udwf).into();
        Ok(Arc::new(WindowUDF::new_from_shared_impl(udwf_impl)))
    }

    fn materialized_cte_buffer(
        &self,
        _encoded_id: u64,
        _name: &str,
    ) -> Result<Arc<MaterializedCteBuffer>> {
        not_impl_err!("materialized_cte_buffer is not supported across FFI")
    }
}

/// Borrowed FFI handle to a host [`FunctionDecodeCtx`].
///
/// This struct is valid only for the duration of a single FFI function decoder
/// invocation. Do not store references to it beyond that call.
#[repr(C)]
#[derive(Debug)]
pub struct FFI_FunctionDecodeCtx {
    /// Return the decoding session's [`TaskContext`].
    pub task_ctx: unsafe extern "C" fn(&Self) -> FFI_TaskContext,

    /// Decode a nested self-encoded scalar UDF by `type_name` and `payload`.
    pub decode_scalar_udf: unsafe extern "C" fn(
        &Self,
        type_name: SStr,
        payload: SSlice<u8>,
    ) -> FFI_Result<FFI_ScalarUDF>,

    /// Decode a nested self-encoded aggregate UDF by `type_name` and `payload`.
    pub decode_aggregate_udf: unsafe extern "C" fn(
        &Self,
        type_name: SStr,
        payload: SSlice<u8>,
    ) -> FFI_Result<FFI_AggregateUDF>,

    /// Decode a nested self-encoded window UDF by `type_name` and `payload`.
    pub decode_window_udf: unsafe extern "C" fn(
        &Self,
        type_name: SStr,
        payload: SSlice<u8>,
    ) -> FFI_Result<FFI_WindowUDF>,

    /// Host-owned pointer to `&FunctionDecodeCtx`.
    pub private_data: *const c_void,
}

impl FFI_FunctionDecodeCtx {
    fn from_host(ctx: &FunctionDecodeCtx<'_>) -> Self {
        Self {
            task_ctx: fn_ctx_task_ctx_wrapper,
            decode_scalar_udf: fn_ctx_decode_scalar_udf_wrapper,
            decode_aggregate_udf: fn_ctx_decode_aggregate_udf_wrapper,
            decode_window_udf: fn_ctx_decode_window_udf_wrapper,
            private_data: std::ptr::from_ref(ctx).cast::<c_void>(),
        }
    }

    unsafe fn host_ctx(&self) -> &FunctionDecodeCtx<'_> {
        unsafe { &*self.private_data.cast::<FunctionDecodeCtx<'_>>() }
    }
}

unsafe extern "C" fn fn_ctx_task_ctx_wrapper(
    ctx: &FFI_FunctionDecodeCtx,
) -> FFI_TaskContext {
    let host_ctx = unsafe { ctx.host_ctx() };
    FFI_TaskContext::from(clone_task_ctx(host_ctx.task_ctx()))
}

unsafe extern "C" fn fn_ctx_decode_scalar_udf_wrapper(
    ctx: &FFI_FunctionDecodeCtx,
    type_name: SStr,
    payload: SSlice<u8>,
) -> FFI_Result<FFI_ScalarUDF> {
    let host_ctx = unsafe { ctx.host_ctx() };
    let udf =
        sresult_return!(host_ctx.decode_scalar_udf(type_name.as_str(), payload.as_ref()));
    FFI_Result::Ok(FFI_ScalarUDF::from(udf))
}

unsafe extern "C" fn fn_ctx_decode_aggregate_udf_wrapper(
    ctx: &FFI_FunctionDecodeCtx,
    type_name: SStr,
    payload: SSlice<u8>,
) -> FFI_Result<FFI_AggregateUDF> {
    let host_ctx = unsafe { ctx.host_ctx() };
    let udaf = sresult_return!(
        host_ctx.decode_aggregate_udf(type_name.as_str(), payload.as_ref())
    );
    FFI_Result::Ok(FFI_AggregateUDF::from(udaf))
}

unsafe extern "C" fn fn_ctx_decode_window_udf_wrapper(
    ctx: &FFI_FunctionDecodeCtx,
    type_name: SStr,
    payload: SSlice<u8>,
) -> FFI_Result<FFI_WindowUDF> {
    let host_ctx = unsafe { ctx.host_ctx() };
    let udwf =
        sresult_return!(host_ctx.decode_window_udf(type_name.as_str(), payload.as_ref()));
    FFI_Result::Ok(FFI_WindowUDF::from(udwf))
}

// ---------------------------------------------------------------------------
// Owned FFI Decoder Handles
// ---------------------------------------------------------------------------

type BoxedPlanDecoderFn = Box<
    dyn Fn(
            &PhysicalPlanNode,
            &ExecutionPlanDecodeCtx<'_>,
        ) -> Result<Arc<dyn ExecutionPlan>>
        + Send
        + Sync,
>;

struct ExecutionPlanDecoderPrivateData {
    decoder: BoxedPlanDecoderFn,
    runtime: Option<Handle>,
}

/// Owned FFI handle for an extension [`ExecutionPlan`] decoder.
#[repr(C)]
#[derive(Debug)]
pub struct FFI_ExecutionPlanDecoder {
    /// Decode prost-encoded [`PhysicalPlanNode`] bytes into an [`FFI_ExecutionPlan`].
    pub decode: unsafe extern "C" fn(
        &Self,
        node_bytes: SSlice<u8>,
        ctx: &FFI_ExecutionPlanDecodeCtx,
    ) -> FFI_Result<FFI_ExecutionPlan>,

    /// Release `private_data` when this decoder is dropped.
    pub release: unsafe extern "C" fn(&mut Self),

    /// Return the major DataFusion version number of the library that built this decoder.
    pub version: unsafe extern "C" fn() -> u64,

    /// Plugin-owned private state.
    pub private_data: *mut c_void,

    /// Identifies the library that built this decoder for idempotent
    /// re-registration.
    pub library_marker_id: extern "C" fn() -> usize,
}

unsafe impl Send for FFI_ExecutionPlanDecoder {}
unsafe impl Sync for FFI_ExecutionPlanDecoder {}

impl Drop for FFI_ExecutionPlanDecoder {
    fn drop(&mut self) {
        unsafe { (self.release)(self) }
    }
}

unsafe extern "C" fn decode_plan_wrapper(
    decoder: &FFI_ExecutionPlanDecoder,
    node_bytes: SSlice<u8>,
    ctx: &FFI_ExecutionPlanDecodeCtx,
) -> FFI_Result<FFI_ExecutionPlan> {
    let private_data = unsafe {
        &*decoder
            .private_data
            .cast::<ExecutionPlanDecoderPrivateData>()
    };
    let node = sresult_return!(PhysicalPlanNode::decode(node_bytes.as_ref()).map_err(
        |e| internal_datafusion_err!("Failed to decode PhysicalPlanNode bytes: {e}")
    ));
    let task_ctx: Arc<TaskContext> = unsafe { (ctx.task_ctx)(ctx) }.into();
    let adapter = ForeignExecutionPlanDecode { ctx, task_ctx };
    let decode_ctx = ExecutionPlanDecodeCtx::new(&adapter);
    let plan = sresult_return!((private_data.decoder)(&node, &decode_ctx));
    FFI_Result::Ok(FFI_ExecutionPlan::new(plan, private_data.runtime.clone()))
}

unsafe extern "C" fn release_plan_decoder(decoder: &mut FFI_ExecutionPlanDecoder) {
    unsafe {
        drop(Box::from_raw(
            decoder
                .private_data
                .cast::<ExecutionPlanDecoderPrivateData>(),
        ));
    }
}

impl FFI_ExecutionPlanDecoder {
    /// Create an FFI decoder for a static [`ExtensionPlanFromProto`] type `T`.
    pub fn new<T: ExtensionPlanFromProto>(runtime: Option<Handle>) -> Self {
        Self::new_from_fn(T::try_from_proto, runtime)
    }

    /// Create an FFI decoder from a Rust closure or function.
    pub fn new_from_fn<F>(decoder: F, runtime: Option<Handle>) -> Self
    where
        F: Fn(
                &PhysicalPlanNode,
                &ExecutionPlanDecodeCtx<'_>,
            ) -> Result<Arc<dyn ExecutionPlan>>
            + Send
            + Sync
            + 'static,
    {
        let private_data = Box::new(ExecutionPlanDecoderPrivateData {
            decoder: Box::new(decoder),
            runtime,
        });
        Self {
            decode: decode_plan_wrapper,
            release: release_plan_decoder,
            version: crate::version,
            private_data: Box::into_raw(private_data).cast::<c_void>(),
            library_marker_id: crate::get_library_marker_id,
        }
    }
}

type BoxedExprDecoderFn = Box<
    dyn Fn(&PhysicalExprNode, &PhysicalExprDecodeCtx<'_>) -> Result<Arc<dyn PhysicalExpr>>
        + Send
        + Sync,
>;

struct PhysicalExprDecoderPrivateData {
    decoder: BoxedExprDecoderFn,
}

/// Owned FFI handle for an extension [`PhysicalExpr`] decoder.
#[repr(C)]
#[derive(Debug)]
pub struct FFI_PhysicalExprDecoder {
    /// Decode prost-encoded [`PhysicalExprNode`] bytes into an [`FFI_PhysicalExpr`].
    pub decode: unsafe extern "C" fn(
        &Self,
        node_bytes: SSlice<u8>,
        ctx: &FFI_PhysicalExprDecodeCtx,
    ) -> FFI_Result<FFI_PhysicalExpr>,

    /// Release `private_data` when this decoder is dropped.
    pub release: unsafe extern "C" fn(&mut Self),

    /// Return the major DataFusion version number of the library that built this decoder.
    pub version: unsafe extern "C" fn() -> u64,

    /// Plugin-owned private state.
    pub private_data: *mut c_void,

    /// Identifies the library that built this decoder for idempotent
    /// re-registration.
    pub library_marker_id: extern "C" fn() -> usize,
}

unsafe impl Send for FFI_PhysicalExprDecoder {}
unsafe impl Sync for FFI_PhysicalExprDecoder {}

impl Drop for FFI_PhysicalExprDecoder {
    fn drop(&mut self) {
        unsafe { (self.release)(self) }
    }
}

unsafe extern "C" fn decode_expr_wrapper(
    decoder: &FFI_PhysicalExprDecoder,
    node_bytes: SSlice<u8>,
    ctx: &FFI_PhysicalExprDecodeCtx,
) -> FFI_Result<FFI_PhysicalExpr> {
    let private_data = unsafe {
        &*decoder
            .private_data
            .cast::<PhysicalExprDecoderPrivateData>()
    };
    let node = sresult_return!(PhysicalExprNode::decode(node_bytes.as_ref()).map_err(
        |e| internal_datafusion_err!("Failed to decode PhysicalExprNode bytes: {e}")
    ));
    let wrapped_schema = sresult_return!(df_result!(unsafe { (ctx.schema)(ctx) }));
    let schema = sresult_return!(Schema::try_from(&wrapped_schema.0));
    let task_ctx: Option<FFI_TaskContext> = unsafe { (ctx.task_ctx)(ctx) }.into();
    let task_ctx = task_ctx.map(Arc::<TaskContext>::from);
    let adapter = ForeignPhysicalExprDecode { ctx, task_ctx };
    let decode_ctx = PhysicalExprDecodeCtx::new(&schema, &adapter);
    let expr = sresult_return!((private_data.decoder)(&node, &decode_ctx));
    FFI_Result::Ok(FFI_PhysicalExpr::from(expr))
}

unsafe extern "C" fn release_expr_decoder(decoder: &mut FFI_PhysicalExprDecoder) {
    unsafe {
        drop(Box::from_raw(
            decoder
                .private_data
                .cast::<PhysicalExprDecoderPrivateData>(),
        ));
    }
}

impl FFI_PhysicalExprDecoder {
    /// Create an FFI decoder for a static [`ExtensionExprFromProto`] type `T`.
    pub fn new<T: ExtensionExprFromProto>() -> Self {
        Self::new_from_fn(T::try_from_proto)
    }

    /// Create an FFI decoder from a Rust closure or function.
    pub fn new_from_fn<F>(decoder: F) -> Self
    where
        F: Fn(
                &PhysicalExprNode,
                &PhysicalExprDecodeCtx<'_>,
            ) -> Result<Arc<dyn PhysicalExpr>>
            + Send
            + Sync
            + 'static,
    {
        let private_data = Box::new(PhysicalExprDecoderPrivateData {
            decoder: Box::new(decoder),
        });
        Self {
            decode: decode_expr_wrapper,
            release: release_expr_decoder,
            version: crate::version,
            private_data: Box::into_raw(private_data).cast::<c_void>(),
            library_marker_id: crate::get_library_marker_id,
        }
    }
}

macro_rules! define_ffi_udf_decoder {
    (
        $(#[$struct_doc:meta])*
        struct $ffi_decoder:ident,
        private_data: $private_data:ident,
        decode_fn: $decode_wrapper:ident,
        release_fn: $release_wrapper:ident,
        from_proto_trait: $from_proto:ident,
        rust_udf: $rust_udf:ident,
        ffi_udf: $ffi_udf:ident
    ) => {
        struct $private_data {
            decoder: Box<
                dyn Fn(&[u8], &FunctionDecodeCtx<'_>) -> Result<Arc<$rust_udf>>
                    + Send
                    + Sync,
            >,
        }

        $(#[$struct_doc])*
        #[repr(C)]
        #[derive(Debug)]
        pub struct $ffi_decoder {
            /// Decode payload bytes into the FFI UDF handle.
            pub decode: unsafe extern "C" fn(
                &Self,
                payload: SSlice<u8>,
                ctx: &FFI_FunctionDecodeCtx,
            ) -> FFI_Result<$ffi_udf>,

            /// Release `private_data` when this decoder is dropped.
            pub release: unsafe extern "C" fn(&mut Self),

            /// Return the major DataFusion version number of the library that built this decoder.
            pub version: unsafe extern "C" fn() -> u64,

            /// Plugin-owned private state.
            pub private_data: *mut c_void,

            /// Identifies the library that built this decoder for idempotent
            /// re-registration.
            pub library_marker_id: extern "C" fn() -> usize,
        }

        unsafe impl Send for $ffi_decoder {}
        unsafe impl Sync for $ffi_decoder {}

        impl Drop for $ffi_decoder {
            fn drop(&mut self) {
                unsafe { (self.release)(self) }
            }
        }

        unsafe extern "C" fn $decode_wrapper(
            decoder: &$ffi_decoder,
            payload: SSlice<u8>,
            ctx: &FFI_FunctionDecodeCtx,
        ) -> FFI_Result<$ffi_udf> {
            let private_data = unsafe { &*decoder.private_data.cast::<$private_data>() };
            let task_ctx: Arc<TaskContext> = unsafe { (ctx.task_ctx)(ctx) }.into();
            let decode_ctx = FunctionDecodeCtx::new(task_ctx.as_ref());
            let udf = sresult_return!((private_data.decoder)(payload.as_ref(), &decode_ctx));
            FFI_Result::Ok($ffi_udf::from(udf))
        }

        unsafe extern "C" fn $release_wrapper(decoder: &mut $ffi_decoder) {
            unsafe {
                drop(Box::from_raw(decoder.private_data.cast::<$private_data>()));
            }
        }

        impl $ffi_decoder {
            /// Create an FFI decoder for a static type `T`.
            pub fn new<T: $from_proto>() -> Self {
                Self::new_from_fn(T::try_from_proto)
            }

            /// Create an FFI decoder from a Rust closure or function.
            pub fn new_from_fn<F>(decoder: F) -> Self
            where
                F: Fn(&[u8], &FunctionDecodeCtx<'_>) -> Result<Arc<$rust_udf>>
                    + Send
                    + Sync
                    + 'static,
            {
                let private_data = Box::new($private_data {
                    decoder: Box::new(decoder),
                });
                Self {
                    decode: $decode_wrapper,
                    release: $release_wrapper,
                    version: crate::version,
                    private_data: Box::into_raw(private_data).cast::<c_void>(),
                    library_marker_id: crate::get_library_marker_id,
                }
            }
        }
    };
}

define_ffi_udf_decoder! {
    /// Owned FFI handle for a stateful [`ScalarUDF`] decoder.
    struct FFI_ScalarUdfDecoder,
    private_data: ScalarUdfDecoderPrivateData,
    decode_fn: decode_scalar_udf_wrapper,
    release_fn: release_scalar_udf_decoder,
    from_proto_trait: ScalarUdfFromProto,
    rust_udf: ScalarUDF,
    ffi_udf: FFI_ScalarUDF
}

define_ffi_udf_decoder! {
    /// Owned FFI handle for a stateful [`AggregateUDF`] decoder.
    struct FFI_AggregateUdfDecoder,
    private_data: AggregateUdfDecoderPrivateData,
    decode_fn: decode_aggregate_udf_wrapper,
    release_fn: release_aggregate_udf_decoder,
    from_proto_trait: AggregateUdfFromProto,
    rust_udf: AggregateUDF,
    ffi_udf: FFI_AggregateUDF
}

define_ffi_udf_decoder! {
    /// Owned FFI handle for a stateful [`WindowUDF`] decoder.
    struct FFI_WindowUdfDecoder,
    private_data: WindowUdfDecoderPrivateData,
    decode_fn: decode_window_udf_wrapper,
    release_fn: release_window_udf_decoder,
    from_proto_trait: WindowUdfFromProto,
    rust_udf: WindowUDF,
    ffi_udf: FFI_WindowUDF
}

// ---------------------------------------------------------------------------
// FFI_ProtoDecoderRegistry
// ---------------------------------------------------------------------------

/// Borrowed mutable FFI handle to a host [`ProtoDecoderRegistry`].
///
/// The host constructs this handle via [`FFI_ProtoDecoderRegistry::with_registry`]
/// and passes `&mut FFI_ProtoDecoderRegistry` into a plugin's registration
/// function. The plugin registers its decoders by name, transferring ownership
/// of each decoder handle into the host registry.
#[repr(C)]
#[derive(Debug)]
pub struct FFI_ProtoDecoderRegistry {
    /// Register an [`FFI_ExecutionPlanDecoder`] under `name`.
    pub register_execution_plan: unsafe extern "C" fn(
        &mut Self,
        name: SStr,
        decoder: FFI_ExecutionPlanDecoder,
    ) -> FFI_Result<()>,

    /// Register an [`FFI_PhysicalExprDecoder`] under `name`.
    pub register_physical_expr: unsafe extern "C" fn(
        &mut Self,
        name: SStr,
        decoder: FFI_PhysicalExprDecoder,
    ) -> FFI_Result<()>,

    /// Register an [`FFI_ScalarUdfDecoder`] under `name`.
    pub register_scalar_udf: unsafe extern "C" fn(
        &mut Self,
        name: SStr,
        decoder: FFI_ScalarUdfDecoder,
    ) -> FFI_Result<()>,

    /// Register an [`FFI_AggregateUdfDecoder`] under `name`.
    pub register_aggregate_udf: unsafe extern "C" fn(
        &mut Self,
        name: SStr,
        decoder: FFI_AggregateUdfDecoder,
    ) -> FFI_Result<()>,

    /// Register an [`FFI_WindowUdfDecoder`] under `name`.
    pub register_window_udf: unsafe extern "C" fn(
        &mut Self,
        name: SStr,
        decoder: FFI_WindowUdfDecoder,
    ) -> FFI_Result<()>,

    /// Return the major DataFusion version number of the host registry.
    pub version: unsafe extern "C" fn() -> u64,

    /// Host-owned pointer to `&mut ProtoDecoderRegistry`.
    pub private_data: *mut c_void,
}

unsafe extern "C" fn host_register_execution_plan(
    registry: &mut FFI_ProtoDecoderRegistry,
    name: SStr,
    decoder: FFI_ExecutionPlanDecoder,
) -> FFI_Result<()> {
    let host_registry =
        unsafe { &mut *registry.private_data.cast::<ProtoDecoderRegistry>() };
    let owner_id = Some((decoder.library_marker_id)());
    sresult!(register_execution_plan_decoder(
        host_registry,
        name.as_str(),
        owner_id,
        move |node, ctx| {
            let node_bytes = node.encode_to_vec();
            let ffi_ctx = FFI_ExecutionPlanDecodeCtx::from_host(ctx);
            let ffi_plan = df_result!(unsafe {
                (decoder.decode)(&decoder, node_bytes.as_slice().into(), &ffi_ctx)
            })?;
            (&ffi_plan).try_into()
        },
    ))
}

unsafe extern "C" fn host_register_physical_expr(
    registry: &mut FFI_ProtoDecoderRegistry,
    name: SStr,
    decoder: FFI_PhysicalExprDecoder,
) -> FFI_Result<()> {
    let host_registry =
        unsafe { &mut *registry.private_data.cast::<ProtoDecoderRegistry>() };
    let owner_id = Some((decoder.library_marker_id)());
    sresult!(register_physical_expr_decoder(
        host_registry,
        name.as_str(),
        owner_id,
        move |node, ctx| {
            let node_bytes = node.encode_to_vec();
            let ffi_ctx = FFI_PhysicalExprDecodeCtx::from_host(ctx);
            let ffi_expr = df_result!(unsafe {
                (decoder.decode)(&decoder, node_bytes.as_slice().into(), &ffi_ctx)
            })?;
            Ok((&ffi_expr).into())
        },
    ))
}

unsafe extern "C" fn host_register_scalar_udf(
    registry: &mut FFI_ProtoDecoderRegistry,
    name: SStr,
    decoder: FFI_ScalarUdfDecoder,
) -> FFI_Result<()> {
    let host_registry =
        unsafe { &mut *registry.private_data.cast::<ProtoDecoderRegistry>() };
    let owner_id = Some((decoder.library_marker_id)());
    sresult!(register_scalar_udf_decoder(
        host_registry,
        name.as_str(),
        owner_id,
        move |payload, ctx| {
            let ffi_ctx = FFI_FunctionDecodeCtx::from_host(ctx);
            let ffi_udf = df_result!(unsafe {
                (decoder.decode)(&decoder, payload.into(), &ffi_ctx)
            })?;
            let udf_impl: Arc<dyn ScalarUDFImpl> = (&ffi_udf).into();
            Ok(Arc::new(ScalarUDF::new_from_shared_impl(udf_impl)))
        },
    ))
}

unsafe extern "C" fn host_register_aggregate_udf(
    registry: &mut FFI_ProtoDecoderRegistry,
    name: SStr,
    decoder: FFI_AggregateUdfDecoder,
) -> FFI_Result<()> {
    let host_registry =
        unsafe { &mut *registry.private_data.cast::<ProtoDecoderRegistry>() };
    let owner_id = Some((decoder.library_marker_id)());
    sresult!(register_aggregate_udf_decoder(
        host_registry,
        name.as_str(),
        owner_id,
        move |payload, ctx| {
            let ffi_ctx = FFI_FunctionDecodeCtx::from_host(ctx);
            let ffi_udaf = df_result!(unsafe {
                (decoder.decode)(&decoder, payload.into(), &ffi_ctx)
            })?;
            let udaf_impl: Arc<dyn AggregateUDFImpl> = (&ffi_udaf).into();
            Ok(Arc::new(AggregateUDF::new_from_shared_impl(udaf_impl)))
        },
    ))
}

unsafe extern "C" fn host_register_window_udf(
    registry: &mut FFI_ProtoDecoderRegistry,
    name: SStr,
    decoder: FFI_WindowUdfDecoder,
) -> FFI_Result<()> {
    let host_registry =
        unsafe { &mut *registry.private_data.cast::<ProtoDecoderRegistry>() };
    let owner_id = Some((decoder.library_marker_id)());
    sresult!(register_window_udf_decoder(
        host_registry,
        name.as_str(),
        owner_id,
        move |payload, ctx| {
            let ffi_ctx = FFI_FunctionDecodeCtx::from_host(ctx);
            let ffi_udwf = df_result!(unsafe {
                (decoder.decode)(&decoder, payload.into(), &ffi_ctx)
            })?;
            let udwf_impl: Arc<dyn WindowUDFImpl> = (&ffi_udwf).into();
            Ok(Arc::new(WindowUDF::new_from_shared_impl(udwf_impl)))
        },
    ))
}

impl FFI_ProtoDecoderRegistry {
    /// Expose `registry` as a scoped `&mut FFI_ProtoDecoderRegistry` for the
    /// duration of `f`.
    ///
    /// Use this on the host side to let a dynamically loaded plugin register
    /// its decoders into a session's [`ProtoDecoderRegistry`]:
    ///
    /// ```rust,ignore
    /// config.update_extension(|registry: &mut ProtoDecoderRegistry| {
    ///     FFI_ProtoDecoderRegistry::with_registry(registry, |ffi_registry| {
    ///         df_result!(unsafe { plugin_register_decoders(ffi_registry) })
    ///     })
    /// })?;
    /// ```
    pub fn with_registry<F>(registry: &mut ProtoDecoderRegistry, f: F) -> Result<()>
    where
        F: FnOnce(&mut Self) -> Result<()>,
    {
        let mut ffi_registry = Self {
            register_execution_plan: host_register_execution_plan,
            register_physical_expr: host_register_physical_expr,
            register_scalar_udf: host_register_scalar_udf,
            register_aggregate_udf: host_register_aggregate_udf,
            register_window_udf: host_register_window_udf,
            version: crate::version,
            private_data: std::ptr::from_mut(registry).cast::<c_void>(),
        };
        f(&mut ffi_registry)
    }

    /// Register an [`FFI_ExecutionPlanDecoder`] under `name`.
    pub fn register_execution_plan_decoder(
        &mut self,
        name: &str,
        decoder: FFI_ExecutionPlanDecoder,
    ) -> Result<()> {
        df_result!(unsafe { (self.register_execution_plan)(self, name.into(), decoder) })
    }

    /// Register an [`FFI_PhysicalExprDecoder`] under `name`.
    pub fn register_physical_expr_decoder(
        &mut self,
        name: &str,
        decoder: FFI_PhysicalExprDecoder,
    ) -> Result<()> {
        df_result!(unsafe { (self.register_physical_expr)(self, name.into(), decoder) })
    }

    /// Register an [`FFI_ScalarUdfDecoder`] under `name`.
    pub fn register_scalar_udf_decoder(
        &mut self,
        name: &str,
        decoder: FFI_ScalarUdfDecoder,
    ) -> Result<()> {
        df_result!(unsafe { (self.register_scalar_udf)(self, name.into(), decoder) })
    }

    /// Register an [`FFI_AggregateUdfDecoder`] under `name`.
    pub fn register_aggregate_udf_decoder(
        &mut self,
        name: &str,
        decoder: FFI_AggregateUdfDecoder,
    ) -> Result<()> {
        df_result!(unsafe { (self.register_aggregate_udf)(self, name.into(), decoder) })
    }

    /// Register an [`FFI_WindowUdfDecoder`] under `name`.
    pub fn register_window_udf_decoder(
        &mut self,
        name: &str,
        decoder: FFI_WindowUdfDecoder,
    ) -> Result<()> {
        df_result!(unsafe { (self.register_window_udf)(self, name.into(), decoder) })
    }

    /// Register a static [`ExtensionPlanFromProto`] type `T` under `T::NAME`.
    pub fn register_plan_proto<T: ExtensionPlanFromProto>(
        &mut self,
        runtime: Option<Handle>,
    ) -> Result<()> {
        self.register_execution_plan_decoder(
            T::NAME,
            FFI_ExecutionPlanDecoder::new::<T>(runtime),
        )
    }

    /// Register a static [`ExtensionExprFromProto`] type `T` under `T::NAME`.
    pub fn register_expr_proto<T: ExtensionExprFromProto>(&mut self) -> Result<()> {
        self.register_physical_expr_decoder(T::NAME, FFI_PhysicalExprDecoder::new::<T>())
    }

    /// Register a static [`ScalarUdfFromProto`] type `T` under `T::NAME`.
    pub fn register_scalar_udf_proto<T: ScalarUdfFromProto>(&mut self) -> Result<()> {
        self.register_scalar_udf_decoder(T::NAME, FFI_ScalarUdfDecoder::new::<T>())
    }

    /// Register a static [`AggregateUdfFromProto`] type `T` under `T::NAME`.
    pub fn register_aggregate_udf_proto<T: AggregateUdfFromProto>(
        &mut self,
    ) -> Result<()> {
        self.register_aggregate_udf_decoder(T::NAME, FFI_AggregateUdfDecoder::new::<T>())
    }

    /// Register a static [`WindowUdfFromProto`] type `T` under `T::NAME`.
    pub fn register_window_udf_proto<T: WindowUdfFromProto>(&mut self) -> Result<()> {
        self.register_window_udf_decoder(T::NAME, FFI_WindowUdfDecoder::new::<T>())
    }
}

#[cfg(test)]
mod tests {
    use std::fmt;
    use std::hash::{Hash, Hasher};
    use std::sync::Arc;

    use arrow::array::{ArrayRef, Int64Array, RecordBatch};
    use arrow::datatypes::{DataType, Field, FieldRef, Schema, SchemaRef};
    use datafusion::prelude::{SessionConfig, SessionContext};
    use datafusion_common::{ScalarValue, exec_err, internal_err};
    use datafusion_datasource::memory::MemorySourceConfig;
    use datafusion_execution::SendableRecordBatchStream;
    use datafusion_execution::proto::{FunctionEncodeCtx, UDFState};
    use datafusion_expr::function::{
        AccumulatorArgs, PartitionEvaluatorArgs, WindowUDFFieldArgs,
    };
    use datafusion_expr::{
        Accumulator, ColumnarValue, PartitionEvaluator, ScalarFunctionArgs, Signature,
        Volatility,
    };
    use datafusion_physical_expr::aggregate::AggregateExprBuilder;
    use datafusion_physical_expr::expressions::col;
    use datafusion_physical_expr::proto::{PhysicalExprEncodeCtx, extension_expr_node};
    use datafusion_physical_expr::{
        EquivalenceProperties, Partitioning, PhysicalExpr, ScalarFunctionExpr,
    };
    use datafusion_physical_expr_common::physical_expr::PhysicalExpr as CommonPhysicalExpr;
    use datafusion_physical_plan::aggregates::{
        AggregateExec, AggregateMode, PhysicalGroupBy,
    };
    use datafusion_physical_plan::execution_plan::{Boundedness, EmissionType};
    use datafusion_physical_plan::projection::ProjectionExec;
    use datafusion_physical_plan::stream::RecordBatchStreamAdapter;
    use datafusion_physical_plan::windows::{WindowAggExec, create_window_expr};
    use datafusion_physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, collect,
    };
    use datafusion_proto::bytes::{physical_plan_from_bytes, physical_plan_to_bytes};
    use datafusion_proto_models::protobuf::physical_expr_node::ExprType;
    use datafusion_proto_models::protobuf::physical_plan_node::PhysicalPlanType;
    use futures::StreamExt;

    use super::*;

    // -- Custom ExtensionExprFromProto: adds a constant offset to a child i64 expr --

    #[derive(Debug, Eq)]
    struct AddOffsetExpr {
        offset: i64,
        child: Arc<dyn PhysicalExpr>,
    }

    impl PartialEq for AddOffsetExpr {
        fn eq(&self, other: &Self) -> bool {
            self.offset == other.offset && self.child.as_ref() == other.child.as_ref()
        }
    }

    impl Hash for AddOffsetExpr {
        fn hash<H: Hasher>(&self, state: &mut H) {
            self.offset.hash(state);
            self.child.hash(state);
        }
    }

    impl fmt::Display for AddOffsetExpr {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "add_offset({}, {})", self.child, self.offset)
        }
    }

    impl CommonPhysicalExpr for AddOffsetExpr {
        fn data_type(&self, _input_schema: &Schema) -> Result<DataType> {
            Ok(DataType::Int64)
        }

        fn nullable(&self, _input_schema: &Schema) -> Result<bool> {
            Ok(false)
        }

        fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
            let val = self.child.evaluate(batch)?.into_array(batch.num_rows())?;
            let arr = val
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("expected Int64Array");
            let out: Int64Array =
                arr.iter().map(|v| v.map(|x| x + self.offset)).collect();
            Ok(ColumnarValue::Array(Arc::new(out)))
        }

        fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
            vec![&self.child]
        }

        fn with_new_children(
            self: Arc<Self>,
            children: Vec<Arc<dyn PhysicalExpr>>,
        ) -> Result<Arc<dyn PhysicalExpr>> {
            Ok(Arc::new(Self {
                offset: self.offset,
                child: Arc::clone(&children[0]),
            }))
        }

        fn fmt_sql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            fmt::Display::fmt(self, f)
        }

        fn try_to_proto(
            &self,
            ctx: &PhysicalExprEncodeCtx<'_>,
        ) -> Result<Option<PhysicalExprNode>> {
            Ok(Some(extension_expr_node::<Self>(
                ctx,
                self.offset.to_le_bytes().to_vec(),
                self.children(),
            )?))
        }
    }

    impl ExtensionExprFromProto for AddOffsetExpr {
        const NAME: &'static str = "ffi_test.AddOffsetExpr";

        fn try_from_proto(
            node: &PhysicalExprNode,
            ctx: &PhysicalExprDecodeCtx<'_>,
        ) -> Result<Arc<dyn PhysicalExpr>> {
            let Some(ExprType::Extension(ext)) = node.expr_type.as_ref() else {
                return internal_err!("expected Extension expr node");
            };
            let bytes: [u8; 8] = ext
                .expr
                .as_slice()
                .try_into()
                .map_err(|_| internal_datafusion_err!("invalid offset payload"))?;
            let offset = i64::from_le_bytes(bytes);
            let children = ctx.decode_children_expressions(&ext.inputs)?;
            Ok(Arc::new(Self {
                offset,
                child: Arc::clone(&children[0]),
            }))
        }
    }

    // -- Custom ExtensionPlanFromProto: evaluates an expr and replaces column 0 --

    #[derive(Debug)]
    struct EvalExprExecArc {
        input: Arc<dyn ExecutionPlan>,
        expr: Arc<dyn PhysicalExpr>,
        properties: Arc<PlanProperties>,
    }

    impl EvalExprExecArc {
        fn new(input: Arc<dyn ExecutionPlan>, expr: Arc<dyn PhysicalExpr>) -> Self {
            let schema =
                Arc::new(Schema::new(vec![Field::new("out", DataType::Int64, false)]));
            let properties = Arc::new(PlanProperties::new(
                EquivalenceProperties::new(schema),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            ));
            Self {
                input,
                expr,
                properties,
            }
        }
    }

    impl DisplayAs for EvalExprExecArc {
        fn fmt_as(
            &self,
            _t: DisplayFormatType,
            f: &mut fmt::Formatter<'_>,
        ) -> fmt::Result {
            write!(f, "EvalExprExecArc(expr={})", self.expr)
        }
    }

    impl ExecutionPlan for EvalExprExecArc {
        fn name(&self) -> &str {
            "EvalExprExecArc"
        }

        fn properties(&self) -> &Arc<PlanProperties> {
            &self.properties
        }

        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![&self.input]
        }

        fn apply_expressions(
            &self,
            f: &mut dyn FnMut(
                &Arc<dyn PhysicalExpr>,
            )
                -> Result<datafusion_common::tree_node::TreeNodeRecursion>,
        ) -> Result<datafusion_common::tree_node::TreeNodeRecursion> {
            f(&self.expr)
        }

        fn with_new_children(
            self: Arc<Self>,
            children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            Ok(Arc::new(Self::new(
                Arc::clone(&children[0]),
                Arc::clone(&self.expr),
            )))
        }

        fn execute(
            &self,
            partition: usize,
            context: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            let input_stream = self.input.execute(partition, context)?;
            let expr = Arc::clone(&self.expr);
            let schema = self.schema();
            let mapped = input_stream.map(move |batch_res| {
                let batch = batch_res?;
                let col = expr.evaluate(&batch)?.into_array(batch.num_rows())?;
                Ok(RecordBatch::try_new(Arc::clone(&schema), vec![col])?)
            });
            Ok(Box::pin(RecordBatchStreamAdapter::new(
                self.schema(),
                mapped,
            )))
        }

        fn try_to_proto(
            &self,
            ctx: &datafusion_physical_plan::proto::ExecutionPlanEncodeCtx<'_>,
        ) -> Result<Option<PhysicalPlanNode>> {
            let expr_node = ctx.encode_expr(&self.expr)?;
            let payload = expr_node.encode_to_vec();
            Ok(Some(ctx.extension_node::<Self>(payload, self.children())?))
        }
    }

    impl ExtensionPlanFromProto for EvalExprExecArc {
        const NAME: &'static str = "ffi_test.EvalExprExec";

        fn try_from_proto(
            node: &PhysicalPlanNode,
            ctx: &ExecutionPlanDecodeCtx<'_>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            let Some(PhysicalPlanType::Extension(ext)) = node.physical_plan_type.as_ref()
            else {
                return internal_err!("expected Extension plan node");
            };
            let children = ctx.decode_children(&ext.inputs)?;
            let input = Arc::clone(&children[0]);
            let expr_node = PhysicalExprNode::decode(ext.node.as_slice())
                .map_err(|e| internal_datafusion_err!("invalid expr payload: {e}"))?;
            let expr = ctx.decode_expr(&expr_node, input.schema().as_ref())?;
            Ok(Arc::new(Self::new(input, expr)))
        }
    }

    // -- Stateful ScalarUDF: multiplies i64 by factor --

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct ScaleByUdf {
        factor: i64,
        signature: Signature,
    }

    impl ScaleByUdf {
        fn new(factor: i64) -> Self {
            Self {
                factor,
                signature: Signature::exact(vec![DataType::Int64], Volatility::Immutable),
            }
        }
    }

    impl ScalarUDFImpl for ScaleByUdf {
        fn name(&self) -> &str {
            "scale_by"
        }

        fn signature(&self) -> &Signature {
            &self.signature
        }

        fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
            Ok(DataType::Int64)
        }

        fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
            let arr = args.args[0].clone().into_array(args.number_rows)?;
            let ints = arr
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("expected Int64Array");
            let out: Int64Array =
                ints.iter().map(|v| v.map(|x| x * self.factor)).collect();
            Ok(ColumnarValue::Array(Arc::new(out)))
        }

        fn try_encode_state(
            &self,
            _ctx: &FunctionEncodeCtx<'_>,
        ) -> Result<Option<UDFState>> {
            Ok(Some(Self::encode_state(self.factor.to_le_bytes().to_vec())))
        }
    }

    impl ScalarUdfFromProto for ScaleByUdf {
        const NAME: &'static str = "ffi_test.ScaleByUdf";

        fn try_from_proto(
            payload: &[u8],
            _ctx: &FunctionDecodeCtx<'_>,
        ) -> Result<Arc<ScalarUDF>> {
            let bytes: [u8; 8] = payload
                .try_into()
                .map_err(|_| internal_datafusion_err!("invalid scale_by payload"))?;
            let factor = i64::from_le_bytes(bytes);
            Ok(Arc::new(ScalarUDF::new_from_impl(Self::new(factor))))
        }
    }

    // -- Stateful AggregateUDF: sum + initial bias --

    #[derive(Debug)]
    struct BiasedSumAccumulator {
        sum: i64,
    }

    impl Accumulator for BiasedSumAccumulator {
        fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
            let ints = values[0]
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("expected Int64Array");
            for v in ints.iter().flatten() {
                self.sum += v;
            }
            Ok(())
        }

        fn evaluate(&mut self) -> Result<ScalarValue> {
            Ok(ScalarValue::Int64(Some(self.sum)))
        }

        fn size(&self) -> usize {
            size_of_val(self)
        }

        fn state(&mut self) -> Result<Vec<ScalarValue>> {
            Ok(vec![ScalarValue::Int64(Some(self.sum))])
        }

        fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
            self.update_batch(states)
        }
    }

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct BiasedSumUdaf {
        bias: i64,
        signature: Signature,
    }

    impl BiasedSumUdaf {
        fn new(bias: i64) -> Self {
            Self {
                bias,
                signature: Signature::exact(vec![DataType::Int64], Volatility::Immutable),
            }
        }
    }

    impl AggregateUDFImpl for BiasedSumUdaf {
        fn name(&self) -> &str {
            "biased_sum"
        }

        fn signature(&self) -> &Signature {
            &self.signature
        }

        fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
            Ok(DataType::Int64)
        }

        fn accumulator(&self, _args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
            Ok(Box::new(BiasedSumAccumulator { sum: self.bias }))
        }

        fn try_encode_state(
            &self,
            _ctx: &FunctionEncodeCtx<'_>,
        ) -> Result<Option<UDFState>> {
            Ok(Some(Self::encode_state(self.bias.to_le_bytes().to_vec())))
        }
    }

    impl AggregateUdfFromProto for BiasedSumUdaf {
        const NAME: &'static str = "ffi_test.BiasedSumUdaf";

        fn try_from_proto(
            payload: &[u8],
            _ctx: &FunctionDecodeCtx<'_>,
        ) -> Result<Arc<AggregateUDF>> {
            let bytes: [u8; 8] = payload
                .try_into()
                .map_err(|_| internal_datafusion_err!("invalid biased_sum payload"))?;
            let bias = i64::from_le_bytes(bytes);
            Ok(Arc::new(AggregateUDF::new_from_impl(Self::new(bias))))
        }
    }

    // -- Stateful WindowUDF: returns each value + shift --

    #[derive(Debug)]
    struct ShiftWindowEvaluator {
        shift: i64,
    }

    impl PartitionEvaluator for ShiftWindowEvaluator {
        fn evaluate_all(
            &mut self,
            values: &[ArrayRef],
            _num_rows: usize,
        ) -> Result<ArrayRef> {
            let ints = values[0]
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("expected Int64Array");
            let out: Int64Array =
                ints.iter().map(|v| v.map(|x| x + self.shift)).collect();
            Ok(Arc::new(out))
        }
    }

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct ShiftUdwf {
        shift: i64,
        signature: Signature,
    }

    impl ShiftUdwf {
        fn new(shift: i64) -> Self {
            Self {
                shift,
                signature: Signature::exact(vec![DataType::Int64], Volatility::Immutable),
            }
        }
    }

    impl WindowUDFImpl for ShiftUdwf {
        fn name(&self) -> &str {
            "shift_win"
        }

        fn signature(&self) -> &Signature {
            &self.signature
        }

        fn partition_evaluator(
            &self,
            _args: PartitionEvaluatorArgs,
        ) -> Result<Box<dyn PartitionEvaluator>> {
            Ok(Box::new(ShiftWindowEvaluator { shift: self.shift }))
        }

        fn field(&self, field_args: WindowUDFFieldArgs) -> Result<FieldRef> {
            Ok(Arc::new(Field::new(
                field_args.name(),
                DataType::Int64,
                true,
            )))
        }

        fn try_encode_state(
            &self,
            _ctx: &FunctionEncodeCtx<'_>,
        ) -> Result<Option<UDFState>> {
            Ok(Some(Self::encode_state(self.shift.to_le_bytes().to_vec())))
        }
    }

    impl WindowUdfFromProto for ShiftUdwf {
        const NAME: &'static str = "ffi_test.ShiftUdwf";

        fn try_from_proto(
            payload: &[u8],
            _ctx: &FunctionDecodeCtx<'_>,
        ) -> Result<Arc<WindowUDF>> {
            let bytes: [u8; 8] = payload
                .try_into()
                .map_err(|_| internal_datafusion_err!("invalid shift_win payload"))?;
            let shift = i64::from_le_bytes(bytes);
            Ok(Arc::new(WindowUDF::new_from_impl(Self::new(shift))))
        }
    }

    fn make_input_plan(values: Vec<i64>) -> Result<(SchemaRef, Arc<dyn ExecutionPlan>)> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(values))],
        )?;
        let exec =
            MemorySourceConfig::try_new_exec(&[vec![batch]], Arc::clone(&schema), None)?;
        Ok((schema, exec))
    }

    fn host_ctx_with_ffi_plugin() -> Result<SessionContext> {
        extern "C" fn plugin_register_all(
            registry: &mut FFI_ProtoDecoderRegistry,
        ) -> FFI_Result<()> {
            sresult_return!(registry.register_plan_proto::<EvalExprExecArc>(None));
            sresult_return!(registry.register_expr_proto::<AddOffsetExpr>());
            sresult_return!(registry.register_scalar_udf_proto::<ScaleByUdf>());
            sresult_return!(registry.register_aggregate_udf_proto::<BiasedSumUdaf>());
            sresult_return!(registry.register_window_udf_proto::<ShiftUdwf>());
            FFI_Result::Ok(())
        }

        let mut config = SessionConfig::new();
        config.update_extension(|registry: &mut ProtoDecoderRegistry| {
            FFI_ProtoDecoderRegistry::with_registry(registry, |ffi_registry| {
                df_result!(plugin_register_all(ffi_registry))
            })
        })?;
        Ok(SessionContext::new_with_config(config))
    }

    #[tokio::test]
    async fn ffi_registry_roundtrip_plan_and_expr() -> Result<()> {
        let (schema, input) = make_input_plan(vec![1, 2, 3])?;
        let expr: Arc<dyn PhysicalExpr> = Arc::new(AddOffsetExpr {
            offset: 10,
            child: col("a", &schema)?,
        });
        let plan: Arc<dyn ExecutionPlan> = Arc::new(EvalExprExecArc::new(input, expr));

        let bytes = physical_plan_to_bytes(plan)?;

        // Decode in a fresh host session that has NO PhysicalExtensionCodec,
        // only decoders registered through FFI_ProtoDecoderRegistry.
        let host_ctx = host_ctx_with_ffi_plugin()?;
        let decoded = physical_plan_from_bytes(&bytes, &host_ctx.task_ctx())?;

        let batches = collect(decoded, host_ctx.task_ctx()).await?;
        assert_eq!(batches.len(), 1);
        let out = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(out.values(), &[11, 12, 13]);
        Ok(())
    }

    #[tokio::test]
    async fn ffi_registry_roundtrip_scalar_udf() -> Result<()> {
        let (schema, input) = make_input_plan(vec![2, 4, 6])?;
        let udf = Arc::new(ScalarUDF::new_from_impl(ScaleByUdf::new(5)));
        let return_field = Arc::new(Field::new("scaled", DataType::Int64, false));
        let scalar_expr: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::new(
            "scale_by",
            udf,
            vec![col("a", &schema)?],
            return_field,
            Arc::new(datafusion_common::config::ConfigOptions::default()),
        ));
        let plan: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
            vec![(scalar_expr, "scaled".into())],
            input,
        )?);

        let bytes = physical_plan_to_bytes(plan)?;

        let host_ctx = host_ctx_with_ffi_plugin()?;
        let decoded = physical_plan_from_bytes(&bytes, &host_ctx.task_ctx())?;

        let batches = collect(decoded, host_ctx.task_ctx()).await?;
        assert_eq!(batches.len(), 1);
        let out = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(out.values(), &[10, 20, 30]);
        Ok(())
    }

    #[tokio::test]
    async fn ffi_registry_roundtrip_aggregate_udf() -> Result<()> {
        let (schema, input) = make_input_plan(vec![1, 2, 3])?;
        let udaf = Arc::new(AggregateUDF::new_from_impl(BiasedSumUdaf::new(100)));
        let agg_expr = Arc::new(
            AggregateExprBuilder::new(udaf, vec![col("a", &schema)?])
                .schema(Arc::clone(&schema))
                .alias("biased_sum(a)")
                .build()?,
        );
        let plan: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
            AggregateMode::Single,
            PhysicalGroupBy::default(),
            vec![agg_expr],
            vec![None],
            input,
            Arc::clone(&schema),
        )?);

        let bytes = physical_plan_to_bytes(plan)?;

        let host_ctx = host_ctx_with_ffi_plugin()?;
        let decoded = physical_plan_from_bytes(&bytes, &host_ctx.task_ctx())?;

        let batches = collect(decoded, host_ctx.task_ctx()).await?;
        assert_eq!(batches.len(), 1);
        let out = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        // 100 (bias) + 1 + 2 + 3 = 106
        assert_eq!(out.values(), &[106]);
        Ok(())
    }

    #[tokio::test]
    async fn ffi_registry_roundtrip_window_udf() -> Result<()> {
        let (schema, input) = make_input_plan(vec![10, 20, 30])?;
        let udwf = Arc::new(WindowUDF::new_from_impl(ShiftUdwf::new(7)));
        let win_expr = create_window_expr(
            &datafusion_expr::WindowFunctionDefinition::WindowUDF(udwf),
            "shift_win(a)".to_string(),
            &[col("a", &schema)?],
            &[],
            &[],
            Arc::new(datafusion_expr::WindowFrame::new(None)),
            Arc::clone(&schema),
            false,
            false,
            None,
        )?;
        let plan: Arc<dyn ExecutionPlan> =
            Arc::new(WindowAggExec::try_new(vec![win_expr], input, false)?);

        let bytes = physical_plan_to_bytes(plan)?;

        let host_ctx = host_ctx_with_ffi_plugin()?;
        let decoded = physical_plan_from_bytes(&bytes, &host_ctx.task_ctx())?;

        let batches = collect(decoded, host_ctx.task_ctx()).await?;
        assert_eq!(batches.len(), 1);
        let out = batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(out.values(), &[17, 27, 37]);
        Ok(())
    }

    #[test]
    fn ffi_registry_propagates_registration_collisions_and_empty_names() -> Result<()> {
        let mut registry = ProtoDecoderRegistry::new();
        FFI_ProtoDecoderRegistry::with_registry(&mut registry, |ffi_reg| {
            // Empty name fails across FFI.
            let err = ffi_reg
                .register_scalar_udf_decoder(
                    "",
                    FFI_ScalarUdfDecoder::new::<ScaleByUdf>(),
                )
                .expect_err("empty name must fail");
            assert!(err.to_string().contains("empty name"), "{err}");

            // Re-registering from the same plugin (same library_marker_id) is idempotent.
            ffi_reg.register_scalar_udf_proto::<ScaleByUdf>()?;
            ffi_reg.register_scalar_udf_proto::<ScaleByUdf>()?;

            // A different plugin (different library_marker_id) colliding on the
            // same name returns an error.
            let mut foreign_decoder = FFI_ScalarUdfDecoder::new::<ScaleByUdf>();
            foreign_decoder.library_marker_id = crate::mock_foreign_marker_id;
            let err = ffi_reg
                .register_scalar_udf_decoder(ScaleByUdf::NAME, foreign_decoder)
                .expect_err("colliding foreign registration must fail");
            assert!(err.to_string().contains("already registered"), "{err}");
            Ok(())
        })
    }

    #[test]
    fn ffi_registry_propagates_decoder_errors() -> Result<()> {
        let (schema, input) = make_input_plan(vec![1])?;
        let expr: Arc<dyn PhysicalExpr> = Arc::new(AddOffsetExpr {
            offset: 1,
            child: col("a", &schema)?,
        });
        let plan: Arc<dyn ExecutionPlan> = Arc::new(EvalExprExecArc::new(input, expr));
        let bytes = physical_plan_to_bytes(plan)?;

        let mut config = SessionConfig::new();
        config.update_extension(|registry: &mut ProtoDecoderRegistry| {
            FFI_ProtoDecoderRegistry::with_registry(registry, |ffi_reg| {
                ffi_reg.register_execution_plan_decoder(
                    EvalExprExecArc::NAME,
                    FFI_ExecutionPlanDecoder::new_from_fn(
                        |_node, _ctx| exec_err!("plugin decode boom"),
                        None,
                    ),
                )
            })
        })?;
        let host_ctx = SessionContext::new_with_config(config);

        let err = physical_plan_from_bytes(&bytes, &host_ctx.task_ctx())
            .expect_err("plugin decoder error must propagate");
        assert!(err.to_string().contains("plugin decode boom"), "{err}");
        Ok(())
    }
}
