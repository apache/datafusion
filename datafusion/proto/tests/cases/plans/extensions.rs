// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Extension `ExecutionPlan`s that decode through the session's name-keyed
//! registry rather than through a `PhysicalExtensionCodec`.
//!
//! The registry closes the loop `try_to_proto` opened: encode already lived on
//! the plan, decode did not. These tests pin the parts the colocated unit tests
//! in `datafusion-physical-plan` structurally cannot reach — that the central
//! dispatch really routes to the registered decoder, that a codec is genuinely
//! not required, and that codec-encoded plans keep decoding exactly as before.

use std::fmt::Formatter;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::execution::TaskContext;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::proto::{
    ExecutionPlanDecodeCtx, ExecutionPlanEncodeCtx, ExtensionPlanFromProto,
    ProtoDecoderRegistry,
};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PhysicalExpr, PlanProperties,
    SendableRecordBatchStream,
};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::{
    DataFusionError, Result, internal_datafusion_err, internal_err, resources_err,
};
use datafusion_proto::physical_plan::{
    AsExecutionPlan, ComposedPhysicalExtensionCodec, DefaultPhysicalExtensionCodec,
    DefaultPhysicalProtoConverter, PhysicalExtensionCodec,
    PhysicalProtoConverterExtension,
};
use datafusion_proto::protobuf::physical_plan_node::PhysicalPlanType;
use datafusion_proto::protobuf::{PhysicalExtensionNode, PhysicalPlanNode};
use prost::Message;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]))
}

fn child() -> Arc<dyn ExecutionPlan> {
    Arc::new(EmptyExec::new(schema()))
}

/// Session state an extension plan needs at decode time but never puts on the
/// wire — the connection pool a distributed engine rebuilds per worker.
#[derive(Debug, PartialEq, Eq)]
struct WorkerPool {
    endpoints: Vec<String>,
}

/// Boilerplate shared by the test plans: a single child, properties borrowed
/// from it, and no expressions of their own.
macro_rules! single_child_exec {
    // A plan that serializes itself through the hook.
    ($name:ident, $display:literal, self_serializing) => {
        single_child_exec!(@shape $name, $display,
            fn try_to_proto(
                &self,
                ctx: &ExecutionPlanEncodeCtx<'_>,
            ) -> Result<Option<PhysicalPlanNode>> {
                Ok(Some(self.encode_self(ctx)?))
            }
        );
    };
    // A plan that leaves serialization to a `PhysicalExtensionCodec`.
    ($name:ident, $display:literal) => {
        single_child_exec!(@shape $name, $display,);
    };
    (@shape $name:ident, $display:literal, $($hook:item)*) => {
        impl DisplayAs for $name {
            fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
                write!(f, $display)
            }
        }

        impl ExecutionPlan for $name {
            fn name(&self) -> &str {
                $display
            }

            fn properties(&self) -> &Arc<PlanProperties> {
                self.child.properties()
            }

            fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
                vec![&self.child]
            }

            fn apply_expressions(
                &self,
                _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
            ) -> Result<TreeNodeRecursion> {
                Ok(TreeNodeRecursion::Continue)
            }

            fn with_new_children(
                self: Arc<Self>,
                mut children: Vec<Arc<dyn ExecutionPlan>>,
            ) -> Result<Arc<dyn ExecutionPlan>> {
                Ok(Arc::new(self.with_child(children.remove(0))))
            }

            fn execute(
                &self,
                _partition: usize,
                _context: Arc<TaskContext>,
            ) -> Result<SendableRecordBatchStream> {
                internal_err!("{} is a serde-only test plan", $display)
            }

            $($hook)*
        }
    };
}

/// Exactly one child, or a decode error naming the plan.
fn only_child(
    plan_name: &str,
    mut children: Vec<Arc<dyn ExecutionPlan>>,
) -> Result<Arc<dyn ExecutionPlan>> {
    if children.len() != 1 {
        return internal_err!(
            "{plan_name} expects exactly one input, got {}",
            children.len()
        );
    }
    Ok(children.remove(0))
}

// ---------------------------------------------------------------------------
// A session-dependent extension plan, modeled on `NetworkShuffleExec`: the
// stage number is on the wire, the worker pool is rebuilt from the decoding
// session.
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct ShuffleExec {
    stage: u32,
    pool: Arc<WorkerPool>,
    child: Arc<dyn ExecutionPlan>,
}

impl ShuffleExec {
    fn with_child(&self, child: Arc<dyn ExecutionPlan>) -> Self {
        Self {
            stage: self.stage,
            pool: Arc::clone(&self.pool),
            child,
        }
    }
}

#[derive(Clone, PartialEq, Message)]
struct ShuffleExecProto {
    #[prost(uint32, tag = "1")]
    stage: u32,
}

single_child_exec!(ShuffleExec, "ShuffleExec", self_serializing);

impl ShuffleExec {
    fn encode_self(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<PhysicalPlanNode> {
        let mut payload = vec![];
        ShuffleExecProto { stage: self.stage }
            .encode(&mut payload)
            .map_err(|e| internal_datafusion_err!("failed to encode ShuffleExec: {e}"))?;
        ctx.extension_node::<Self>(payload, self.children())
    }
}

impl ExtensionPlanFromProto for ShuffleExec {
    const NAME: &'static str = "datafusion-test.ShuffleExec";

    fn try_from_proto(
        node: &PhysicalPlanNode,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let Some(PhysicalPlanType::Extension(extension)) = &node.physical_plan_type
        else {
            return internal_err!("expected an extension node");
        };
        let children = ctx.decode_children(&extension.inputs)?;
        let payload = extension.node.as_slice();
        let proto = ShuffleExecProto::decode(payload)
            .map_err(|e| internal_datafusion_err!("failed to decode ShuffleExec: {e}"))?;
        // Session-dependent decode: the pool never crossed the wire.
        let pool = ctx
            .task_ctx()
            .session_config()
            .get_extension::<WorkerPool>()
            .ok_or_else(|| {
                internal_datafusion_err!("no WorkerPool configured on this session")
            })?;
        Ok(Arc::new(ShuffleExec {
            stage: proto.stage,
            pool,
            child: only_child(Self::NAME, children)?,
        }))
    }
}

// ---------------------------------------------------------------------------
// A second, entirely independent extension plan. Registering both needs no
// composition step: the two names never interact.
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct SamplerExec {
    fraction: f64,
    child: Arc<dyn ExecutionPlan>,
}

impl SamplerExec {
    fn with_child(&self, child: Arc<dyn ExecutionPlan>) -> Self {
        Self {
            fraction: self.fraction,
            child,
        }
    }
}

#[derive(Clone, PartialEq, Message)]
struct SamplerExecProto {
    #[prost(double, tag = "1")]
    fraction: f64,
}

single_child_exec!(SamplerExec, "SamplerExec", self_serializing);

impl SamplerExec {
    fn encode_self(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<PhysicalPlanNode> {
        let mut payload = vec![];
        SamplerExecProto {
            fraction: self.fraction,
        }
        .encode(&mut payload)
        .map_err(|e| internal_datafusion_err!("failed to encode SamplerExec: {e}"))?;
        ctx.extension_node::<Self>(payload, self.children())
    }
}

impl ExtensionPlanFromProto for SamplerExec {
    const NAME: &'static str = "other-crate.SamplerExec";

    fn try_from_proto(
        node: &PhysicalPlanNode,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let Some(PhysicalPlanType::Extension(extension)) = &node.physical_plan_type
        else {
            return internal_err!("expected an extension node");
        };
        let children = ctx.decode_children(&extension.inputs)?;
        let payload = extension.node.as_slice();
        let proto = SamplerExecProto::decode(payload)
            .map_err(|e| internal_datafusion_err!("failed to decode SamplerExec: {e}"))?;
        Ok(Arc::new(SamplerExec {
            fraction: proto.fraction,
            child: only_child(Self::NAME, children)?,
        }))
    }
}

// ---------------------------------------------------------------------------
// An unmigrated extension plan: no hook, no name on the wire, decoded by a
// `PhysicalExtensionCodec` exactly as before this feature existed.
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct LegacyExec {
    child: Arc<dyn ExecutionPlan>,
}

impl LegacyExec {
    fn with_child(&self, child: Arc<dyn ExecutionPlan>) -> Self {
        Self { child }
    }
}

single_child_exec!(LegacyExec, "LegacyExec");

#[derive(Debug)]
struct LegacyCodec {}

impl PhysicalExtensionCodec for LegacyCodec {
    fn try_decode(
        &self,
        buf: &[u8],
        inputs: &[Arc<dyn ExecutionPlan>],
        _ctx: &TaskContext,
        _proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if buf != b"legacy" {
            return internal_err!("LegacyCodec does not recognize this payload");
        }
        Ok(Arc::new(LegacyExec {
            child: only_child("LegacyExec", inputs.to_vec())?,
        }))
    }

    fn try_encode(
        &self,
        node: Arc<dyn ExecutionPlan>,
        buf: &mut Vec<u8>,
        _proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<()> {
        if node.downcast_ref::<LegacyExec>().is_none() {
            return internal_err!("LegacyCodec only encodes LegacyExec");
        }
        buf.extend_from_slice(b"legacy");
        Ok(())
    }
}

/// A codec that claims *every* extension payload, standing in for a codec whose
/// name-blind `try_decode` would happily decode another crate's plan wrongly.
#[derive(Debug)]
struct GreedyCodec {}

impl PhysicalExtensionCodec for GreedyCodec {
    fn try_decode(
        &self,
        _buf: &[u8],
        inputs: &[Arc<dyn ExecutionPlan>],
        _ctx: &TaskContext,
        _proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(LegacyExec {
            child: only_child("LegacyExec", inputs.to_vec())?,
        }))
    }

    fn try_encode(
        &self,
        _node: Arc<dyn ExecutionPlan>,
        buf: &mut Vec<u8>,
        _proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<()> {
        buf.extend_from_slice(b"greedy");
        Ok(())
    }
}

/// A codec that recognizes a payload but fails while decoding it, with an error
/// kind of its own. Stands in for every codec failure whose cause is *not* a
/// missing registration.
#[derive(Debug)]
struct ExhaustedCodec {}

impl PhysicalExtensionCodec for ExhaustedCodec {
    fn try_decode(
        &self,
        _buf: &[u8],
        _inputs: &[Arc<dyn ExecutionPlan>],
        _ctx: &TaskContext,
        _proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        resources_err!("the decode buffer pool is empty")
    }

    fn try_encode(
        &self,
        _node: Arc<dyn ExecutionPlan>,
        _buf: &mut Vec<u8>,
        _proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<()> {
        resources_err!("the encode buffer pool is empty")
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// A session with `WorkerPool` attached and `plans` registered.
/// A registry populated by `register`, ready to attach with
/// `SessionConfig::with_extension`.
fn registry(
    register: impl FnOnce(&mut ProtoDecoderRegistry) -> Result<()>,
) -> Result<Arc<ProtoDecoderRegistry>> {
    let mut registry = ProtoDecoderRegistry::new();
    register(&mut registry)?;
    Ok(Arc::new(registry))
}

fn session_with(pool_endpoints: &[&str]) -> SessionConfig {
    SessionConfig::new().with_extension(Arc::new(WorkerPool {
        endpoints: pool_endpoints.iter().map(|e| e.to_string()).collect(),
    }))
}

fn encode(
    plan: Arc<dyn ExecutionPlan>,
    codec: &dyn PhysicalExtensionCodec,
) -> Result<PhysicalPlanNode> {
    PhysicalPlanNode::try_from_physical_plan(plan, codec)
}

fn decode(
    node: &PhysicalPlanNode,
    ctx: &SessionContext,
    codec: &dyn PhysicalExtensionCodec,
) -> Result<Arc<dyn ExecutionPlan>> {
    node.try_into_physical_plan(ctx.task_ctx().as_ref(), codec)
}

/// The `PhysicalExtensionNode` at the root of `node`.
fn extension_of(node: &PhysicalPlanNode) -> &PhysicalExtensionNode {
    match &node.physical_plan_type {
        Some(PhysicalPlanType::Extension(extension)) => extension,
        other => panic!("expected an extension node, got {other:?}"),
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[test]
fn composed_codec_reports_each_encode_failure() {
    let codec = ComposedPhysicalExtensionCodec::new(vec![
        Arc::new(ExhaustedCodec {}),
        Arc::new(DefaultPhysicalExtensionCodec {}),
    ]);
    let plan = Arc::new(LegacyExec { child: child() });

    let message = encode(plan, &codec).unwrap_err().to_string();
    datafusion_common::assert_contains!(
        message.as_str(),
        "codec 0: Resources exhausted: the encode buffer pool is empty"
    );
    datafusion_common::assert_contains!(
        message.as_str(),
        "caused by\nThis feature is not implemented: PhysicalExtensionCodec is not provided"
    );
}

#[test]
fn composed_codec_preserves_the_last_encode_failure_as_cause() {
    let codec = ComposedPhysicalExtensionCodec::new(vec![
        Arc::new(DefaultPhysicalExtensionCodec {}),
        Arc::new(ExhaustedCodec {}),
    ]);
    let err = codec
        .try_encode(child(), &mut Vec::new(), &DefaultPhysicalProtoConverter {})
        .unwrap_err();

    assert!(
        matches!(err.find_root(), DataFusionError::ResourcesExhausted(_)),
        "{err}"
    );
    datafusion_common::assert_contains!(
        err.to_string(),
        "codec 0: This feature is not implemented: PhysicalExtensionCodec is not provided\n\
         caused by\nResources exhausted: the encode buffer pool is empty"
    );
}

#[test]
fn extension_plan_round_trips_with_no_codec_at_all() -> Result<()> {
    let config = session_with(&["worker-1", "worker-2"])
        .with_extension(registry(ShuffleExec::register_proto)?);
    let ctx = SessionContext::new_with_config(config);
    // The default codec decodes nothing: whatever survives came from the
    // registry.
    let codec = DefaultPhysicalExtensionCodec {};

    let plan = Arc::new(ShuffleExec {
        stage: 7,
        pool: Arc::new(WorkerPool {
            endpoints: vec!["worker-1".to_string(), "worker-2".to_string()],
        }),
        child: child(),
    });

    let node = encode(plan.clone(), &codec)?;
    assert_eq!(
        extension_of(&node).plan_name.as_deref(),
        Some(ShuffleExec::NAME),
        "the encode helper must stamp the plan name"
    );

    let decoded = decode(&node, &ctx, &codec)?;
    let decoded = decoded
        .downcast_ref::<ShuffleExec>()
        .expect("decoded plan must be a ShuffleExec");
    assert_eq!(decoded.stage, 7);
    assert_eq!(decoded.child.name(), "EmptyExec");
    Ok(())
}

#[test]
fn extension_plan_decode_reads_session_state() -> Result<()> {
    let codec = DefaultPhysicalExtensionCodec {};
    let writer = SessionContext::new_with_config(
        session_with(&["writer-only"])
            .with_extension(registry(ShuffleExec::register_proto)?),
    );
    let node = encode(
        Arc::new(ShuffleExec {
            stage: 1,
            pool: Arc::clone(
                &writer
                    .copied_config()
                    .get_extension::<WorkerPool>()
                    .expect("pool"),
            ),
            child: child(),
        }),
        &codec,
    )?;

    // Decoding on a *different* session rebuilds the pool from that session,
    // proving the pool never rode the wire.
    let reader = SessionContext::new_with_config(
        session_with(&["reader-a", "reader-b"])
            .with_extension(registry(ShuffleExec::register_proto)?),
    );
    let decoded = decode(&node, &reader, &codec)?;
    let decoded = decoded
        .downcast_ref::<ShuffleExec>()
        .expect("decoded plan must be a ShuffleExec");
    assert_eq!(decoded.pool.endpoints, vec!["reader-a", "reader-b"]);
    Ok(())
}

#[test]
fn independent_extension_plans_coexist_without_a_composed_codec() -> Result<()> {
    let config = session_with(&["worker-1"]).with_extension(registry(|registry| {
        ShuffleExec::register_proto(registry)?;
        SamplerExec::register_proto(registry)
    })?);
    let ctx = SessionContext::new_with_config(config);
    let codec = DefaultPhysicalExtensionCodec {};

    // Two extension plans from two notional crates, nested.
    let plan: Arc<dyn ExecutionPlan> = Arc::new(ShuffleExec {
        stage: 3,
        pool: Arc::new(WorkerPool {
            endpoints: vec!["worker-1".to_string()],
        }),
        child: Arc::new(SamplerExec {
            fraction: 0.25,
            child: child(),
        }),
    });

    let decoded = decode(&encode(Arc::clone(&plan), &codec)?, &ctx, &codec)?;
    let shuffle = decoded
        .downcast_ref::<ShuffleExec>()
        .expect("outer plan must be a ShuffleExec");
    assert_eq!(shuffle.stage, 3);
    let sampler = shuffle
        .child
        .downcast_ref::<SamplerExec>()
        .expect("inner plan must be a SamplerExec");
    assert_eq!(sampler.fraction, 0.25);
    Ok(())
}

#[test]
fn codec_encoded_extension_plans_are_unaffected() -> Result<()> {
    // A plan with no hook: no name on the wire, decoded by its codec, exactly
    // as before the registry existed. The session registers an unrelated plan
    // to prove the registry does not interfere.
    let ctx = SessionContext::new_with_config(
        SessionConfig::new().with_extension(registry(SamplerExec::register_proto)?),
    );
    let codec = LegacyCodec {};

    let node = encode(Arc::new(LegacyExec { child: child() }), &codec)?;
    assert_eq!(
        extension_of(&node).plan_name,
        None,
        "codec-encoded plans must stay anonymous on the wire"
    );

    let decoded = decode(&node, &ctx, &codec)?;
    assert!(decoded.downcast_ref::<LegacyExec>().is_some());
    Ok(())
}

#[test]
fn a_registered_name_wins_over_a_codec_that_claims_everything() -> Result<()> {
    let config = session_with(&["worker-1"])
        .with_extension(registry(ShuffleExec::register_proto)?);
    let ctx = SessionContext::new_with_config(config);
    // This codec would decode *any* payload into a `LegacyExec`; the name must
    // route around it.
    let codec = GreedyCodec {};

    let plan = Arc::new(ShuffleExec {
        stage: 9,
        pool: Arc::new(WorkerPool {
            endpoints: vec!["worker-1".to_string()],
        }),
        child: child(),
    });

    let decoded = decode(&encode(plan, &codec)?, &ctx, &codec)?;
    assert!(
        decoded.downcast_ref::<ShuffleExec>().is_some(),
        "the registry must take precedence over the codec, got {decoded:?}"
    );
    Ok(())
}

#[test]
fn a_named_plan_the_session_does_not_know_reports_the_missing_registration() -> Result<()>
{
    let codec = DefaultPhysicalExtensionCodec {};
    let writer = SessionContext::new_with_config(
        session_with(&["worker-1"])
            .with_extension(registry(ShuffleExec::register_proto)?),
    );
    let node = encode(
        Arc::new(ShuffleExec {
            stage: 1,
            pool: Arc::clone(
                &writer
                    .copied_config()
                    .get_extension::<WorkerPool>()
                    .expect("pool"),
            ),
            child: child(),
        }),
        &codec,
    )?;

    // A reader that registered a *different* plan: the fallback runs, fails,
    // and the error has to point at the missing registration rather than at the
    // codec's generic complaint.
    let reader = SessionContext::new_with_config(
        SessionConfig::new().with_extension(registry(SamplerExec::register_proto)?),
    );
    let err = decode(&node, &reader, &codec)
        .expect_err("an unregistered plan name must fail to decode");
    let err = err.to_string();
    assert!(err.contains(ShuffleExec::NAME), "unexpected error: {err}");
    assert!(
        err.contains("ProtoDecoderRegistry"),
        "unexpected error: {err}"
    );
    assert!(
        !err.contains("bug in DataFusion"),
        "a missing registration is a session-configuration mistake, not a bug: {err}"
    );
    assert!(err.contains(SamplerExec::NAME), "unexpected error: {err}");
    Ok(())
}

#[test]
fn a_registered_decoder_failing_does_not_fall_back_to_the_codec() -> Result<()> {
    // The point of the name is that it *decides* the decoder. Falling back to
    // the codec after a registered decoder failed would resurrect exactly the
    // wrong decode this replaces: `GreedyCodec` would happily turn a corrupt
    // ShuffleExec into a LegacyExec.
    let config = session_with(&["worker-1"])
        .with_extension(registry(ShuffleExec::register_proto)?);
    let ctx = SessionContext::new_with_config(config);

    let node = PhysicalPlanNode {
        physical_plan_type: Some(PhysicalPlanType::Extension(PhysicalExtensionNode {
            // Not a valid `ShuffleExecProto`: field 1 is declared `uint32` but
            // this is a length-delimited payload, so prost rejects it.
            node: vec![0x0a, 0x01, 0x00],
            inputs: vec![encode(child(), &DefaultPhysicalExtensionCodec {})?],
            plan_name: Some(ShuffleExec::NAME.to_string()),
        })),
    };

    let err = decode(&node, &ctx, &GreedyCodec {})
        .expect_err("a registered decoder's failure must be fatal");
    assert!(
        err.to_string().contains("failed to decode ShuffleExec"),
        "the registered decoder's own error must survive, got: {err}"
    );
    Ok(())
}

#[test]
fn the_plan_name_survives_the_wire_and_is_absent_for_old_writers() -> Result<()> {
    let config = session_with(&["worker-1"])
        .with_extension(registry(ShuffleExec::register_proto)?);
    let ctx = SessionContext::new_with_config(config);
    let codec = DefaultPhysicalExtensionCodec {};

    let node = encode(
        Arc::new(ShuffleExec {
            stage: 11,
            pool: Arc::new(WorkerPool {
                endpoints: vec!["worker-1".to_string()],
            }),
            child: child(),
        }),
        &codec,
    )?;

    // Through real bytes, not just the in-memory struct.
    let decoded = PhysicalPlanNode::decode(node.encode_to_vec().as_slice())
        .map_err(|e| internal_datafusion_err!("failed to decode the plan node: {e}"))?;
    assert_eq!(
        extension_of(&decoded).plan_name.as_deref(),
        Some(ShuffleExec::NAME)
    );
    assert_eq!(
        decode(&decoded, &ctx, &codec)?
            .downcast_ref::<ShuffleExec>()
            .expect("decoded plan must be a ShuffleExec")
            .stage,
        11
    );

    // A writer that predates the field emits the same bytes without field 3;
    // dropping it must read back as "unnamed", i.e. the codec path.
    let mut old_writer = node.clone();
    match &mut old_writer.physical_plan_type {
        Some(PhysicalPlanType::Extension(extension)) => extension.plan_name = None,
        other => panic!("expected an extension node, got {other:?}"),
    }
    let old_writer = PhysicalPlanNode::decode(old_writer.encode_to_vec().as_slice())
        .map_err(|e| internal_datafusion_err!("failed to decode the plan node: {e}"))?;
    assert_eq!(extension_of(&old_writer).plan_name, None);
    assert!(
        decode(&old_writer, &ctx, &codec).is_err(),
        "an unnamed node must reach the codec, which cannot decode it"
    );
    Ok(())
}

#[test]
fn a_named_plan_can_still_be_decoded_by_a_codec() -> Result<()> {
    // A name this session did not register is not fatal on its own, even
    // when the session has a registry with other plans in it: a codec that
    // understands the payload still decodes it, which is what keeps a mixed
    // fleet (some nodes upgraded, some not) working.
    let config =
        SessionConfig::new().with_extension(registry(SamplerExec::register_proto)?);
    let ctx = SessionContext::new_with_config(config);
    let node = PhysicalPlanNode {
        physical_plan_type: Some(PhysicalPlanType::Extension(PhysicalExtensionNode {
            node: b"legacy".to_vec(),
            inputs: vec![encode(child(), &DefaultPhysicalExtensionCodec {})?],
            plan_name: Some("some-crate.UnknownExec".to_string()),
        })),
    };

    let decoded = decode(&node, &ctx, &LegacyCodec {})?;
    assert!(decoded.downcast_ref::<LegacyExec>().is_some());
    Ok(())
}

#[test]
fn the_codecs_own_error_survives_the_missing_registration_hint() -> Result<()> {
    // The hint is added to whatever the codec returned, never substituted for
    // it: a codec can fail for a reason that has nothing to do with a missing
    // registration, and a caller matching on the error kind must still see the
    // kind the codec chose.
    let ctx = SessionContext::new_with_config(
        SessionConfig::new().with_extension(registry(SamplerExec::register_proto)?),
    );
    let node = PhysicalPlanNode {
        physical_plan_type: Some(PhysicalPlanType::Extension(PhysicalExtensionNode {
            node: b"whatever".to_vec(),
            inputs: vec![encode(child(), &DefaultPhysicalExtensionCodec {})?],
            plan_name: Some("some-crate.UnknownExec".to_string()),
        })),
    };

    let err = decode(&node, &ctx, &ExhaustedCodec {})
        .expect_err("the codec must fail for this payload");
    assert!(
        matches!(err.find_root(), DataFusionError::ResourcesExhausted(_)),
        "the codec's error kind must survive, got: {err:?}"
    );
    let text = err.to_string();
    assert!(
        text.contains("the decode buffer pool is empty"),
        "the codec's own message must survive: {text}"
    );
    assert!(
        text.contains("No decoder is registered")
            && text.contains("some-crate.UnknownExec"),
        "the missing-registration hint must be added: {text}"
    );
    Ok(())
}

#[tokio::test]
async fn roundtrip_table_function_expansion() -> Result<()> {
    use datafusion::physical_plan::collect;
    use datafusion_proto::bytes::{
        logical_plan_from_bytes, logical_plan_to_bytes, physical_plan_from_bytes,
        physical_plan_to_bytes,
    };

    let ctx = SessionContext::new_with_config(
        SessionConfig::new()
            .set_bool("datafusion.optimizer.enable_top_down_decorrelation", true),
    );
    let frame = ctx
        .sql(
            "SELECT o.id, u.value, u.ordinal
             FROM (VALUES (1, ARRAY[5, NULL, 5]), (2, ARRAY[4])) o(id, items)
             LEFT JOIN LATERAL UNNEST(o.items) WITH ORDINALITY u(value, ordinal)
               ON u.ordinal > 1 ORDER BY o.id, u.ordinal",
        )
        .await?;
    let receiver = SessionContext::new_with_config(
        SessionConfig::new()
            .set_bool("datafusion.optimizer.enable_top_down_decorrelation", false),
    );
    let expected = [
        "+----+-------+---------+",
        "| id | value | ordinal |",
        "+----+-------+---------+",
        "| 1  |       | 2       |",
        "| 1  | 5     | 3       |",
        "| 2  |       |         |",
        "+----+-------+---------+",
    ];
    let err = logical_plan_to_bytes(frame.logical_plan()).unwrap_err();
    datafusion_common::assert_contains!(err.to_string(), "unresolved lexical binding");
    let logical = frame.clone().into_optimized_plan()?;
    let encoded = logical_plan_to_bytes(&logical)?;
    let decoded = logical_plan_from_bytes(&encoded, &receiver.task_ctx())?;
    assert_eq!(logical.schema(), decoded.schema());
    let rows = receiver
        .execute_logical_plan(decoded)
        .await?
        .collect()
        .await?;
    datafusion::assert_batches_eq!(expected, &rows);

    let physical = frame.create_physical_plan().await?;
    let encoded = physical_plan_to_bytes(Arc::clone(&physical))?;
    let decoded = physical_plan_from_bytes(&encoded, &receiver.task_ctx())?;
    assert_eq!(physical.schema(), decoded.schema());
    let rows = collect(decoded, receiver.task_ctx()).await?;
    datafusion::assert_batches_eq!(expected, &rows);
    Ok(())
}

#[tokio::test]
async fn roundtrip_asof_expansion_child() -> Result<()> {
    use datafusion::physical_plan::collect;
    use datafusion::sql::unparser::plan_to_sql;
    use datafusion_proto::bytes::{
        logical_plan_from_bytes, logical_plan_to_bytes, physical_plan_from_bytes,
        physical_plan_to_bytes,
    };

    let sender = SessionContext::new_with_config(
        SessionConfig::new()
            .set_bool("datafusion.optimizer.enable_top_down_decorrelation", true),
    );
    let receiver = SessionContext::new_with_config(
        SessionConfig::new()
            .set_bool("datafusion.optimizer.enable_top_down_decorrelation", false),
    );
    let frame = sender
        .sql(
            "SELECT a.n, b.v, b.pos
         FROM (VALUES (1),(3)) a(n) ASOF JOIN (
             SELECT o.n, s.v, s.pos FROM (VALUES (2),(3)) o(n)
             CROSS JOIN LATERAL generate_series(1, o.n) WITH ORDINALITY s(v,pos)
         ) b MATCH_CONDITION (a.n >= b.v) ON a.n = b.n ORDER BY a.n",
        )
        .await?;
    let expected = [
        "+---+---+-----+",
        "| n | v | pos |",
        "+---+---+-----+",
        "| 1 |   |     |",
        "| 3 | 3 | 3   |",
        "+---+---+-----+",
    ];
    let logical = frame.clone().into_optimized_plan()?;
    let decoded =
        logical_plan_from_bytes(&logical_plan_to_bytes(&logical)?, &receiver.task_ctx())?;
    assert_eq!(logical.schema(), decoded.schema());
    let sql = plan_to_sql(&decoded)?.to_string();
    let restored = sender.sql(&sql).await?;
    assert_eq!(logical.schema().as_arrow(), restored.schema().as_arrow());
    datafusion::assert_batches_eq!(expected, &restored.collect().await?);
    let rows = receiver
        .execute_logical_plan(decoded)
        .await?
        .collect()
        .await?;
    datafusion::assert_batches_eq!(expected, &rows);

    let physical = frame.create_physical_plan().await?;
    let bytes = physical_plan_to_bytes(Arc::clone(&physical))?;
    let decoded = physical_plan_from_bytes(&bytes, &receiver.task_ctx())?;
    assert_eq!(physical.schema(), decoded.schema());
    datafusion::assert_batches_eq!(
        expected,
        &collect(decoded, receiver.task_ctx()).await?
    );
    Ok(())
}

#[tokio::test]
async fn roundtrip_table_function_prefix_and_check_wire_fields() -> Result<()> {
    use datafusion::physical_plan::{collect, displayable};
    use datafusion_proto::bytes::{physical_plan_from_bytes, physical_plan_to_bytes};

    let ctx = SessionContext::new_with_config(
        SessionConfig::new()
            .with_target_partitions(1)
            .set_bool("datafusion.optimizer.enable_top_down_decorrelation", true),
    );
    // The first series is larger than memory; the next occurrence would
    // raise a zero-step error if opened after the requested prefix.
    let physical = ctx
        .sql(
            "SELECT g.v AS payload, g.n AS pos
         FROM (VALUES (9223372036854775807::BIGINT, 1), (1, 0)) o(hi, step)
         CROSS JOIN LATERAL generate_series(1, o.hi, o.step) WITH ORDINALITY AS g(v,n)
         LIMIT 2",
        )
        .await?
        .create_physical_plan()
        .await?;
    let receiver = SessionContext::new();
    let encoded = physical_plan_to_bytes(Arc::clone(&physical))?;
    let decoded = physical_plan_from_bytes(&encoded, &receiver.task_ctx())?;
    assert_eq!(physical.schema(), decoded.schema());
    let rows = collect(decoded, receiver.task_ctx()).await?;
    datafusion::assert_batches_eq!(
        [
            "+---------+-----+",
            "| payload | pos |",
            "+---------+-----+",
            "| 1       | 1   |",
            "| 2       | 2   |",
            "+---------+-----+"
        ],
        &rows
    );

    let mut nodes = vec![&physical];
    let expansion = loop {
        let node = nodes.pop().unwrap_or_else(|| {
            panic!(
                "missing expansion in {}",
                displayable(physical.as_ref()).indent(true)
            )
        });
        if node.name() == "TableFunctionExpansionExec" {
            break node;
        }
        nodes.extend(node.children());
    };
    let encoded = physical_plan_to_bytes(Arc::clone(expansion))?;
    let node = PhysicalPlanNode::decode(encoded)
        .map_err(|err| DataFusionError::External(Box::new(err)))?;
    let Some(PhysicalPlanType::TableFunctionExpansion(expansion)) =
        node.physical_plan_type
    else {
        panic!("expected required expansion variant");
    };
    let mut missing = expansion.clone();
    missing.options.as_mut().unwrap().ordinality = None;
    let mut unknown = expansion.clone();
    unknown.options.as_mut().unwrap().kind = i32::MAX;
    let mut invalid = expansion;
    invalid
        .projection
        .as_mut()
        .expect("projected physical expansion")
        .indices[0] = u64::MAX;

    for (node, expected) in [
        (missing, "required field 'ordinality'"),
        (unknown, "Unknown TableFunctionExpansion kind"),
        (invalid, "out of bounds"),
    ] {
        let bytes = PhysicalPlanNode {
            physical_plan_type: Some(PhysicalPlanType::TableFunctionExpansion(node)),
        }
        .encode_to_vec();
        let err = physical_plan_from_bytes(&bytes, &receiver.task_ctx()).unwrap_err();
        datafusion_common::assert_contains!(err.to_string(), expected);
    }
    Ok(())
}

#[tokio::test]
async fn optimized_dependent_scalar_wire_reports_demand_and_preserves_error() -> Result<()>
{
    use datafusion_proto::bytes::{logical_plan_to_bytes, physical_plan_to_bytes};

    let ctx = SessionContext::new_with_config(
        SessionConfig::new()
            .set_bool("datafusion.optimizer.enable_top_down_decorrelation", true),
    );
    for requested in [false, true] {
        let frame = ctx
            .sql(&format!(
                "SELECT CASE WHEN o.active THEN
                (SELECT i.v FROM (VALUES (1, 2), (1, 3)) i(k, v) WHERE i.k = o.k)
                ELSE 7 END AS v FROM (VALUES (1, {requested})) o(k, active)",
            ))
            .await?;
        let raw = logical_plan_to_bytes(frame.logical_plan()).unwrap_err();
        datafusion_common::assert_contains!(raw.to_string(), "outer_ref(o.k)");
        let logical =
            logical_plan_to_bytes(&frame.clone().into_optimized_plan()?).unwrap_err();
        datafusion_common::assert_contains!(
            logical.to_string(),
            "dependent scalar demand"
        );
        let physical =
            physical_plan_to_bytes(frame.clone().create_physical_plan().await?)
                .unwrap_err();
        datafusion_common::assert_contains!(
            physical.to_string(),
            "dependent scalar demand"
        );
        if requested {
            let err = frame.collect().await.unwrap_err();
            datafusion_common::assert_contains!(err.to_string(), "more than one row");
        } else {
            let rows = frame.collect().await?;
            datafusion::assert_batches_eq!(
                ["+---+", "| v |", "+---+", "| 7 |", "+---+"],
                &rows
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn live_prefix_subquery_reports_unsupported_physical_wire() -> Result<()> {
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::catalog::streaming::StreamingTable;
    use datafusion::physical_plan::memory::MemoryStream;
    use datafusion::physical_plan::streaming::PartitionStream;
    use datafusion::physical_plan::{collect, displayable};
    use datafusion_proto::bytes::physical_plan_to_bytes;

    #[derive(Debug)]
    struct PrefixInput(RecordBatch);

    impl PartitionStream for PrefixInput {
        fn schema(&self) -> &SchemaRef {
            self.0.schema_ref()
        }

        fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
            Box::pin(
                MemoryStream::try_new(vec![self.0.clone()], self.0.schema(), None)
                    .unwrap(),
            )
        }
    }

    let ctx = SessionContext::new_with_config(
        SessionConfig::new()
            .set_bool("datafusion.optimizer.enable_top_down_decorrelation", true),
    );
    let input =
        RecordBatch::try_new(schema(), vec![Arc::new(Int64Array::from(vec![1]))])?;
    ctx.register_table(
        "live_input",
        Arc::new(
            StreamingTable::try_new(input.schema(), vec![Arc::new(PrefixInput(input))])?
                .with_infinite_table(true),
        ),
    )?;
    let physical = ctx
        .sql("SELECT 1 = ANY (SELECT a FROM live_input) AS matched")
        .await?
        .create_physical_plan()
        .await?;
    datafusion_common::assert_contains!(
        displayable(physical.as_ref()).indent(false).to_string(),
        "PrefixSubqueryExec"
    );
    let error = physical_plan_to_bytes(Arc::clone(&physical)).unwrap_err();
    datafusion_common::assert_contains!(error.to_string(), "live prefix subquery demand");
    let rows = collect(physical, ctx.task_ctx()).await?;
    datafusion::assert_batches_eq!(
        [
            "+---------+",
            "| matched |",
            "+---------+",
            "| true    |",
            "+---------+"
        ],
        &rows
    );
    Ok(())
}
