// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Name-keyed decoding for extension [`ExecutionPlan`]s.
//!
//! A built-in plan has a `PhysicalPlanType` variant of its own, so the wire
//! format names it. Extension plans all share `PhysicalExtensionNode`, which
//! carried no discriminator, so the `PhysicalExtensionCodec` *was* the
//! discriminator — and `ComposedPhysicalExtensionCodec` resolves by
//! registration order, which two independent crates cannot agree on.
//!
//! An extension plan implements [`ExtensionPlanFromProto`] instead, and
//! [`ExtensionPlanFromProto::register_proto`] puts its decoder in the
//! [`ProtoDecoderRegistry`] the decoding session carries. Lookup is by name,
//! so registration order does not matter. Built-ins cannot be registered;
//! anything unnamed or unregistered still takes the codec chain, unchanged.
//!
//! This is only the `ExecutionPlan` face of the registry: the store is shared
//! with every other extension kind, keyed by the trait as well as the name.
//! `datafusion-examples/examples/proto/extension_plan_registry.rs` is a
//! worked example.

use std::sync::Arc;

use datafusion_common::Result;
use datafusion_proto_models::ProtoDecoderRegistry;
use datafusion_proto_models::protobuf::PhysicalPlanNode;
use datafusion_proto_models::protobuf::physical_plan_node::PhysicalPlanType;

use crate::ExecutionPlan;
use crate::proto::ExecutionPlanDecodeCtx;

/// The wire name of an extension [`ExecutionPlan`], and the constructor that
/// rebuilds it.
///
/// Only extension plans implement this, so a built-in cannot be registered by
/// mistake. One impl block carries both halves, and
/// [`ExecutionPlan::try_to_proto`] writes the matching node:
///
/// ```ignore
/// impl ExecutionPlan for MyExec {
///     fn try_to_proto(
///         &self,
///         ctx: &ExecutionPlanEncodeCtx<'_>,
///     ) -> Result<Option<PhysicalPlanNode>> {
///         // Stamps `Self::NAME`, so the encoded name and the registry key
///         // cannot drift apart.
///         Ok(Some(ctx.extension_node::<Self>(self.payload()?, self.children())?))
///     }
/// }
///
/// impl ExtensionPlanFromProto for MyExec {
///     const NAME: &'static str = "my-crate.MyExec";
///
///     fn try_from_proto(
///         node: &PhysicalPlanNode,
///         ctx: &ExecutionPlanDecodeCtx<'_>,
///     ) -> Result<Arc<dyn ExecutionPlan>> {
///         let extension = expect_plan_variant!(node, PhysicalPlanType::Extension, "Extension");
///         let children = ctx.decode_children(&extension.inputs)?;
///         my_plan_from_bytes(&extension.node, children)
///     }
/// }
/// ```
///
/// See the [`extension_crate` example] for a complete crate that registers
/// its expressions, plans and file sources with one function.
///
/// [`extension_crate` example]: https://github.com/apache/datafusion/blob/main/datafusion-examples/examples/proto/extension_crate.rs
pub trait ExtensionPlanFromProto: ExecutionPlan + Sized {
    /// The name this plan type is written and registered under.
    ///
    /// Namespace it with the owning crate (`"my-crate.MyExec"`) so that a
    /// collision between two independent crates surfaces as a registration
    /// error rather than as a wrong decode. Never write it by hand on the
    /// wire: [`ExecutionPlanEncodeCtx::extension_node`] stamps it for you.
    ///
    /// [`ExecutionPlanEncodeCtx::extension_node`]: crate::proto::ExecutionPlanEncodeCtx::extension_node
    const NAME: &'static str;

    /// Rebuild the plan from the `PhysicalPlanNode` its
    /// [`ExecutionPlan::try_to_proto`] wrote.
    ///
    /// Match the `Extension` variant (`expect_plan_variant!`), read the
    /// payload from `node`, and decode `inputs` with
    /// [`ExecutionPlanDecodeCtx::decode_children`]. `ctx` also carries the
    /// decoding session, so a plan that rebuilds session state at decode time
    /// can do so.
    fn try_from_proto(
        node: &PhysicalPlanNode,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>>;

    /// Register this plan's decoder in `registry`, under [`Self::NAME`].
    ///
    /// Registering the same type twice is a no-op. A *different* type under a
    /// name that is already taken is an error, so a collision shows here and
    /// not as a wrong decode. The name is scoped to `dyn ExecutionPlan`, so an
    /// expression or a data source can use the same name in the same registry.
    ///
    /// Add it to the session's registry with
    /// `config.update_extension(MyExec::register_proto)?`, which keeps the decoders
    /// that other libraries added. See [`ProtoDecoderRegistry`].
    ///
    /// A built-in plan does not implement this trait, so it cannot be
    /// registered:
    ///
    /// ```compile_fail
    /// use datafusion_physical_plan::filter::FilterExec;
    /// use datafusion_physical_plan::proto::{ExtensionPlanFromProto, ProtoDecoderRegistry};
    ///
    /// let mut registry = ProtoDecoderRegistry::new();
    /// FilterExec::register_proto(&mut registry).unwrap();
    /// ```
    ///
    /// The same imports without that call compile, so the failure above is
    /// the missing implementation and not a bad path:
    ///
    /// ```
    /// use datafusion_physical_plan::filter::FilterExec;
    /// #[allow(unused_imports)]
    /// use datafusion_physical_plan::proto::{ExtensionPlanFromProto, ProtoDecoderRegistry};
    ///
    /// let mut registry = ProtoDecoderRegistry::new();
    /// let _ = (FilterExec::try_from_proto, &mut registry);
    /// ```
    fn register_proto(registry: &mut ProtoDecoderRegistry) -> Result<()> {
        registry.register_decoder::<dyn ExecutionPlan, Self, ExecutionPlanDecoder>(
            Self::NAME,
            ExecutionPlanDecoder::Static(Self::try_from_proto),
        )
    }
}

/// Register a dynamic extension [`ExecutionPlan`] decoder in `registry` under
/// `name`.
///
/// `owner_id` identifies the caller for idempotent re-registration; see
/// [`ProtoDecoderRegistry::register_dynamic_decoder`].
///
/// # Public Only for Internal Use:
///
/// This is not a public API and is for internal use only; see [API policy] for details.
///
/// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
#[doc(hidden)]
pub fn register_execution_plan_decoder<F>(
    registry: &mut ProtoDecoderRegistry,
    name: &str,
    owner_id: Option<usize>,
    decoder: F,
) -> Result<()>
where
    F: Fn(
            &PhysicalPlanNode,
            &ExecutionPlanDecodeCtx<'_>,
        ) -> Result<Arc<dyn ExecutionPlan>>
        + Send
        + Sync
        + 'static,
{
    registry.register_dynamic_decoder::<dyn ExecutionPlan, ExecutionPlanDecoder>(
        name,
        owner_id,
        ExecutionPlanDecoder::Dynamic(Box::new(decoder)),
    )
}

/// How this facade stores a decoder in the shared registry: a plain function
/// pointer for static [`ExtensionPlanFromProto`] registrations, or a boxed
/// closure for dynamic registrations.
///
/// Deliberately private, and the same type on both registration and
/// [`decode_execution_plan`].
type DynamicExecutionPlanDecoderFn = Box<
    dyn Fn(
            &PhysicalPlanNode,
            &ExecutionPlanDecodeCtx<'_>,
        ) -> Result<Arc<dyn ExecutionPlan>>
        + Send
        + Sync,
>;

enum ExecutionPlanDecoder {
    Static(
        fn(
            &PhysicalPlanNode,
            &ExecutionPlanDecodeCtx<'_>,
        ) -> Result<Arc<dyn ExecutionPlan>>,
    ),
    Dynamic(DynamicExecutionPlanDecoderFn),
}

impl ExecutionPlanDecoder {
    fn call(
        &self,
        node: &PhysicalPlanNode,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        match self {
            Self::Static(f) => f(node, ctx),
            Self::Dynamic(f) => f(node, ctx),
        }
    }
}

/// Decode `node` with the extension plan decoder registered under the name
/// `node` carries.
///
/// The name is read from the node's `Extension` variant rather than passed in,
/// so a caller cannot pair a node with a name it does not carry.
///
/// `None` means "this node names no extension plan decoder of ours": it is not
/// an extension node, it carries no name, or no registered name matches. The
/// caller then falls back to the `PhysicalExtensionCodec` chain.
/// `Some(Err(..))` means the decoder that *does* own the name failed, which is
/// fatal: falling back there would let another codec decode the payload
/// wrongly, the very thing the name exists to prevent.
///
/// Not intended as public API: `datafusion-proto` drives decoding and is the
/// only intended caller. It is `pub` only because that call crosses a crate
/// boundary, so it is hidden from the docs and may change without notice.
#[doc(hidden)]
pub fn decode_execution_plan(
    registry: &ProtoDecoderRegistry,
    node: &PhysicalPlanNode,
    ctx: &ExecutionPlanDecodeCtx<'_>,
) -> Option<Result<Arc<dyn ExecutionPlan>>> {
    let name = plan_name(node)?;
    let decoder = registry.decoder::<dyn ExecutionPlan, ExecutionPlanDecoder>(name)?;
    Some(decoder.call(node, ctx))
}

/// Every extension plan name registered in `registry`, in arbitrary order.
///
/// Names registered for another kind are not included.
pub fn execution_plan_names(
    registry: &ProtoDecoderRegistry,
) -> impl Iterator<Item = &str> {
    registry.names::<dyn ExecutionPlan>()
}

/// The registry name `node` was written with, if it is an extension node that
/// carries one.
fn plan_name(node: &PhysicalPlanNode) -> Option<&str> {
    match node.physical_plan_type.as_ref()? {
        PhysicalPlanType::Extension(extension) => extension.plan_name.as_deref(),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto_test_util::registry_test_plan::{
        OtherRegisteredExec, RegisteredExec, RegisteredExecClone, UnnamedExec,
    };

    /// Two libraries add to one session's registry, and neither discards the
    /// other's decoders. A config cloned before the second one adds is not
    /// changed.
    #[test]
    fn libraries_add_to_one_session_registry() -> Result<()> {
        use datafusion_execution::config::SessionConfig;

        let mut config = SessionConfig::new();
        config.update_extension(RegisteredExec::register_proto)?;
        let before = config.clone();
        config.update_extension(OtherRegisteredExec::register_proto)?;

        let names = |config: &SessionConfig| {
            let registry = config.get_extension::<ProtoDecoderRegistry>().unwrap();
            let mut names: Vec<String> = execution_plan_names(&registry)
                .map(str::to_string)
                .collect();
            names.sort();
            names
        };
        let mut expected = vec![
            RegisteredExec::NAME.to_string(),
            OtherRegisteredExec::NAME.to_string(),
        ];
        expected.sort();
        assert_eq!(names(&config), expected);
        assert_eq!(names(&before), [RegisteredExec::NAME]);
        Ok(())
    }

    #[test]
    fn register_is_idempotent_for_the_same_type() -> Result<()> {
        let mut registry = ProtoDecoderRegistry::new();
        RegisteredExec::register_proto(&mut registry)?;
        RegisteredExec::register_proto(&mut registry)?;

        assert_eq!(execution_plan_names(&registry).count(), 1);
        assert!(execution_plan_names(&registry).any(|name| name == RegisteredExec::NAME));
        Ok(())
    }

    #[test]
    fn register_rejects_a_name_collision_between_types() -> Result<()> {
        let mut registry = ProtoDecoderRegistry::new();
        RegisteredExec::register_proto(&mut registry)?;

        // A distinct type declaring the same `NAME`: the collision two
        // independent crates could hit, caught at registration.
        let err = RegisteredExecClone::register_proto(&mut registry)
            .expect_err("colliding registration must fail");
        assert!(
            err.to_string().contains(RegisteredExec::NAME)
                && err.to_string().contains("already registered"),
            "unexpected error: {err}"
        );
        Ok(())
    }

    #[test]
    fn register_keeps_distinct_names_apart() -> Result<()> {
        let mut registry = ProtoDecoderRegistry::new();
        RegisteredExec::register_proto(&mut registry)?;
        OtherRegisteredExec::register_proto(&mut registry)?;

        assert_eq!(execution_plan_names(&registry).count(), 2);
        let mut names: Vec<&str> = execution_plan_names(&registry).collect();
        names.sort_unstable();
        assert_eq!(names, vec![OtherRegisteredExec::NAME, RegisteredExec::NAME]);
        assert!(!execution_plan_names(&registry).any(|name| name == "not.registered"));
        Ok(())
    }

    #[test]
    fn register_rejects_an_empty_plan_name() {
        let mut registry = ProtoDecoderRegistry::new();
        let err = UnnamedExec::register_proto(&mut registry)
            .expect_err("an empty NAME must fail");
        assert!(
            err.to_string().contains("empty name"),
            "unexpected error: {err}"
        );
        assert!(execution_plan_names(&registry).next().is_none());
    }

    #[test]
    fn a_name_registered_for_another_kind_is_not_an_execution_plan() -> Result<()> {
        // One session carries one registry, so the `ExecutionPlan` face must
        // not see a name another kind registered, and must not collide with it.
        trait OtherKind {}
        let mut registry = ProtoDecoderRegistry::new();
        registry.register_decoder::<dyn OtherKind, u8, u32>(RegisteredExec::NAME, 7)?;

        assert!(execution_plan_names(&registry).next().is_none());
        RegisteredExec::register_proto(&mut registry)?;
        assert_eq!(
            execution_plan_names(&registry).collect::<Vec<_>>(),
            vec![RegisteredExec::NAME]
        );
        Ok(())
    }

    #[test]
    fn dynamic_closure_decoder_captures_state_and_coexists_with_static() -> Result<()> {
        use crate::proto_test_util::StubPlanDecoder;
        use datafusion_proto_models::protobuf::PhysicalExtensionNode;

        let mut registry = ProtoDecoderRegistry::new();
        RegisteredExec::register_proto(&mut registry)?;

        let prefix = "runtime-state".to_string();
        register_execution_plan_decoder(
            &mut registry,
            "test.DynamicPlan",
            Some(1),
            move |node, ctx| {
                let Some(PhysicalPlanType::Extension(extension)) =
                    node.physical_plan_type.as_ref()
                else {
                    unreachable!("test sends an Extension node");
                };
                let children = ctx.decode_children(&extension.inputs)?;
                let payload = String::from_utf8_lossy(&extension.node);
                Ok(Arc::new(RegisteredExec::new(
                    format!("{prefix}:{payload}"),
                    children,
                )))
            },
        )?;

        let stub_decoder = StubPlanDecoder::ok();
        let ctx = ExecutionPlanDecodeCtx::new(&stub_decoder);

        let dyn_node = PhysicalPlanNode {
            physical_plan_type: Some(PhysicalPlanType::Extension(
                PhysicalExtensionNode {
                    node: b"hello".to_vec(),
                    inputs: vec![],
                    plan_name: Some("test.DynamicPlan".to_string()),
                },
            )),
        };
        let decoded_dyn = decode_execution_plan(&registry, &dyn_node, &ctx)
            .expect("dynamic plan decoder must match")?;
        let dyn_plan = decoded_dyn
            .downcast_ref::<RegisteredExec>()
            .expect("must decode to RegisteredExec");
        assert_eq!(dyn_plan.payload, "runtime-state:hello");

        let static_node = PhysicalPlanNode {
            physical_plan_type: Some(PhysicalPlanType::Extension(
                PhysicalExtensionNode {
                    node: b"world".to_vec(),
                    inputs: vec![],
                    plan_name: Some(RegisteredExec::NAME.to_string()),
                },
            )),
        };
        let decoded_static = decode_execution_plan(&registry, &static_node, &ctx)
            .expect("static plan decoder must match")?;
        let static_plan = decoded_static
            .downcast_ref::<RegisteredExec>()
            .expect("must decode to RegisteredExec");
        assert_eq!(static_plan.payload, "world");

        let mut names: Vec<&str> = execution_plan_names(&registry).collect();
        names.sort_unstable();
        let mut expected = vec!["test.DynamicPlan", RegisteredExec::NAME];
        expected.sort_unstable();
        assert_eq!(names, expected);
        Ok(())
    }

    #[test]
    fn dynamic_decoder_rejects_collisions_and_empty_name() -> Result<()> {
        use datafusion_common::not_impl_err;

        let mut registry = ProtoDecoderRegistry::new();

        // Empty name fails.
        let err = register_execution_plan_decoder(&mut registry, "", None, |_, _| {
            not_impl_err!("unused")
        })
        .expect_err("empty name must fail");
        assert!(err.to_string().contains("empty name"), "{err}");

        // Same owner_id is idempotent.
        register_execution_plan_decoder(
            &mut registry,
            "test.DynOwned",
            Some(7),
            |_, _| not_impl_err!("unused"),
        )?;
        register_execution_plan_decoder(
            &mut registry,
            "test.DynOwned",
            Some(7),
            |_, _| not_impl_err!("unused"),
        )?;
        let err = register_execution_plan_decoder(
            &mut registry,
            "test.DynOwned",
            Some(8),
            |_, _| not_impl_err!("unused"),
        )
        .expect_err("different owner_id must fail");
        assert!(err.to_string().contains("already registered"), "{err}");

        // Anonymous -> anonymous collision fails.
        register_execution_plan_decoder(&mut registry, "test.DynPlan", None, |_, _| {
            not_impl_err!("unused")
        })?;
        let err = register_execution_plan_decoder(
            &mut registry,
            "test.DynPlan",
            None,
            |_, _| not_impl_err!("unused"),
        )
        .expect_err("duplicate dynamic name must fail");
        assert!(err.to_string().contains("already registered"), "{err}");

        // Static -> dynamic collision fails.
        RegisteredExec::register_proto(&mut registry)?;
        let err = register_execution_plan_decoder(
            &mut registry,
            RegisteredExec::NAME,
            Some(7),
            |_, _| not_impl_err!("unused"),
        )
        .expect_err("dynamic colliding with static must fail");
        assert!(err.to_string().contains("already registered"), "{err}");

        // Dynamic -> static collision fails.
        let mut registry2 = ProtoDecoderRegistry::new();
        register_execution_plan_decoder(
            &mut registry2,
            RegisteredExec::NAME,
            Some(7),
            |_, _| not_impl_err!("unused"),
        )?;
        let err = RegisteredExec::register_proto(&mut registry2)
            .expect_err("static colliding with dynamic must fail");
        assert!(err.to_string().contains("already registered"), "{err}");
        Ok(())
    }
}
