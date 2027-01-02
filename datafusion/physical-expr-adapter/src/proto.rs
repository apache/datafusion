// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Protobuf serialization and name-keyed registry support for
//! [`PhysicalExprAdapterFactory`].
//!
//! [`DefaultPhysicalExprAdapterFactory`] is omitted from the wire (`None`),
//! and decoded back when the wire field is absent. Custom factories implement
//! [`PhysicalExprAdapterFactory::try_to_proto`] together with
//! [`ExtensionExprAdapterFactoryFromProto`] and register themselves into the
//! session's [`ProtoDecoderRegistry`] via
//! [`ExtensionExprAdapterFactoryFromProto::register_proto`].
//!
//! Factories that wrap an inner [`PhysicalExprAdapterFactory`] serialize and
//! deserialize their inner factory recursively using
//! [`ExprAdapterEncodeCtx::encode_factory`] and
//! [`ExprAdapterDecodeCtx::decode_factory`].

use std::sync::Arc;

use arrow::datatypes::Schema;
use datafusion_common::{DataFusionError, Result, not_impl_err};
use datafusion_physical_expr_common::physical_expr::PhysicalExpr;
use datafusion_physical_expr_common::physical_expr::proto_decode::PhysicalExprDecode;
use datafusion_physical_expr_common::physical_expr::proto_encode::PhysicalExprEncode;
pub use datafusion_proto_models::ProtoDecoderRegistry;
use datafusion_proto_models::protobuf::{
    ExtensionExprAdapterFactoryNode, PhysicalExprNode,
};

use crate::schema_rewriter::{
    DefaultPhysicalExprAdapterFactory, PhysicalExprAdapterFactory,
};

/// The wire name of an extension [`PhysicalExprAdapterFactory`], and the
/// constructor that rebuilds it.
///
/// Built-in [`DefaultPhysicalExprAdapterFactory`] does not implement this
/// trait and cannot be registered; it is represented by `None` on the wire.
///
/// ```ignore
/// impl PhysicalExprAdapterFactory for MyAdapterFactory {
///     // ...
///     fn try_to_proto(
///         &self,
///         ctx: &ExprAdapterEncodeCtx<'_>,
///     ) -> Result<Option<ExtensionExprAdapterFactoryNode>> {
///         Ok(Some(ctx.extension_node::<Self>(self.to_bytes()?)))
///     }
/// }
///
/// impl ExtensionExprAdapterFactoryFromProto for MyAdapterFactory {
///     const NAME: &'static str = "my_crate.MyAdapterFactory";
///
///     fn try_from_proto(
///         payload: &[u8],
///         _ctx: &ExprAdapterDecodeCtx<'_>,
///     ) -> Result<Arc<dyn PhysicalExprAdapterFactory>> {
///         Ok(Arc::new(Self::from_bytes(payload)?))
///     }
/// }
///
/// let mut config = SessionConfig::new();
/// config.update_extension(MyAdapterFactory::register_proto)?;
/// ```
pub trait ExtensionExprAdapterFactoryFromProto:
    PhysicalExprAdapterFactory + Sized
{
    /// The name this factory type is written and registered under.
    ///
    /// Namespace it with the owning crate (`"my_crate.MyAdapterFactory"`), so
    /// that a collision between two independent crates is a registration error
    /// and not a wrong decode. Never write it by hand on the wire:
    /// [`ExprAdapterEncodeCtx::extension_node`] stamps it for you.
    const NAME: &'static str;

    /// Rebuild the factory from the payload of its
    /// [`ExtensionExprAdapterFactoryNode`].
    ///
    /// Wrapping factories can decode an inner factory recursively via
    /// [`ExprAdapterDecodeCtx::decode_factory`].
    fn try_from_proto(
        payload: &[u8],
        ctx: &ExprAdapterDecodeCtx<'_>,
    ) -> Result<Arc<dyn PhysicalExprAdapterFactory>>;

    /// Register this factory's decoder in `registry`, under [`Self::NAME`].
    ///
    /// Registering the same type twice is a no-op. A different type under a
    /// name that is already taken is an error, and so is an empty name. The
    /// name is scoped to `dyn PhysicalExprAdapterFactory`.
    ///
    /// Add it to the session's registry with
    /// `config.update_extension(MyAdapterFactory::register_proto)?`, which
    /// keeps the decoders that other libraries added.
    ///
    /// The built-in [`DefaultPhysicalExprAdapterFactory`] does not implement
    /// this trait, so it cannot be registered:
    ///
    /// ```compile_fail
    /// use datafusion_physical_expr_adapter::{
    ///     DefaultPhysicalExprAdapterFactory, ExtensionExprAdapterFactoryFromProto,
    ///     ProtoDecoderRegistry,
    /// };
    ///
    /// let mut registry = ProtoDecoderRegistry::new();
    /// DefaultPhysicalExprAdapterFactory::register_proto(&mut registry).unwrap();
    /// ```
    fn register_proto(registry: &mut ProtoDecoderRegistry) -> Result<()> {
        registry.register_decoder::<
            dyn PhysicalExprAdapterFactory,
            Self,
            ExprAdapterFactoryDecoder,
        >(Self::NAME, Self::try_from_proto)
    }
}

type ExprAdapterFactoryDecoder =
    fn(&[u8], &ExprAdapterDecodeCtx<'_>) -> Result<Arc<dyn PhysicalExprAdapterFactory>>;

/// Every extension [`PhysicalExprAdapterFactory`] name registered in
/// `registry`, in arbitrary order.
///
/// Names registered for another kind are not included.
pub fn expr_adapter_factory_names(
    registry: &ProtoDecoderRegistry,
) -> impl Iterator<Item = &str> {
    registry.names::<dyn PhysicalExprAdapterFactory>()
}

/// Context handed to [`PhysicalExprAdapterFactory::try_to_proto`].
///
/// Provides [`Self::extension_node`] to stamp the factory's registered wire
/// name onto the payload, [`Self::encode_expr`] for factories that hold
/// expressions, and [`Self::encode_factory`] for wrapping factories that embed
/// an inner [`PhysicalExprAdapterFactory`].
pub struct ExprAdapterEncodeCtx<'a> {
    encoder: &'a dyn PhysicalExprEncode,
}

impl<'a> ExprAdapterEncodeCtx<'a> {
    /// Create a new encode context that encodes expressions with `encoder`.
    pub fn new(encoder: &'a dyn PhysicalExprEncode) -> Self {
        Self { encoder }
    }

    /// Encode an expression that the factory holds, such as a default value
    /// for a column.
    pub fn encode_expr(&self, expr: &Arc<dyn PhysicalExpr>) -> Result<PhysicalExprNode> {
        self.encoder.encode(expr)
    }

    /// Build an [`ExtensionExprAdapterFactoryNode`] for `T`: carrying
    /// `payload` and stamped with `T`'s
    /// [`NAME`](ExtensionExprAdapterFactoryFromProto::NAME).
    pub fn extension_node<T: ExtensionExprAdapterFactoryFromProto>(
        &self,
        payload: Vec<u8>,
    ) -> ExtensionExprAdapterFactoryNode {
        ExtensionExprAdapterFactoryNode {
            name: T::NAME.to_string(),
            payload,
        }
    }

    /// Encode `factory` into an optional [`ExtensionExprAdapterFactoryNode`].
    ///
    /// | Factory | Result |
    /// |---|---|
    /// | [`DefaultPhysicalExprAdapterFactory`] | `Ok(None)` |
    /// | [`try_to_proto`] returns a node | `Ok(Some(node))` |
    /// | [`is_equivalent_to_default`] returns `true` | `Ok(None)` |
    /// | Any other factory | `NotImplemented` error |
    ///
    /// [`try_to_proto`]: PhysicalExprAdapterFactory::try_to_proto
    /// [`is_equivalent_to_default`]: PhysicalExprAdapterFactory::is_equivalent_to_default
    pub fn encode_factory(
        &self,
        factory: &Arc<dyn PhysicalExprAdapterFactory>,
    ) -> Result<Option<ExtensionExprAdapterFactoryNode>> {
        if factory.is::<DefaultPhysicalExprAdapterFactory>() {
            return Ok(None);
        }
        if let Some(node) = factory.try_to_proto(self)? {
            return Ok(Some(node));
        }
        if factory.is_equivalent_to_default() {
            return Ok(None);
        }
        not_impl_err!(
            "PhysicalExprAdapterFactory {factory:?} cannot be serialized: \
             implement PhysicalExprAdapterFactory::try_to_proto and \
             ExtensionExprAdapterFactoryFromProto"
        )
    }
}

/// Context handed to [`ExtensionExprAdapterFactoryFromProto::try_from_proto`].
///
/// Provides [`Self::decode_expr`] and [`Self::session`] for factories that hold
/// expressions or read the session, and [`Self::decode_factory`] for wrapping
/// factories that embed an inner [`PhysicalExprAdapterFactory`].
pub struct ExprAdapterDecodeCtx<'a> {
    decoder: &'a dyn PhysicalExprDecode,
    registry: Option<&'a ProtoDecoderRegistry>,
}

impl<'a> ExprAdapterDecodeCtx<'a> {
    /// Create a new decode context that decodes expressions with `decoder`, and
    /// nested factories with the decoders in `registry`.
    pub fn new(
        decoder: &'a dyn PhysicalExprDecode,
        registry: Option<&'a ProtoDecoderRegistry>,
    ) -> Self {
        Self { decoder, registry }
    }

    /// Decode an expression against `input_schema`. This is the counterpart of
    /// [`ExprAdapterEncodeCtx::encode_expr`].
    pub fn decode_expr(
        &self,
        node: &PhysicalExprNode,
        input_schema: &Schema,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        self.decoder.decode(node, input_schema)
    }

    /// The session this decode runs under, if the decoder supplied one and it
    /// is a `T`.
    ///
    /// `datafusion-proto` supplies its `TaskContext`, so a factory calls
    /// `ctx.session::<TaskContext>()`. The session is type-erased because this
    /// crate does not depend on the crate that defines `TaskContext`.
    pub fn session<T: 'static>(&self) -> Option<&T> {
        self.decoder.session()?.downcast_ref()
    }

    /// Decode an optional [`ExtensionExprAdapterFactoryNode`] into a
    /// [`PhysicalExprAdapterFactory`].
    ///
    /// Returns [`DefaultPhysicalExprAdapterFactory`] when `node` is `None`.
    /// When `node` is `Some`, looks up `node.name` in the attached
    /// [`ProtoDecoderRegistry`] and invokes its decoder, returning a `Plan`
    /// error if no decoder is registered for that name.
    pub fn decode_factory(
        &self,
        node: Option<&ExtensionExprAdapterFactoryNode>,
    ) -> Result<Arc<dyn PhysicalExprAdapterFactory>> {
        let Some(node) = node else {
            return Ok(Arc::new(DefaultPhysicalExprAdapterFactory));
        };
        let decoder = self.registry.and_then(|registry| {
            registry.decoder::<dyn PhysicalExprAdapterFactory, ExprAdapterFactoryDecoder>(
                &node.name,
            )
        });
        match decoder {
            Some(decoder) => decoder(&node.payload, self),
            None => Err(unregistered_extension_err(
                &node.name,
                self.registry
                    .map(|registry| expr_adapter_factory_names(registry).collect())
                    .unwrap_or_default(),
            )),
        }
    }
}

fn unregistered_extension_err(name: &str, mut registered: Vec<&str>) -> DataFusionError {
    registered.sort_unstable();
    let registered = if registered.is_empty() {
        "none".to_string()
    } else {
        registered.join(", ")
    };
    DataFusionError::Plan(format!(
        "No decoder is registered for the extension PhysicalExprAdapterFactory \
         '{name}'. Register it in the ProtoDecoderRegistry attached to the \
         decoding session's SessionConfig. Registered extension \
         PhysicalExprAdapterFactory names: {registered}"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::SchemaRef;
    use datafusion_common::internal_err;

    use crate::schema_rewriter::{DefaultPhysicalExprAdapter, PhysicalExprAdapter};

    /// Codec for factories that hold no expressions.
    struct NoExprs;

    impl PhysicalExprEncode for NoExprs {
        fn encode(&self, _expr: &Arc<dyn PhysicalExpr>) -> Result<PhysicalExprNode> {
            internal_err!("unexpected expression")
        }
    }

    impl PhysicalExprDecode for NoExprs {
        fn decode(
            &self,
            _node: &PhysicalExprNode,
            _schema: &Schema,
        ) -> Result<Arc<dyn PhysicalExpr>> {
            internal_err!("unexpected expression")
        }
    }

    macro_rules! stub_factory {
        ($name:ident) => {
            #[derive(Debug)]
            struct $name;

            impl PhysicalExprAdapterFactory for $name {
                fn create(
                    &self,
                    logical_file_schema: SchemaRef,
                    physical_file_schema: SchemaRef,
                ) -> Result<Arc<dyn PhysicalExprAdapter>> {
                    Ok(Arc::new(DefaultPhysicalExprAdapter::new(
                        logical_file_schema,
                        physical_file_schema,
                    )))
                }
            }
        };
        ($name:ident, $wire_name:expr) => {
            stub_factory!($name);

            impl ExtensionExprAdapterFactoryFromProto for $name {
                const NAME: &'static str = $wire_name;

                fn try_from_proto(
                    _payload: &[u8],
                    _ctx: &ExprAdapterDecodeCtx<'_>,
                ) -> Result<Arc<dyn PhysicalExprAdapterFactory>> {
                    internal_err!("registration-only test factory")
                }
            }
        };
    }

    stub_factory!(NonSerializableFactory);
    stub_factory!(RegisteredFactory, "test.RegisteredFactory");
    stub_factory!(CollidingFactory, "test.RegisteredFactory");
    stub_factory!(OtherFactory, "other.OtherFactory");
    stub_factory!(UnnamedFactory, "");

    /// Relies on `is_equivalent_to_default` instead of `try_to_proto`.
    #[derive(Debug)]
    struct TransparentFactory;

    impl PhysicalExprAdapterFactory for TransparentFactory {
        fn create(
            &self,
            logical_file_schema: SchemaRef,
            physical_file_schema: SchemaRef,
        ) -> Result<Arc<dyn PhysicalExprAdapter>> {
            DefaultPhysicalExprAdapterFactory
                .create(logical_file_schema, physical_file_schema)
        }

        fn is_equivalent_to_default(&self) -> bool {
            true
        }
    }

    #[derive(Debug, PartialEq, Eq)]
    struct TaggedFactory {
        tag: u32,
    }

    impl PhysicalExprAdapterFactory for TaggedFactory {
        fn create(
            &self,
            logical_file_schema: SchemaRef,
            physical_file_schema: SchemaRef,
        ) -> Result<Arc<dyn PhysicalExprAdapter>> {
            Ok(Arc::new(DefaultPhysicalExprAdapter::new(
                logical_file_schema,
                physical_file_schema,
            )))
        }

        fn try_to_proto(
            &self,
            ctx: &ExprAdapterEncodeCtx<'_>,
        ) -> Result<Option<ExtensionExprAdapterFactoryNode>> {
            Ok(Some(
                ctx.extension_node::<Self>(self.tag.to_le_bytes().to_vec()),
            ))
        }
    }

    impl ExtensionExprAdapterFactoryFromProto for TaggedFactory {
        const NAME: &'static str = "test.TaggedFactory";

        fn try_from_proto(
            payload: &[u8],
            _ctx: &ExprAdapterDecodeCtx<'_>,
        ) -> Result<Arc<dyn PhysicalExprAdapterFactory>> {
            let Ok(bytes) = payload.try_into() else {
                return internal_err!("expected 4 tag bytes");
            };
            Ok(Arc::new(Self {
                tag: u32::from_le_bytes(bytes),
            }))
        }
    }

    fn factory_names(registry: &ProtoDecoderRegistry) -> Vec<&str> {
        let mut names: Vec<_> = expr_adapter_factory_names(registry).collect();
        names.sort_unstable();
        names
    }

    #[test]
    fn register_is_idempotent_for_the_same_type() -> Result<()> {
        let mut registry = ProtoDecoderRegistry::new();
        RegisteredFactory::register_proto(&mut registry)?;
        RegisteredFactory::register_proto(&mut registry)?;
        assert_eq!(factory_names(&registry), [RegisteredFactory::NAME]);
        Ok(())
    }

    #[test]
    fn register_rejects_a_name_collision_between_types() -> Result<()> {
        let mut registry = ProtoDecoderRegistry::new();
        RegisteredFactory::register_proto(&mut registry)?;
        let err = CollidingFactory::register_proto(&mut registry)
            .expect_err("colliding registration must fail");
        let message = err.to_string();
        assert!(message.contains(RegisteredFactory::NAME), "{message}");
        assert!(message.contains("already registered"), "{message}");
        assert_eq!(factory_names(&registry), [RegisteredFactory::NAME]);
        Ok(())
    }

    #[test]
    fn register_keeps_distinct_names_apart() -> Result<()> {
        let mut registry = ProtoDecoderRegistry::new();
        RegisteredFactory::register_proto(&mut registry)?;
        OtherFactory::register_proto(&mut registry)?;
        assert_eq!(
            factory_names(&registry),
            [OtherFactory::NAME, RegisteredFactory::NAME]
        );
        Ok(())
    }

    #[test]
    fn register_rejects_an_empty_name() {
        let mut registry = ProtoDecoderRegistry::new();
        let err = UnnamedFactory::register_proto(&mut registry)
            .expect_err("an empty NAME must fail");
        assert!(err.to_string().contains("empty name"), "{err}");
        assert!(factory_names(&registry).is_empty());
    }

    #[test]
    fn a_name_registered_for_another_kind_is_not_an_adapter_factory() -> Result<()> {
        trait OtherKind {}
        let mut registry = ProtoDecoderRegistry::new();
        registry
            .register_decoder::<dyn OtherKind, u8, u32>(RegisteredFactory::NAME, 7)?;
        assert!(factory_names(&registry).is_empty());
        RegisteredFactory::register_proto(&mut registry)?;
        assert_eq!(factory_names(&registry), [RegisteredFactory::NAME]);
        Ok(())
    }

    #[test]
    fn encode_default_factory_returns_none_and_decodes_to_default() -> Result<()> {
        let factory: Arc<dyn PhysicalExprAdapterFactory> =
            Arc::new(DefaultPhysicalExprAdapterFactory);
        assert!(factory.is::<DefaultPhysicalExprAdapterFactory>());

        let encoded = ExprAdapterEncodeCtx::new(&NoExprs).encode_factory(&factory)?;
        assert!(encoded.is_none());

        let decoded =
            ExprAdapterDecodeCtx::new(&NoExprs, None).decode_factory(encoded.as_ref())?;
        assert!(decoded.is::<DefaultPhysicalExprAdapterFactory>());
        Ok(())
    }

    #[test]
    fn encode_factory_equivalent_to_default_returns_none() -> Result<()> {
        let factory: Arc<dyn PhysicalExprAdapterFactory> = Arc::new(TransparentFactory);
        let encoded = ExprAdapterEncodeCtx::new(&NoExprs).encode_factory(&factory)?;
        assert_eq!(encoded, None);
        Ok(())
    }

    #[test]
    fn encode_non_serializable_factory_returns_not_implemented() {
        let factory: Arc<dyn PhysicalExprAdapterFactory> =
            Arc::new(NonSerializableFactory);
        let err = ExprAdapterEncodeCtx::new(&NoExprs)
            .encode_factory(&factory)
            .expect_err("non-serializable factory must fail");
        assert!(
            matches!(err.find_root(), DataFusionError::NotImplemented(_)),
            "unexpected error: {err}"
        );
        assert!(
            err.to_string().contains("PhysicalExprAdapterFactory"),
            "{err}"
        );
    }

    #[test]
    fn custom_factory_roundtrips_through_contexts() -> Result<()> {
        let mut registry = ProtoDecoderRegistry::new();
        TaggedFactory::register_proto(&mut registry)?;

        let factory: Arc<dyn PhysicalExprAdapterFactory> =
            Arc::new(TaggedFactory { tag: 42 });
        let node = ExprAdapterEncodeCtx::new(&NoExprs)
            .encode_factory(&factory)?
            .expect("custom factory must produce a node");
        assert_eq!(node.name, TaggedFactory::NAME);

        let decoded = ExprAdapterDecodeCtx::new(&NoExprs, Some(&registry))
            .decode_factory(Some(&node))?;
        assert_eq!(decoded.downcast_ref::<TaggedFactory>().unwrap().tag, 42);
        Ok(())
    }

    #[test]
    fn unregistered_factory_reports_registered_names() -> Result<()> {
        let mut registry = ProtoDecoderRegistry::new();
        OtherFactory::register_proto(&mut registry)?;
        let factory: Arc<dyn PhysicalExprAdapterFactory> =
            Arc::new(TaggedFactory { tag: 7 });
        let node = ExprAdapterEncodeCtx::new(&NoExprs)
            .encode_factory(&factory)?
            .unwrap();

        let err = ExprAdapterDecodeCtx::new(&NoExprs, Some(&registry))
            .decode_factory(Some(&node))
            .unwrap_err();
        assert_eq!(
            err.strip_backtrace(),
            "Error during planning: No decoder is registered for the extension \
             PhysicalExprAdapterFactory 'test.TaggedFactory'. Register it in the \
             ProtoDecoderRegistry attached to the decoding session's SessionConfig. \
             Registered extension PhysicalExprAdapterFactory names: other.OtherFactory"
        );

        let err = ExprAdapterDecodeCtx::new(&NoExprs, None)
            .decode_factory(Some(&node))
            .unwrap_err();
        assert!(
            err.to_string()
                .ends_with("Registered extension PhysicalExprAdapterFactory names: none"),
            "{err}"
        );
        Ok(())
    }
}
