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

use std::marker::PhantomData;
use std::sync::Arc;

use datafusion_common::{DataFusionError, Result, not_impl_err};
pub use datafusion_proto_models::ProtoDecoderRegistry;
use datafusion_proto_models::protobuf::ExtensionExprAdapterFactoryNode;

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
/// name onto the payload, and [`Self::encode_factory`] for wrapping factories
/// that embed an inner [`PhysicalExprAdapterFactory`].
#[derive(Debug, Default)]
pub struct ExprAdapterEncodeCtx<'a> {
    _marker: PhantomData<&'a ()>,
}

impl ExprAdapterEncodeCtx<'_> {
    /// Create a new encode context.
    pub fn new() -> Self {
        Self {
            _marker: PhantomData,
        }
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
    /// Returns `Ok(None)` for [`DefaultPhysicalExprAdapterFactory`],
    /// `Ok(Some(node))` when [`PhysicalExprAdapterFactory::try_to_proto`]
    /// succeeds with `Some(node)`, or a `NotImplemented` error when a
    /// non-default factory does not implement protobuf serialization.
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
        not_impl_err!(
            "PhysicalExprAdapterFactory {factory:?} cannot be serialized: \
             implement PhysicalExprAdapterFactory::try_to_proto and \
             ExtensionExprAdapterFactoryFromProto"
        )
    }
}

/// Context handed to [`ExtensionExprAdapterFactoryFromProto::try_from_proto`].
///
/// Holds the decoding session's [`ProtoDecoderRegistry`] so wrapping factories
/// can decode nested inner factories via [`Self::decode_factory`].
#[derive(Debug, Default)]
pub struct ExprAdapterDecodeCtx<'a> {
    registry: Option<&'a ProtoDecoderRegistry>,
}

impl<'a> ExprAdapterDecodeCtx<'a> {
    /// Create a new decode context backed by an optional
    /// [`ProtoDecoderRegistry`].
    pub fn new(registry: Option<&'a ProtoDecoderRegistry>) -> Self {
        Self { registry }
    }

    /// Returns the [`ProtoDecoderRegistry`] attached to this context, if any.
    pub fn registry(&self) -> Option<&'a ProtoDecoderRegistry> {
        self.registry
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

    #[derive(Debug)]
    struct WrapperFactory {
        label: u8,
        inner: Arc<dyn PhysicalExprAdapterFactory>,
    }

    impl PhysicalExprAdapterFactory for WrapperFactory {
        fn create(
            &self,
            logical_file_schema: SchemaRef,
            physical_file_schema: SchemaRef,
        ) -> Result<Arc<dyn PhysicalExprAdapter>> {
            self.inner.create(logical_file_schema, physical_file_schema)
        }

        fn try_to_proto(
            &self,
            ctx: &ExprAdapterEncodeCtx<'_>,
        ) -> Result<Option<ExtensionExprAdapterFactoryNode>> {
            let mut payload = vec![self.label];
            match ctx.encode_factory(&self.inner)? {
                None => payload.push(0),
                Some(inner) => {
                    payload.push(1);
                    let name_bytes = inner.name.as_bytes();
                    payload.extend_from_slice(&(name_bytes.len() as u32).to_le_bytes());
                    payload.extend_from_slice(name_bytes);
                    payload
                        .extend_from_slice(&(inner.payload.len() as u32).to_le_bytes());
                    payload.extend_from_slice(&inner.payload);
                }
            }
            Ok(Some(ctx.extension_node::<Self>(payload)))
        }
    }

    impl ExtensionExprAdapterFactoryFromProto for WrapperFactory {
        const NAME: &'static str = "test.WrapperFactory";

        fn try_from_proto(
            payload: &[u8],
            ctx: &ExprAdapterDecodeCtx<'_>,
        ) -> Result<Arc<dyn PhysicalExprAdapterFactory>> {
            let (&label, rest) = payload.split_first().ok_or_else(|| {
                datafusion_common::internal_datafusion_err!("missing label")
            })?;
            let (&has_inner, mut rest) = rest.split_first().ok_or_else(|| {
                datafusion_common::internal_datafusion_err!("missing inner tag")
            })?;
            let inner_node = match has_inner {
                0 => None,
                1 => {
                    let read_u32 = |buf: &mut &[u8]| -> Result<usize> {
                        if buf.len() < 4 {
                            return internal_err!("truncated length");
                        }
                        let (len_bytes, tail) = buf.split_at(4);
                        *buf = tail;
                        Ok(u32::from_le_bytes(len_bytes.try_into().unwrap()) as usize)
                    };
                    let name_len = read_u32(&mut rest)?;
                    if rest.len() < name_len {
                        return internal_err!("truncated name");
                    }
                    let (name_bytes, tail) = rest.split_at(name_len);
                    rest = tail;
                    let name = String::from_utf8(name_bytes.to_vec()).map_err(|e| {
                        datafusion_common::internal_datafusion_err!("{e}")
                    })?;
                    let payload_len = read_u32(&mut rest)?;
                    if rest.len() < payload_len {
                        return internal_err!("truncated inner payload");
                    }
                    let (inner_payload, _) = rest.split_at(payload_len);
                    Some(ExtensionExprAdapterFactoryNode {
                        name,
                        payload: inner_payload.to_vec(),
                    })
                }
                other => return internal_err!("invalid inner tag: {other}"),
            };
            let inner = ctx.decode_factory(inner_node.as_ref())?;
            Ok(Arc::new(Self { label, inner }))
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

        let encoded = ExprAdapterEncodeCtx::new().encode_factory(&factory)?;
        assert!(encoded.is_none());

        let decoded = ExprAdapterDecodeCtx::new(None).decode_factory(encoded.as_ref())?;
        assert!(decoded.is::<DefaultPhysicalExprAdapterFactory>());
        Ok(())
    }

    #[test]
    fn encode_non_serializable_factory_returns_not_implemented() {
        let factory: Arc<dyn PhysicalExprAdapterFactory> =
            Arc::new(NonSerializableFactory);
        let err = ExprAdapterEncodeCtx::new()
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
        let node = ExprAdapterEncodeCtx::new()
            .encode_factory(&factory)?
            .expect("custom factory must produce a node");
        assert_eq!(node.name, TaggedFactory::NAME);

        let decoded =
            ExprAdapterDecodeCtx::new(Some(&registry)).decode_factory(Some(&node))?;
        assert_eq!(decoded.downcast_ref::<TaggedFactory>().unwrap().tag, 42);
        Ok(())
    }

    #[test]
    fn unregistered_factory_reports_registered_names() -> Result<()> {
        let mut registry = ProtoDecoderRegistry::new();
        OtherFactory::register_proto(&mut registry)?;
        let factory: Arc<dyn PhysicalExprAdapterFactory> =
            Arc::new(TaggedFactory { tag: 7 });
        let node = ExprAdapterEncodeCtx::new()
            .encode_factory(&factory)?
            .unwrap();

        let err = ExprAdapterDecodeCtx::new(Some(&registry))
            .decode_factory(Some(&node))
            .unwrap_err();
        assert_eq!(
            err.strip_backtrace(),
            "Error during planning: No decoder is registered for the extension \
             PhysicalExprAdapterFactory 'test.TaggedFactory'. Register it in the \
             ProtoDecoderRegistry attached to the decoding session's SessionConfig. \
             Registered extension PhysicalExprAdapterFactory names: other.OtherFactory"
        );

        let err = ExprAdapterDecodeCtx::new(None)
            .decode_factory(Some(&node))
            .unwrap_err();
        assert!(
            err.to_string()
                .ends_with("Registered extension PhysicalExprAdapterFactory names: none"),
            "{err}"
        );
        Ok(())
    }

    #[test]
    fn nested_wrapping_factories_roundtrip_recursively() -> Result<()> {
        let mut registry = ProtoDecoderRegistry::new();
        WrapperFactory::register_proto(&mut registry)?;
        TaggedFactory::register_proto(&mut registry)?;

        // Wrapper(Wrapper(Default))
        let wrapped_default: Arc<dyn PhysicalExprAdapterFactory> =
            Arc::new(WrapperFactory {
                label: 1,
                inner: Arc::new(WrapperFactory {
                    label: 2,
                    inner: Arc::new(DefaultPhysicalExprAdapterFactory),
                }),
            });
        let node = ExprAdapterEncodeCtx::new()
            .encode_factory(&wrapped_default)?
            .unwrap();
        let decoded =
            ExprAdapterDecodeCtx::new(Some(&registry)).decode_factory(Some(&node))?;
        let outer = decoded.downcast_ref::<WrapperFactory>().unwrap();
        assert_eq!(outer.label, 1);
        let middle = outer.inner.downcast_ref::<WrapperFactory>().unwrap();
        assert_eq!(middle.label, 2);
        assert!(middle.inner.is::<DefaultPhysicalExprAdapterFactory>());

        // Wrapper(TaggedFactory)
        let wrapped_custom: Arc<dyn PhysicalExprAdapterFactory> =
            Arc::new(WrapperFactory {
                label: 9,
                inner: Arc::new(TaggedFactory { tag: 99 }),
            });
        let node = ExprAdapterEncodeCtx::new()
            .encode_factory(&wrapped_custom)?
            .unwrap();
        let decoded =
            ExprAdapterDecodeCtx::new(Some(&registry)).decode_factory(Some(&node))?;
        let outer = decoded.downcast_ref::<WrapperFactory>().unwrap();
        assert_eq!(outer.label, 9);
        assert_eq!(outer.inner.downcast_ref::<TaggedFactory>().unwrap().tag, 99);
        Ok(())
    }

    #[test]
    fn nested_non_serializable_and_unregistered_errors_propagate() -> Result<()> {
        let wrapped_non_serializable: Arc<dyn PhysicalExprAdapterFactory> =
            Arc::new(WrapperFactory {
                label: 1,
                inner: Arc::new(NonSerializableFactory),
            });
        let err = ExprAdapterEncodeCtx::new()
            .encode_factory(&wrapped_non_serializable)
            .unwrap_err();
        assert!(matches!(
            err.find_root(),
            DataFusionError::NotImplemented(_)
        ));

        let mut registry = ProtoDecoderRegistry::new();
        WrapperFactory::register_proto(&mut registry)?;
        let wrapped_unregistered: Arc<dyn PhysicalExprAdapterFactory> =
            Arc::new(WrapperFactory {
                label: 1,
                inner: Arc::new(TaggedFactory { tag: 5 }),
            });
        let node = ExprAdapterEncodeCtx::new()
            .encode_factory(&wrapped_unregistered)?
            .unwrap();
        let err = ExprAdapterDecodeCtx::new(Some(&registry))
            .decode_factory(Some(&node))
            .unwrap_err();
        assert!(err.to_string().contains(TaggedFactory::NAME), "{err}");
        Ok(())
    }

    #[test]
    #[expect(deprecated)]
    fn deprecated_is_equivalent_to_default_still_reports_expected_values() {
        assert!(DefaultPhysicalExprAdapterFactory.is_equivalent_to_default());
        assert!(!NonSerializableFactory.is_equivalent_to_default());
    }
}
