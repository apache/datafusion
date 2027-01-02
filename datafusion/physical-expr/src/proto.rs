// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! The `PhysicalExpr` face of the session-scoped [`ProtoDecoderRegistry`],
//! which routes extension expressions to their decoders by name:
//! [`ExtensionExprFromProto::register_proto`] and [`physical_expr_names`], all
//! keyed on `dyn PhysicalExpr`. The store itself is shared with every other
//! extension kind, so a session carries one registry.

use std::sync::Arc;

use datafusion_common::Result;
use datafusion_physical_expr_common::physical_expr::PhysicalExpr;
pub use datafusion_physical_expr_common::physical_expr::proto_decode::PhysicalExprDecodeCtx;
pub use datafusion_physical_expr_common::physical_expr::proto_encode::PhysicalExprEncodeCtx;
pub use datafusion_proto_models::ProtoDecoderRegistry;
use datafusion_proto_models::protobuf::PhysicalExprNode;
use datafusion_proto_models::protobuf::physical_expr_node::ExprType;

/// The wire name of an extension [`PhysicalExpr`], and the constructor that
/// rebuilds it.
///
/// Only extension expressions implement this. A built-in expression has an
/// `ExprType` variant of its own, keeps the inherent `try_from_proto`
/// dispatched from that variant, and has no wire name to be registered under —
/// so it has no [`register`](Self::register_proto) method.
///
/// One impl block says what the expression is called and how it decodes; its
/// `try_to_proto` on [`PhysicalExpr`] writes the matching node with
/// [`extension_expr_node`]:
///
/// ```ignore
/// impl PhysicalExpr for MyExpr {
///     // ...
///     fn try_to_proto(
///         &self,
///         ctx: &PhysicalExprEncodeCtx<'_>,
///     ) -> Result<Option<PhysicalExprNode>> {
///         // Stamps `Self::NAME`, so the encoded name and the registry key
///         // cannot drift apart.
///         Ok(Some(extension_expr_node::<Self>(
///             ctx,
///             self.state.to_bytes()?,
///             self.children(),
///         )?))
///     }
/// }
///
/// impl ExtensionExprFromProto for MyExpr {
///     // Namespace the name with the owning crate, so a collision with
///     // another crate is an error at registration and not a wrong decode.
///     const NAME: &'static str = "my_crate.MyExpr";
///
///     fn try_from_proto(
///         node: &PhysicalExprNode,
///         ctx: &PhysicalExprDecodeCtx<'_>,
///     ) -> Result<Arc<dyn PhysicalExpr>> {
///         let extension = expect_expr_variant!(
///             node,
///             physical_expr_node::ExprType::Extension,
///             "Extension",
///         );
///         let state = MyState::from_bytes(&extension.expr)?;
///         let children = ctx.decode_children_expressions(&extension.inputs)?;
///         Ok(Arc::new(MyExpr::new(state, children)))
///     }
/// }
///
/// let mut config = SessionConfig::new();
/// config.update_extension(MyExpr::register_proto)?;
/// ```
///
/// See the [`extension_crate` example] for a complete crate that registers
/// its expressions, plans and file sources with one function.
///
/// [`extension_crate` example]: https://github.com/apache/datafusion/blob/main/datafusion-examples/examples/proto/extension_crate.rs
pub trait ExtensionExprFromProto: PhysicalExpr + Sized {
    /// The name this expression type is written and registered under.
    ///
    /// Namespace it with the owning crate — `"my_crate.MyExpr"`, not
    /// `"MyExpr"` — so that two independent crates registering into the same
    /// session collide at registration time instead of silently decoding each
    /// other's nodes. Never write it by hand on the wire:
    /// [`extension_expr_node`] stamps it for you.
    const NAME: &'static str;

    /// Rebuild the expression from the `PhysicalExprNode` its
    /// [`PhysicalExpr::try_to_proto`] wrote.
    ///
    /// Takes the whole node — the exact inverse of what `try_to_proto`
    /// returns — so the constructor can also see outer-node fields such as
    /// `expr_id`. `ctx.session::<TaskContext>()` gives the session, for
    /// resolving UDFs by name or reading configuration.
    fn try_from_proto(
        node: &PhysicalExprNode,
        ctx: &PhysicalExprDecodeCtx<'_>,
    ) -> Result<Arc<dyn PhysicalExpr>>;

    /// Register this expression's decoder in `registry`, under [`Self::NAME`].
    ///
    /// Registering the same type twice is a no-op. A *different* type under a
    /// name that is already taken is an error, so a collision shows here and
    /// not as a wrong decode. The name is scoped to `dyn PhysicalExpr`, so a
    /// plan or a data source can use the same name in the same registry.
    ///
    /// Add it to the session's registry with
    /// `config.update_extension(MyExpr::register_proto)?`, which keeps the decoders
    /// that other libraries added. One registry holds every kind, so a library
    /// registers its plans and its expressions into the same registry.
    ///
    /// A built-in expression keeps an inherent `try_from_proto`, dispatched
    /// from its own `ExprType` variant:
    ///
    /// ```
    /// use datafusion_physical_expr::expressions::Column;
    /// #[allow(unused_imports)]
    /// use datafusion_physical_expr::proto::ExtensionExprFromProto;
    ///
    /// let _ = Column::try_from_proto;
    /// ```
    ///
    /// but it does not implement this trait, so it cannot be registered:
    ///
    /// ```compile_fail
    /// use datafusion_physical_expr::expressions::Column;
    /// use datafusion_physical_expr::proto::ExtensionExprFromProto;
    /// use datafusion_proto_models::ProtoDecoderRegistry;
    ///
    /// let mut registry = ProtoDecoderRegistry::new();
    /// Column::register_proto(&mut registry).unwrap();
    /// ```
    fn register_proto(registry: &mut ProtoDecoderRegistry) -> Result<()> {
        registry.register_decoder::<dyn PhysicalExpr, Self, PhysicalExprDecoder>(
            Self::NAME,
            PhysicalExprDecoder::Static(Self::try_from_proto),
        )
    }
}

/// Register a dynamic extension [`PhysicalExpr`] decoder in `registry` under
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
pub fn register_physical_expr_decoder<F>(
    registry: &mut ProtoDecoderRegistry,
    name: &str,
    owner_id: Option<usize>,
    decoder: F,
) -> Result<()>
where
    F: Fn(&PhysicalExprNode, &PhysicalExprDecodeCtx<'_>) -> Result<Arc<dyn PhysicalExpr>>
        + Send
        + Sync
        + 'static,
{
    registry.register_dynamic_decoder::<dyn PhysicalExpr, PhysicalExprDecoder>(
        name,
        owner_id,
        PhysicalExprDecoder::Dynamic(Box::new(decoder)),
    )
}

/// Build the `PhysicalExprNode` for an extension expression `T`: an
/// `Extension` variant carrying `payload`, the encoded `children`, and `T`'s
/// [`NAME`](ExtensionExprFromProto::NAME).
///
/// The one supported way for an extension expression to write itself. It is a
/// free function rather than a method on [`PhysicalExprEncodeCtx`] because the
/// context lives in `datafusion-physical-expr-common`, below the crate that
/// can name [`ExtensionExprFromProto`].
pub fn extension_expr_node<T: ExtensionExprFromProto>(
    ctx: &PhysicalExprEncodeCtx<'_>,
    payload: Vec<u8>,
    children: Vec<&Arc<dyn PhysicalExpr>>,
) -> Result<PhysicalExprNode> {
    Ok(PhysicalExprNode {
        expr_type: Some(ExprType::Extension(
            datafusion_proto_models::protobuf::PhysicalExtensionExprNode {
                expr: payload,
                inputs: ctx.encode_children_expressions(children)?,
                expr_name: Some(T::NAME.to_string()),
            },
        )),
        ..Default::default()
    })
}

/// How this facade stores a decoder in the shared registry: a plain function
/// pointer for static [`ExtensionExprFromProto`] registrations, or a boxed
/// closure for dynamic registrations.
///
/// Deliberately private, and the same type on both registration and
/// [`decode_physical_expr`].
type DynamicPhysicalExprDecoderFn = Box<
    dyn Fn(&PhysicalExprNode, &PhysicalExprDecodeCtx<'_>) -> Result<Arc<dyn PhysicalExpr>>
        + Send
        + Sync,
>;

enum PhysicalExprDecoder {
    Static(
        fn(
            &PhysicalExprNode,
            &PhysicalExprDecodeCtx<'_>,
        ) -> Result<Arc<dyn PhysicalExpr>>,
    ),
    Dynamic(DynamicPhysicalExprDecoderFn),
}

impl PhysicalExprDecoder {
    fn call(
        &self,
        node: &PhysicalExprNode,
        ctx: &PhysicalExprDecodeCtx<'_>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        match self {
            Self::Static(f) => f(node, ctx),
            Self::Dynamic(f) => f(node, ctx),
        }
    }
}

/// Decode `node` with the extension expression decoder registered under the
/// name `node` carries.
///
/// The name is read from the node's `Extension` variant rather than passed in,
/// so a caller cannot pair a node with a name it does not carry.
///
/// `None` means "this node names no extension expression decoder of ours": it
/// is not an extension node, it carries no name, or no registered name matches.
/// The caller then falls back to the `PhysicalExtensionCodec` chain.
/// `Some(Err(..))` means the decoder that *does* own the name failed, which is
/// fatal: falling back there would let a codec decode the payload wrongly, the
/// very thing the name exists to prevent.
///
/// Not intended as public API: `datafusion-proto` drives decoding and is the
/// only intended caller. It is `pub` only because that call crosses a crate
/// boundary, so it is hidden from the docs and may change without notice.
#[doc(hidden)]
pub fn decode_physical_expr(
    registry: &ProtoDecoderRegistry,
    node: &PhysicalExprNode,
    ctx: &PhysicalExprDecodeCtx<'_>,
) -> Option<Result<Arc<dyn PhysicalExpr>>> {
    let name = expr_name(node)?;
    let decoder = registry.decoder::<dyn PhysicalExpr, PhysicalExprDecoder>(name)?;
    Some(decoder.call(node, ctx))
}

/// Every extension expression name registered in `registry`, in arbitrary
/// order.
///
/// Names registered for another kind are not included.
pub fn physical_expr_names(
    registry: &ProtoDecoderRegistry,
) -> impl Iterator<Item = &str> {
    registry.names::<dyn PhysicalExpr>()
}

/// The registry name `node` was written with, if it is an extension node that
/// carries one.
fn expr_name(node: &PhysicalExprNode) -> Option<&str> {
    match node.expr_type.as_ref()? {
        ExprType::Extension(extension) => extension.expr_name.as_deref(),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::fmt;
    use std::hash::Hash;

    use arrow::datatypes::{DataType, Schema};
    use arrow::record_batch::RecordBatch;
    use datafusion_common::{ScalarValue, not_impl_err};
    use datafusion_expr::ColumnarValue;
    use datafusion_physical_expr_common::physical_expr::proto_decode::PhysicalExprDecode;
    use datafusion_proto_models::protobuf::PhysicalExtensionExprNode;

    use super::*;

    struct StubExprDecode;

    impl PhysicalExprDecode for StubExprDecode {
        fn decode(
            &self,
            _node: &PhysicalExprNode,
            _schema: &Schema,
        ) -> Result<Arc<dyn PhysicalExpr>> {
            not_impl_err!("stub decode")
        }
    }

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct TaggedExpr {
        tag: String,
    }

    impl fmt::Display for TaggedExpr {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "TaggedExpr({})", self.tag)
        }
    }

    impl PhysicalExpr for TaggedExpr {
        fn data_type(&self, _input_schema: &Schema) -> Result<DataType> {
            Ok(DataType::Utf8)
        }

        fn nullable(&self, _input_schema: &Schema) -> Result<bool> {
            Ok(false)
        }

        fn evaluate(&self, _batch: &RecordBatch) -> Result<ColumnarValue> {
            Ok(ColumnarValue::Scalar(ScalarValue::Utf8(Some(
                self.tag.clone(),
            ))))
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

        fn fmt_sql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            fmt::Display::fmt(self, f)
        }
    }

    impl ExtensionExprFromProto for TaggedExpr {
        const NAME: &'static str = "test.StaticExpr";

        fn try_from_proto(
            node: &PhysicalExprNode,
            _ctx: &PhysicalExprDecodeCtx<'_>,
        ) -> Result<Arc<dyn PhysicalExpr>> {
            let payload = match node.expr_type.as_ref() {
                Some(ExprType::Extension(ext)) => {
                    String::from_utf8_lossy(&ext.expr).into_owned()
                }
                _ => String::new(),
            };
            Ok(Arc::new(Self {
                tag: format!("static:{payload}"),
            }))
        }
    }

    fn extension_node(name: &str, payload: &[u8]) -> PhysicalExprNode {
        PhysicalExprNode {
            expr_type: Some(ExprType::Extension(PhysicalExtensionExprNode {
                expr: payload.to_vec(),
                inputs: vec![],
                expr_name: Some(name.to_string()),
            })),
            ..Default::default()
        }
    }

    #[test]
    fn dynamic_closure_decoder_captures_state_and_coexists_with_static() -> Result<()> {
        let mut registry = ProtoDecoderRegistry::new();
        TaggedExpr::register_proto(&mut registry)?;

        let prefix = "runtime-prefix".to_string();
        register_physical_expr_decoder(
            &mut registry,
            "test.DynamicExpr",
            Some(1),
            move |node, _ctx| {
                let payload = match node.expr_type.as_ref() {
                    Some(ExprType::Extension(ext)) => {
                        String::from_utf8_lossy(&ext.expr).into_owned()
                    }
                    _ => String::new(),
                };
                Ok(Arc::new(TaggedExpr {
                    tag: format!("{prefix}:{payload}"),
                }))
            },
        )?;

        let schema = Schema::empty();
        let ctx = PhysicalExprDecodeCtx::new(&schema, &StubExprDecode);

        let decoded_dyn = decode_physical_expr(
            &registry,
            &extension_node("test.DynamicExpr", b"abc"),
            &ctx,
        )
        .expect("dynamic decoder must match")?;
        let dyn_expr = decoded_dyn
            .downcast_ref::<TaggedExpr>()
            .expect("must decode to TaggedExpr");
        assert_eq!(dyn_expr.tag, "runtime-prefix:abc");

        let decoded_static = decode_physical_expr(
            &registry,
            &extension_node(TaggedExpr::NAME, b"xyz"),
            &ctx,
        )
        .expect("static decoder must match")?;
        let static_expr = decoded_static
            .downcast_ref::<TaggedExpr>()
            .expect("must decode to TaggedExpr");
        assert_eq!(static_expr.tag, "static:xyz");

        let mut names: Vec<&str> = physical_expr_names(&registry).collect();
        names.sort_unstable();
        assert_eq!(names, vec!["test.DynamicExpr", "test.StaticExpr"]);
        Ok(())
    }

    #[test]
    fn dynamic_decoder_rejects_collisions_and_empty_name() -> Result<()> {
        let mut registry = ProtoDecoderRegistry::new();

        // Empty name fails.
        let err = register_physical_expr_decoder(&mut registry, "", None, |_, _| {
            not_impl_err!("unused")
        })
        .expect_err("empty name must fail");
        assert!(err.to_string().contains("empty name"), "{err}");

        // Same owner_id is idempotent.
        register_physical_expr_decoder(
            &mut registry,
            "test.DynOwned",
            Some(7),
            |_, _| not_impl_err!("unused"),
        )?;
        register_physical_expr_decoder(
            &mut registry,
            "test.DynOwned",
            Some(7),
            |_, _| not_impl_err!("unused"),
        )?;
        let err = register_physical_expr_decoder(
            &mut registry,
            "test.DynOwned",
            Some(8),
            |_, _| not_impl_err!("unused"),
        )
        .expect_err("different owner_id must fail");
        assert!(err.to_string().contains("already registered"), "{err}");

        // Anonymous -> anonymous collision fails.
        register_physical_expr_decoder(&mut registry, "test.DynOnly", None, |_, _| {
            not_impl_err!("unused")
        })?;
        let err = register_physical_expr_decoder(
            &mut registry,
            "test.DynOnly",
            None,
            |_, _| not_impl_err!("unused"),
        )
        .expect_err("duplicate dynamic name must fail");
        assert!(err.to_string().contains("already registered"), "{err}");

        // Static -> dynamic collision fails.
        TaggedExpr::register_proto(&mut registry)?;
        let err = register_physical_expr_decoder(
            &mut registry,
            TaggedExpr::NAME,
            Some(7),
            |_, _| not_impl_err!("unused"),
        )
        .expect_err("dynamic colliding with static must fail");
        assert!(err.to_string().contains("already registered"), "{err}");

        // Dynamic -> static collision fails.
        let mut registry2 = ProtoDecoderRegistry::new();
        register_physical_expr_decoder(
            &mut registry2,
            TaggedExpr::NAME,
            Some(7),
            |_, _| not_impl_err!("unused"),
        )?;
        let err = TaggedExpr::register_proto(&mut registry2)
            .expect_err("static colliding with dynamic must fail");
        assert!(err.to_string().contains("already registered"), "{err}");

        Ok(())
    }
}
