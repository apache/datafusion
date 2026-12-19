// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Function faces of the session-scoped [`ProtoDecoderRegistry`].
//!
//! A stateful function writes its state with its `try_encode_state` hook.
//! The wire carries the state's `type_name` next to the instance's SQL name.
//! The decoding session rebuilds the instance with the decoder registered
//! under that type name.
//!
//! | Function kind | Encode hook | Decoder trait |
//! |---|---|---|
//! | Scalar | [`ScalarUDFImpl::try_encode_state`] | [`ScalarUdfFromProto`] |
//! | Aggregate | [`AggregateUDFImpl::try_encode_state`] | [`AggregateUdfFromProto`] |
//! | Window | [`WindowUDFImpl::try_encode_state`] | [`WindowUdfFromProto`] |
//! | Higher-order | [`HigherOrderUDFImpl::try_encode_state`] | [`HigherOrderUdfFromProto`] |

use std::borrow::Cow;
use std::sync::Arc;

use datafusion_common::{Result, internal_err, not_impl_err, plan_err};
pub use datafusion_expr::proto::{EncodedFunction, FunctionEncodeCtx, UDFState};
use datafusion_expr::{
    AggregateUDF, AggregateUDFImpl, HigherOrderUDF, HigherOrderUDFImpl, ScalarUDF,
    ScalarUDFImpl, WindowUDF, WindowUDFImpl,
};
pub use datafusion_proto_models::ProtoDecoderRegistry;

use crate::{FunctionRegistry, TaskContext};

/// Context handed to `try_from_proto` on [`ScalarUdfFromProto`],
/// [`AggregateUdfFromProto`], [`WindowUdfFromProto`] and
/// [`HigherOrderUdfFromProto`].
///
/// Wrapping decode inputs in a context struct lets DataFusion add decode
/// capabilities without changing every decoder's signature.
pub struct FunctionDecodeCtx<'a> {
    name: &'a str,
    task_ctx: &'a TaskContext,
}

impl<'a> FunctionDecodeCtx<'a> {
    /// Create a decode context for a function written under SQL `name`.
    pub fn new(name: &'a str, task_ctx: &'a TaskContext) -> Self {
        Self { name, task_ctx }
    }

    /// SQL name the function instance was written under.
    pub fn name(&self) -> &'a str {
        self.name
    }

    /// Decoding session context, for rebuilding session-scoped runtime state
    /// or looking up registered functions.
    pub fn task_ctx(&self) -> &'a TaskContext {
        self.task_ctx
    }

    /// Returns the [`ProtoDecoderRegistry`] attached to the decoding session,
    /// if any.
    pub fn registry(&self) -> Option<Arc<ProtoDecoderRegistry>> {
        self.task_ctx
            .session_config()
            .get_extension::<ProtoDecoderRegistry>()
    }

    /// Decode a scalar UDF from its SQL `name`, optional `payload`, and
    /// optional self-encoded `type_name`.
    ///
    /// When `type_name` is `Some`, this looks up a [`ScalarUdfFromProto`]
    /// decoder in the session's [`ProtoDecoderRegistry`] with no codec
    /// fallback. When both `type_name` and `payload` are `None`, it resolves
    /// the function by name from [`TaskContext`]. Wrapper UDF decoders can use
    /// this method to reconstruct a nested inner function.
    pub fn decode_scalar_udf(
        &self,
        name: &str,
        payload: Option<&[u8]>,
        type_name: Option<&str>,
    ) -> Result<Arc<ScalarUDF>> {
        match (type_name, payload) {
            (Some(type_name), payload) => decode_self_encoded::<ScalarUDF>(
                self.task_ctx,
                "scalar",
                "ScalarUdfFromProto",
                name,
                type_name,
                payload.unwrap_or_default(),
                |f| f.name(),
                |f| f.aliases(),
            ),
            (None, None) => self.task_ctx.udf(name),
            (None, Some(_)) => not_impl_err!(
                "Codec-encoded scalar function '{name}' cannot be decoded through \
                 FunctionDecodeCtx without a PhysicalExtensionCodec"
            ),
        }
    }

    /// Decode an aggregate UDF from its SQL `name`, optional `payload`, and
    /// optional self-encoded `type_name`. See [`Self::decode_scalar_udf`].
    pub fn decode_aggregate_udf(
        &self,
        name: &str,
        payload: Option<&[u8]>,
        type_name: Option<&str>,
    ) -> Result<Arc<AggregateUDF>> {
        match (type_name, payload) {
            (Some(type_name), payload) => decode_self_encoded::<AggregateUDF>(
                self.task_ctx,
                "aggregate",
                "AggregateUdfFromProto",
                name,
                type_name,
                payload.unwrap_or_default(),
                |f| f.name(),
                |f| f.aliases(),
            ),
            (None, None) => self.task_ctx.udaf(name),
            (None, Some(_)) => not_impl_err!(
                "Codec-encoded aggregate function '{name}' cannot be decoded through \
                 FunctionDecodeCtx without a PhysicalExtensionCodec"
            ),
        }
    }

    /// Decode a window UDF from its SQL `name`, optional `payload`, and
    /// optional self-encoded `type_name`. See [`Self::decode_scalar_udf`].
    pub fn decode_window_udf(
        &self,
        name: &str,
        payload: Option<&[u8]>,
        type_name: Option<&str>,
    ) -> Result<Arc<WindowUDF>> {
        match (type_name, payload) {
            (Some(type_name), payload) => decode_self_encoded::<WindowUDF>(
                self.task_ctx,
                "window",
                "WindowUdfFromProto",
                name,
                type_name,
                payload.unwrap_or_default(),
                |f| f.name(),
                |f| f.aliases(),
            ),
            (None, None) => self.task_ctx.udwf(name),
            (None, Some(_)) => not_impl_err!(
                "Codec-encoded window function '{name}' cannot be decoded through \
                 FunctionDecodeCtx without a PhysicalExtensionCodec"
            ),
        }
    }

    /// Decode a higher-order function from its SQL `name`, optional `payload`,
    /// and optional self-encoded `type_name`. See [`Self::decode_scalar_udf`].
    pub fn decode_higher_order_udf(
        &self,
        name: &str,
        payload: Option<&[u8]>,
        type_name: Option<&str>,
    ) -> Result<Arc<HigherOrderUDF>> {
        match (type_name, payload) {
            (Some(type_name), payload) => decode_self_encoded::<HigherOrderUDF>(
                self.task_ctx,
                "higher-order",
                "HigherOrderUdfFromProto",
                name,
                type_name,
                payload.unwrap_or_default(),
                |f| f.name(),
                |f| f.aliases(),
            ),
            (None, None) => self.task_ctx.higher_order_function(name),
            (None, Some(_)) => not_impl_err!(
                "Codec-encoded higher-order function '{name}' cannot be decoded through \
                 FunctionDecodeCtx without a PhysicalExtensionCodec"
            ),
        }
    }
}

type FunctionDecoder<F> = fn(&[u8], &FunctionDecodeCtx<'_>) -> Result<Arc<F>>;

#[expect(clippy::too_many_arguments)]
fn decode_self_encoded<F: 'static>(
    task_ctx: &TaskContext,
    kind: &str,
    trait_name: &str,
    name: &str,
    type_name: &str,
    payload: &[u8],
    fun_name: impl Fn(&F) -> &str,
    fun_aliases: impl Fn(&F) -> &[String],
) -> Result<Arc<F>> {
    let registry = task_ctx
        .session_config()
        .get_extension::<ProtoDecoderRegistry>();
    if let Some(decoder) = registry
        .as_deref()
        .and_then(|r| r.decoder::<F, FunctionDecoder<F>>(type_name))
    {
        let ctx = FunctionDecodeCtx::new(name, task_ctx);
        let fun = decoder(payload, &ctx)?;
        if fun_name(&fun) != name && !fun_aliases(&fun).iter().any(|a| a == name) {
            return internal_err!(
                "Decoder for {kind} function type '{type_name}' returned a function \
                 named '{}', expected '{name}'",
                fun_name(&fun)
            );
        }
        return Ok(fun);
    }
    let mut registered: Vec<&str> = registry
        .as_deref()
        .map(|r| r.names::<F>().collect())
        .unwrap_or_default();
    registered.sort_unstable();
    let registered = if registered.is_empty() {
        "none".to_string()
    } else {
        registered.join(", ")
    };
    plan_err!(
        "No decoder is registered for the {kind} function type '{type_name}' \
         (function '{name}'). Register it with `{trait_name}::register_proto` in the \
         ProtoDecoderRegistry attached to the decoding session's SessionConfig. \
         Registered {kind} function types: {registered}"
    )
}

macro_rules! define_udf_from_proto {
    (
        $(#[$trait_doc:meta])*
        trait $trait_name:ident : $impl_trait:ident => $wrapper:ident,
        names_fn: $names_fn:ident,
        kind_label: $kind_label:literal
    ) => {
        $(#[$trait_doc])*
        pub trait $trait_name: $impl_trait + Sized {
            /// Registry key for this function type.
            ///
            /// Namespace it with the owning crate (`"my_crate.MyFunc"`) so a
            /// collision with another crate fails at registration. Use
            /// [`Self::encode_state`] in [`try_encode_state`] so the encoded
            /// [`UDFState::type_name`] and this key cannot drift apart.
            ///
            /// [`try_encode_state`]: $impl_trait::try_encode_state
            const NAME: &'static str;

            /// Rebuild the function from `payload` and `ctx`.
            ///
            /// `ctx.name()` holds the SQL name the instance was written under.
            /// The returned function must report that name from
            /// [`name`]($wrapper::name) or [`aliases`]($wrapper::aliases).
            fn try_from_proto(
                payload: &[u8],
                ctx: &FunctionDecodeCtx<'_>,
            ) -> Result<Arc<$wrapper>>;

            /// Build a [`UDFState`] stamped with [`Self::NAME`] so the wire
            /// type name and the registry key cannot drift apart.
            fn encode_state(payload: Vec<u8>) -> UDFState {
                UDFState {
                    type_name: Cow::Borrowed(Self::NAME),
                    payload,
                }
            }

            /// Register this decoder in `registry` under [`Self::NAME`].
            ///
            /// Registering the same type twice is a no-op. A different type
            /// under a taken name is an error, and an empty name is an error.
            /// Add it to a session with
            /// `config.update_extension(MyFunc::register_proto)?`.
            fn register_proto(registry: &mut ProtoDecoderRegistry) -> Result<()> {
                registry.register_decoder::<$wrapper, Self, FunctionDecoder<$wrapper>>(
                    Self::NAME,
                    Self::try_from_proto,
                )
            }
        }

        #[doc = concat!("Every ", $kind_label, " type name registered in `registry`, in arbitrary order.")]
        pub fn $names_fn(registry: &ProtoDecoderRegistry) -> impl Iterator<Item = &str> {
            registry.names::<$wrapper>()
        }
    };
}

define_udf_from_proto! {
    /// Constructor that rebuilds a stateful scalar UDF from the [`UDFState`]
    /// written by [`ScalarUDFImpl::try_encode_state`].
    ///
    /// ```ignore
    /// impl ScalarUDFImpl for ScaleBy {
    ///     fn try_encode_state(
    ///         &self,
    ///         _ctx: &FunctionEncodeCtx<'_>,
    ///     ) -> Result<Option<UDFState>> {
    ///         Ok(Some(Self::encode_state(self.factor.to_le_bytes().to_vec())))
    ///     }
    ///     // ...
    /// }
    ///
    /// impl ScalarUdfFromProto for ScaleBy {
    ///     const NAME: &'static str = "my_crate.ScaleBy";
    ///
    ///     fn try_from_proto(
    ///         payload: &[u8],
    ///         ctx: &FunctionDecodeCtx<'_>,
    ///     ) -> Result<Arc<ScalarUDF>> {
    ///         let factor = i64::from_le_bytes(payload.try_into().unwrap());
    ///         Ok(Arc::new(ScalarUDF::new_from_impl(ScaleBy::new(
    ///             ctx.name(),
    ///             factor,
    ///         ))))
    ///     }
    /// }
    ///
    /// config.update_extension(ScaleBy::register_proto)?;
    /// ```
    ///
    /// A type that does not implement [`ScalarUdfFromProto`] cannot be
    /// registered:
    ///
    /// ```compile_fail
    /// use datafusion_execution::proto::{ProtoDecoderRegistry, ScalarUdfFromProto};
    ///
    /// struct NotAScalarUdf;
    /// let mut registry = ProtoDecoderRegistry::new();
    /// NotAScalarUdf::register_proto(&mut registry).unwrap();
    /// ```
    trait ScalarUdfFromProto : ScalarUDFImpl => ScalarUDF,
    names_fn: scalar_udf_names,
    kind_label: "scalar UDF"
}

define_udf_from_proto! {
    /// Constructor that rebuilds a stateful aggregate UDF from the [`UDFState`]
    /// written by [`AggregateUDFImpl::try_encode_state`].
    ///
    /// ```ignore
    /// impl AggregateUDFImpl for SumScaled {
    ///     fn try_encode_state(
    ///         &self,
    ///         _ctx: &FunctionEncodeCtx<'_>,
    ///     ) -> Result<Option<UDFState>> {
    ///         Ok(Some(Self::encode_state(self.factor.to_le_bytes().to_vec())))
    ///     }
    ///     // ...
    /// }
    ///
    /// impl AggregateUdfFromProto for SumScaled {
    ///     const NAME: &'static str = "my_crate.SumScaled";
    ///
    ///     fn try_from_proto(
    ///         payload: &[u8],
    ///         ctx: &FunctionDecodeCtx<'_>,
    ///     ) -> Result<Arc<AggregateUDF>> {
    ///         let factor = i64::from_le_bytes(payload.try_into().unwrap());
    ///         Ok(Arc::new(AggregateUDF::new_from_impl(SumScaled::new(
    ///             ctx.name(),
    ///             factor,
    ///         ))))
    ///     }
    /// }
    ///
    /// config.update_extension(SumScaled::register_proto)?;
    /// ```
    trait AggregateUdfFromProto : AggregateUDFImpl => AggregateUDF,
    names_fn: aggregate_udf_names,
    kind_label: "aggregate UDF"
}

define_udf_from_proto! {
    /// Constructor that rebuilds a stateful window UDF from the [`UDFState`]
    /// written by [`WindowUDFImpl::try_encode_state`].
    ///
    /// ```ignore
    /// impl WindowUDFImpl for RowTimes {
    ///     fn try_encode_state(
    ///         &self,
    ///         _ctx: &FunctionEncodeCtx<'_>,
    ///     ) -> Result<Option<UDFState>> {
    ///         Ok(Some(Self::encode_state(self.factor.to_le_bytes().to_vec())))
    ///     }
    ///     // ...
    /// }
    ///
    /// impl WindowUdfFromProto for RowTimes {
    ///     const NAME: &'static str = "my_crate.RowTimes";
    ///
    ///     fn try_from_proto(
    ///         payload: &[u8],
    ///         ctx: &FunctionDecodeCtx<'_>,
    ///     ) -> Result<Arc<WindowUDF>> {
    ///         let factor = i64::from_le_bytes(payload.try_into().unwrap());
    ///         Ok(Arc::new(WindowUDF::new_from_impl(RowTimes::new(
    ///             ctx.name(),
    ///             factor,
    ///         ))))
    ///     }
    /// }
    ///
    /// config.update_extension(RowTimes::register_proto)?;
    /// ```
    trait WindowUdfFromProto : WindowUDFImpl => WindowUDF,
    names_fn: window_udf_names,
    kind_label: "window UDF"
}

define_udf_from_proto! {
    /// Constructor that rebuilds a stateful higher-order function from the
    /// [`UDFState`] written by [`HigherOrderUDFImpl::try_encode_state`].
    ///
    /// ```ignore
    /// impl HigherOrderUDFImpl for TaggedTransform {
    ///     fn try_encode_state(
    ///         &self,
    ///         _ctx: &FunctionEncodeCtx<'_>,
    ///     ) -> Result<Option<UDFState>> {
    ///         Ok(Some(Self::encode_state(self.tag.to_le_bytes().to_vec())))
    ///     }
    ///     // ...
    /// }
    ///
    /// impl HigherOrderUdfFromProto for TaggedTransform {
    ///     const NAME: &'static str = "my_crate.TaggedTransform";
    ///
    ///     fn try_from_proto(
    ///         payload: &[u8],
    ///         ctx: &FunctionDecodeCtx<'_>,
    ///     ) -> Result<Arc<HigherOrderUDF>> {
    ///         let tag = i64::from_le_bytes(payload.try_into().unwrap());
    ///         Ok(Arc::new(HigherOrderUDF::new_from_impl(
    ///             TaggedTransform::new(ctx.name(), tag),
    ///         )))
    ///     }
    /// }
    ///
    /// config.update_extension(TaggedTransform::register_proto)?;
    /// ```
    trait HigherOrderUdfFromProto : HigherOrderUDFImpl => HigherOrderUDF,
    names_fn: higher_order_udf_names,
    kind_label: "higher-order function"
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{DataType, Field, FieldRef};
    use datafusion_common::not_impl_err;
    use datafusion_expr::function::{
        AccumulatorArgs, PartitionEvaluatorArgs, WindowUDFFieldArgs,
    };
    use datafusion_expr::{
        Accumulator, ColumnarValue, HigherOrderFunctionArgs, HigherOrderReturnFieldArgs,
        HigherOrderSignature, LambdaParametersProgress, PartitionEvaluator,
        ScalarFunctionArgs, Signature, ValueOrLambda, Volatility,
    };

    use crate::config::SessionConfig;

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct StubScalar {
        name: String,
        aliases: Vec<String>,
        sig: Signature,
    }

    impl StubScalar {
        fn new(name: &str) -> Self {
            Self {
                name: name.to_string(),
                aliases: vec![],
                sig: Signature::exact(vec![DataType::Int64], Volatility::Immutable),
            }
        }
    }

    impl ScalarUDFImpl for StubScalar {
        fn name(&self) -> &str {
            &self.name
        }
        fn aliases(&self) -> &[String] {
            &self.aliases
        }
        fn signature(&self) -> &Signature {
            &self.sig
        }
        fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
            Ok(DataType::Int64)
        }
        fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
            not_impl_err!("test stub")
        }
    }

    impl ScalarUdfFromProto for StubScalar {
        const NAME: &'static str = "test.SharedName";

        fn try_from_proto(
            _payload: &[u8],
            ctx: &FunctionDecodeCtx<'_>,
        ) -> Result<Arc<ScalarUDF>> {
            Ok(Arc::new(ScalarUDF::new_from_impl(Self::new(ctx.name()))))
        }
    }

    macro_rules! stub_scalar_decoder {
        ($ty:ident, $wire:expr, $ret_name:expr) => {
            #[derive(Debug, PartialEq, Eq, Hash)]
            struct $ty(Signature);

            impl ScalarUDFImpl for $ty {
                fn name(&self) -> &str {
                    $ret_name
                }
                fn signature(&self) -> &Signature {
                    &self.0
                }
                fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
                    Ok(DataType::Int64)
                }
                fn invoke_with_args(
                    &self,
                    _args: ScalarFunctionArgs,
                ) -> Result<ColumnarValue> {
                    not_impl_err!("test stub")
                }
            }

            impl ScalarUdfFromProto for $ty {
                const NAME: &'static str = $wire;

                fn try_from_proto(
                    _payload: &[u8],
                    _ctx: &FunctionDecodeCtx<'_>,
                ) -> Result<Arc<ScalarUDF>> {
                    Ok(Arc::new(ScalarUDF::new_from_impl(Self(Signature::exact(
                        vec![DataType::Int64],
                        Volatility::Immutable,
                    )))))
                }
            }
        };
    }

    stub_scalar_decoder!(CollidingScalar, "test.SharedName", "colliding");
    stub_scalar_decoder!(OtherScalar, "test.OtherScalar", "other");
    stub_scalar_decoder!(UnnamedScalar, "", "unnamed");
    stub_scalar_decoder!(WrongNameScalar, "test.WrongName", "actual_name");

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct AliasedScalar(Signature);

    impl ScalarUDFImpl for AliasedScalar {
        fn name(&self) -> &str {
            "canonical"
        }
        fn aliases(&self) -> &[String] {
            static ALIASES: std::sync::LazyLock<Vec<String>> =
                std::sync::LazyLock::new(|| vec!["alias_name".to_string()]);
            &ALIASES
        }
        fn signature(&self) -> &Signature {
            &self.0
        }
        fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
            Ok(DataType::Int64)
        }
        fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
            not_impl_err!("test stub")
        }
    }

    impl ScalarUdfFromProto for AliasedScalar {
        const NAME: &'static str = "test.AliasedScalar";

        fn try_from_proto(
            _payload: &[u8],
            _ctx: &FunctionDecodeCtx<'_>,
        ) -> Result<Arc<ScalarUDF>> {
            Ok(Arc::new(ScalarUDF::new_from_impl(Self(Signature::exact(
                vec![DataType::Int64],
                Volatility::Immutable,
            )))))
        }
    }

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct StubAgg(Signature);

    impl AggregateUDFImpl for StubAgg {
        fn name(&self) -> &str {
            "stub_agg"
        }
        fn signature(&self) -> &Signature {
            &self.0
        }
        fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
            Ok(DataType::Int64)
        }
        fn accumulator(&self, _args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
            not_impl_err!("test stub")
        }
    }

    impl AggregateUdfFromProto for StubAgg {
        const NAME: &'static str = "test.SharedName";

        fn try_from_proto(
            _payload: &[u8],
            _ctx: &FunctionDecodeCtx<'_>,
        ) -> Result<Arc<AggregateUDF>> {
            not_impl_err!("test stub")
        }
    }

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct StubWin(Signature);

    impl WindowUDFImpl for StubWin {
        fn name(&self) -> &str {
            "stub_win"
        }
        fn signature(&self) -> &Signature {
            &self.0
        }
        fn partition_evaluator(
            &self,
            _args: PartitionEvaluatorArgs,
        ) -> Result<Box<dyn PartitionEvaluator>> {
            not_impl_err!("test stub")
        }
        fn field(&self, field_args: WindowUDFFieldArgs) -> Result<FieldRef> {
            Ok(Arc::new(Field::new(
                field_args.name(),
                DataType::Int64,
                true,
            )))
        }
    }

    impl WindowUdfFromProto for StubWin {
        const NAME: &'static str = "test.SharedName";

        fn try_from_proto(
            _payload: &[u8],
            _ctx: &FunctionDecodeCtx<'_>,
        ) -> Result<Arc<WindowUDF>> {
            not_impl_err!("test stub")
        }
    }

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct StubHof(HigherOrderSignature);

    impl HigherOrderUDFImpl for StubHof {
        fn name(&self) -> &str {
            "stub_hof"
        }
        fn signature(&self) -> &HigherOrderSignature {
            &self.0
        }
        fn coerce_value_types(&self, _arg_types: &[DataType]) -> Result<Vec<DataType>> {
            not_impl_err!("test stub")
        }
        fn lambda_parameters(
            &self,
            _step: usize,
            _fields: &[ValueOrLambda<FieldRef, Option<FieldRef>>],
        ) -> Result<LambdaParametersProgress> {
            not_impl_err!("test stub")
        }
        fn return_field_from_args(
            &self,
            _args: HigherOrderReturnFieldArgs,
        ) -> Result<FieldRef> {
            not_impl_err!("test stub")
        }
        fn invoke_with_args(
            &self,
            _args: HigherOrderFunctionArgs,
        ) -> Result<ColumnarValue> {
            not_impl_err!("test stub")
        }
    }

    impl HigherOrderUdfFromProto for StubHof {
        const NAME: &'static str = "test.SharedName";

        fn try_from_proto(
            _payload: &[u8],
            _ctx: &FunctionDecodeCtx<'_>,
        ) -> Result<Arc<HigherOrderUDF>> {
            not_impl_err!("test stub")
        }
    }

    #[test]
    fn register_is_idempotent_for_the_same_type() -> Result<()> {
        let mut registry = ProtoDecoderRegistry::new();
        StubScalar::register_proto(&mut registry)?;
        StubScalar::register_proto(&mut registry)?;
        assert_eq!(
            scalar_udf_names(&registry).collect::<Vec<_>>(),
            [StubScalar::NAME]
        );
        Ok(())
    }

    #[test]
    fn register_rejects_a_name_collision_between_types() -> Result<()> {
        let mut registry = ProtoDecoderRegistry::new();
        StubScalar::register_proto(&mut registry)?;
        let err = CollidingScalar::register_proto(&mut registry).unwrap_err();
        assert!(err.to_string().contains("already registered"), "{err}");
        assert!(err.to_string().contains(StubScalar::NAME), "{err}");
        Ok(())
    }

    #[test]
    fn register_rejects_an_empty_name() {
        let mut registry = ProtoDecoderRegistry::new();
        let err = UnnamedScalar::register_proto(&mut registry).unwrap_err();
        assert!(err.to_string().contains("empty name"), "{err}");
        assert_eq!(scalar_udf_names(&registry).count(), 0);
    }

    #[test]
    fn all_four_function_kinds_are_scoped_apart() -> Result<()> {
        let mut registry = ProtoDecoderRegistry::new();
        StubScalar::register_proto(&mut registry)?;
        StubAgg::register_proto(&mut registry)?;
        StubWin::register_proto(&mut registry)?;
        StubHof::register_proto(&mut registry)?;

        assert_eq!(
            scalar_udf_names(&registry).collect::<Vec<_>>(),
            ["test.SharedName"]
        );
        assert_eq!(
            aggregate_udf_names(&registry).collect::<Vec<_>>(),
            ["test.SharedName"]
        );
        assert_eq!(
            window_udf_names(&registry).collect::<Vec<_>>(),
            ["test.SharedName"]
        );
        assert_eq!(
            higher_order_udf_names(&registry).collect::<Vec<_>>(),
            ["test.SharedName"]
        );
        Ok(())
    }

    #[test]
    fn update_extension_composes_libraries_and_preserves_clones() -> Result<()> {
        let mut config = SessionConfig::new();
        config.update_extension(StubScalar::register_proto)?;
        let snapshot = config.clone();
        config.update_extension(OtherScalar::register_proto)?;

        let sorted_names = |cfg: &SessionConfig| {
            let reg = cfg.get_extension::<ProtoDecoderRegistry>().unwrap();
            let mut names: Vec<String> =
                scalar_udf_names(&reg).map(str::to_string).collect();
            names.sort();
            names
        };

        assert_eq!(sorted_names(&config), [OtherScalar::NAME, StubScalar::NAME]);
        assert_eq!(sorted_names(&snapshot), [StubScalar::NAME]);
        Ok(())
    }

    #[test]
    fn decode_ctx_checks_name_and_allows_aliases() -> Result<()> {
        let mut config = SessionConfig::new();
        config.update_extension(StubScalar::register_proto)?;
        config.update_extension(WrongNameScalar::register_proto)?;
        config.update_extension(AliasedScalar::register_proto)?;
        let task_ctx = TaskContext::default().with_session_config(config);

        let ctx = FunctionDecodeCtx::new("my_fn", &task_ctx);
        let decoded =
            ctx.decode_scalar_udf("my_fn", Some(&[]), Some(StubScalar::NAME))?;
        assert_eq!(decoded.name(), "my_fn");

        let aliased =
            ctx.decode_scalar_udf("alias_name", Some(&[]), Some(AliasedScalar::NAME))?;
        assert_eq!(aliased.name(), "canonical");

        let err = ctx
            .decode_scalar_udf("expected_name", Some(&[]), Some(WrongNameScalar::NAME))
            .unwrap_err();
        assert!(
            err.to_string().contains(
                "Decoder for scalar function type 'test.WrongName' returned a function \
                 named 'actual_name', expected 'expected_name'"
            ),
            "{err}"
        );

        let missing = ctx
            .decode_scalar_udf("missing_fn", Some(&[]), Some("test.Unregistered"))
            .unwrap_err();
        assert!(
            missing.to_string().contains(
                "Registered scalar function types: test.AliasedScalar, test.SharedName, test.WrongName"
            ),
            "{missing}"
        );
        Ok(())
    }
}
