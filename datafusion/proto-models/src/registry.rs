// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! A name-keyed store of decoders for extension types.
//!
//! DataFusion serializes several kinds of polymorphic value: `ExecutionPlan`,
//! `PhysicalExpr`, and in time the `DataSource`, `DataSink` and
//! `LazyBatchGenerator` families. A built-in gets its own wire variant, so the
//! wire format names it. An extension shares one catch-all variant with every
//! other extension of its kind, so the payload has to carry a name and the
//! decoding session has to map that name back to a decoder.
//!
//! [`ProtoDecoderRegistry`] is that map, once, for every kind. The key is a
//! pair: the trait the decoder produces, and the name on the wire. Keying on
//! the trait as well as the name means one session carries one registry rather
//! than one per kind, and two kinds may use the same name without a collision.
//!
//! The registry never names a decode context, or any trait it dispatches to.
//! It stores each decoder type-erased and hands it back on a downcast, which is
//! what lets it sit in this crate, below every crate that owns one of those
//! traits. Each kind supplies a small typed facade next to its own trait —
//! `datafusion-physical-plan` for `ExecutionPlan`, and so on — so that a caller
//! never writes a `TypeId` or a downcast by hand.

use std::any::{Any, TypeId, type_name};
use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::fmt;
use std::sync::Arc;

use datafusion_common::{Result, config_err};

/// Identity of a registered decoder, used to distinguish an idempotent
/// re-registration from a genuine name collision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecoderIdentity {
    kind: DecoderIdentityKind,
    type_name: &'static str,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum DecoderIdentityKind {
    /// Static Rust type identity (for stateless `FromProto` traits).
    Type(TypeId),
    /// Dynamic/stateful decoder scoped by concrete type and an explicit
    /// discriminator (for example, an FFI plugin's `library_marker_id`).
    Keyed(TypeId, u64),
    /// Distinct instance identity (concrete type + pointer address).
    /// Re-registering the same `Arc` is idempotent; registering two distinct
    /// instances of the same struct under one name is a collision.
    Instance(TypeId, usize),
}

impl DecoderIdentity {
    /// Identity for a stateless Rust type `T`.
    pub fn of_type<T: ?Sized + 'static>() -> Self {
        Self {
            kind: DecoderIdentityKind::Type(TypeId::of::<T>()),
            type_name: type_name::<T>(),
        }
    }

    /// Identity for a stateful/dynamic decoder of type `T` distinguished by
    /// an explicit `key` (such as an FFI plugin's `library_marker_id`).
    pub fn keyed<T: ?Sized + 'static>(key: u64) -> Self {
        Self {
            kind: DecoderIdentityKind::Keyed(TypeId::of::<T>(), key),
            type_name: type_name::<T>(),
        }
    }

    /// Identity for a specific decoder instance `T` at `ptr`.
    pub fn instance<T: ?Sized + 'static>(ptr: *const T) -> Self {
        Self {
            kind: DecoderIdentityKind::Instance(
                TypeId::of::<T>(),
                ptr.cast::<()>().addr(),
            ),
            type_name: type_name::<T>(),
        }
    }

    /// The Rust type name associated with this identity.
    pub fn type_name(&self) -> &'static str {
        self.type_name
    }
}

impl fmt::Display for DecoderIdentity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.kind {
            DecoderIdentityKind::Type(_) => write!(f, "{}", self.type_name),
            DecoderIdentityKind::Keyed(_, key) => {
                write!(f, "{} (key={key:#x})", self.type_name)
            }
            DecoderIdentityKind::Instance(_, addr) => {
                write!(f, "{} (instance={addr:#x})", self.type_name)
            }
        }
    }
}

/// One registered decoder, plus the identity that makes re-registering the
/// same decoder a no-op while a genuine name collision is an error.
#[derive(Clone)]
struct Registered {
    decoder: Arc<dyn Any + Send + Sync>,
    identity: DecoderIdentity,
}

/// A store of extension decoders, keyed by the trait they produce and the name
/// the encoder wrote on the wire.
///
/// A session carries one registry, as a `SessionConfig` extension. Every
/// library that ships extension types adds its decoders to that registry with
/// `SessionConfig::update_extension`, which creates the registry if there is
/// none:
///
/// ```rust,ignore
/// // in each library
/// pub fn register(config: &mut SessionConfig) -> Result<()> {
///     config.update_extension(MyExec::register_proto)?;
///     config.update_extension(MyExpr::register_proto)
/// }
///
/// // in the application that owns the session
/// let mut config = SessionConfig::new();
/// lib_one::register(&mut config)?;
/// lib_two::register(&mut config)?;
/// ```
///
/// Do not attach a registry with `SessionConfig::with_extension`: it replaces
/// the registry, so it discards the decoders that other libraries added.
///
/// The libraries need to know nothing about each other, and the order they are
/// called in does not matter: lookup is by name, and a real collision is an
/// error from [`register_decoder`](Self::register_decoder).
///
/// Callers normally reach this type through a kind's typed facade rather than
/// through the methods here.
#[derive(Clone, Default)]
pub struct ProtoDecoderRegistry {
    decoders: HashMap<(TypeId, String), Registered>,
}

impl ProtoDecoderRegistry {
    /// Create an empty registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Register `decoder` under `name`, for extensions dispatched as `Kind`.
    ///
    /// `Kind` is the trait object the decoder produces, such as
    /// `dyn ExecutionPlan`. `T` is the concrete type being registered; it is
    /// used only for identity, so that registering the same type twice is a
    /// no-op while a *different* type under a taken name is an error. `D` is
    /// the decoder itself, whose type the matching
    /// [`decoder`](Self::decoder) call must name exactly.
    pub fn register_decoder<Kind, T, D>(&mut self, name: &str, decoder: D) -> Result<()>
    where
        Kind: ?Sized + 'static,
        T: ?Sized + 'static,
        D: Any + Send + Sync,
    {
        self.register_decoder_with_identity::<Kind, D>(
            name,
            DecoderIdentity::of_type::<T>(),
            decoder,
        )
    }

    /// Register `decoder` under `name`, for extensions dispatched as `Kind`,
    /// using an explicit [`DecoderIdentity`] for idempotency and collision
    /// checks.
    pub fn register_decoder_with_identity<Kind, D>(
        &mut self,
        name: &str,
        identity: DecoderIdentity,
        decoder: D,
    ) -> Result<()>
    where
        Kind: ?Sized + 'static,
        D: Any + Send + Sync,
    {
        let registered = Registered {
            decoder: Arc::new(decoder),
            identity,
        };
        if name.is_empty() {
            return config_err!(
                "Cannot register the extension {} decoder for {} under an empty name",
                kind_label::<Kind>(),
                registered.identity
            );
        }
        match self
            .decoders
            .entry((TypeId::of::<Kind>(), name.to_string()))
        {
            Entry::Vacant(entry) => {
                entry.insert(registered);
                Ok(())
            }
            // Re-registering the same identity is a no-op: sessions are often
            // configured by more than one layer of an application.
            Entry::Occupied(entry) if entry.get().identity == registered.identity => {
                Ok(())
            }
            Entry::Occupied(entry) => config_err!(
                "Extension {} name '{}' is already registered by {}, cannot register {}. \
                 Namespace the name with the owning crate to avoid the collision.",
                kind_label::<Kind>(),
                entry.key().1,
                entry.get().identity,
                registered.identity
            ),
        }
    }

    /// The decoder registered under `name` for extensions dispatched as `Kind`.
    ///
    /// `D` must be the same type the matching
    /// [`register_decoder`](Self::register_decoder) call supplied. A different
    /// `D` reads as "not registered" rather than as an error, because the two
    /// calls are always made by the same facade.
    pub fn decoder<Kind, D>(&self, name: &str) -> Option<&D>
    where
        Kind: ?Sized + 'static,
        D: Any + Send + Sync,
    {
        let registered = self
            .decoders
            .get(&(TypeId::of::<Kind>(), name.to_string()))?;
        registered.decoder.downcast_ref::<D>()
    }

    /// Every name registered for `Kind`, in arbitrary order.
    pub fn names<Kind: ?Sized + 'static>(&self) -> impl Iterator<Item = &str> {
        let kind = TypeId::of::<Kind>();
        self.decoders
            .keys()
            .filter(move |(registered_kind, _)| *registered_kind == kind)
            .map(|(_, name)| name.as_str())
    }
}

impl fmt::Debug for ProtoDecoderRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The decoders are opaque; the registered types are the useful part.
        let mut entries: Vec<&str> = self
            .decoders
            .values()
            .map(|r| r.identity.type_name())
            .collect();
        entries.sort_unstable();
        f.debug_struct("ProtoDecoderRegistry")
            .field("registered", &entries)
            .finish()
    }
}

/// The last path segment of a trait object's type name, for error messages:
/// `dyn datafusion_physical_plan::execution_plan::ExecutionPlan` reads as
/// `ExecutionPlan`.
fn kind_label<Kind: ?Sized + 'static>() -> &'static str {
    let name = type_name::<Kind>();
    name.rsplit("::").next().unwrap_or(name)
}

#[cfg(test)]
mod tests {
    use super::*;

    trait Plan {}
    trait Expr {}

    struct OnePlan;
    struct OtherPlan;

    type PlanDecoder = fn(u8) -> u8;
    type ExprDecoder = fn(u8) -> u16;

    fn plan_decoder(v: u8) -> u8 {
        v
    }
    fn other_plan_decoder(v: u8) -> u8 {
        v + 1
    }
    fn expr_decoder(v: u8) -> u16 {
        u16::from(v) + 1000
    }

    #[test]
    fn register_and_look_up_a_decoder() -> Result<()> {
        let mut registry = ProtoDecoderRegistry::new();
        registry.register_decoder::<dyn Plan, OnePlan, PlanDecoder>(
            "a-crate.OnePlan",
            plan_decoder,
        )?;

        let decoder = registry
            .decoder::<dyn Plan, PlanDecoder>("a-crate.OnePlan")
            .expect("the decoder must be registered");
        assert_eq!(decoder(7), 7);
        assert!(
            registry
                .decoder::<dyn Plan, PlanDecoder>("a-crate.Missing")
                .is_none()
        );
        Ok(())
    }

    #[test]
    fn the_same_name_under_two_kinds_does_not_collide() -> Result<()> {
        // The point of keying on the trait as well as the name: one session
        // carries one registry, and two kinds never see each other's names.
        let mut registry = ProtoDecoderRegistry::new();
        registry
            .register_decoder::<dyn Plan, OnePlan, PlanDecoder>("shared", plan_decoder)?;
        registry.register_decoder::<dyn Expr, OtherPlan, ExprDecoder>(
            "shared",
            expr_decoder,
        )?;

        assert_eq!(
            registry.decoder::<dyn Plan, PlanDecoder>("shared").unwrap()(1),
            1
        );
        assert_eq!(
            registry.decoder::<dyn Expr, ExprDecoder>("shared").unwrap()(1),
            1001
        );
        assert_eq!(
            registry.names::<dyn Plan>().collect::<Vec<_>>(),
            vec!["shared"]
        );
        assert_eq!(
            registry.names::<dyn Expr>().collect::<Vec<_>>(),
            vec!["shared"]
        );
        Ok(())
    }

    #[test]
    fn register_is_idempotent_for_the_same_type() -> Result<()> {
        let mut registry = ProtoDecoderRegistry::new();
        registry
            .register_decoder::<dyn Plan, OnePlan, PlanDecoder>("one", plan_decoder)?;
        registry
            .register_decoder::<dyn Plan, OnePlan, PlanDecoder>("one", plan_decoder)?;

        assert_eq!(registry.names::<dyn Plan>().count(), 1);
        Ok(())
    }

    #[test]
    fn register_rejects_a_name_collision_between_types() -> Result<()> {
        let mut registry = ProtoDecoderRegistry::new();
        registry
            .register_decoder::<dyn Plan, OnePlan, PlanDecoder>("one", plan_decoder)?;

        let err = registry
            .register_decoder::<dyn Plan, OtherPlan, PlanDecoder>(
                "one",
                other_plan_decoder,
            )
            .expect_err("a colliding registration must fail");
        let err = err.to_string();
        assert!(
            err.contains("already registered"),
            "unexpected error: {err}"
        );
        assert!(err.contains("Plan"), "the kind must be named: {err}");
        assert!(
            err.contains("OnePlan") && err.contains("OtherPlan"),
            "{err}"
        );
        Ok(())
    }

    #[test]
    fn register_rejects_an_empty_name() {
        let mut registry = ProtoDecoderRegistry::new();
        let err = registry
            .register_decoder::<dyn Plan, OnePlan, PlanDecoder>("", plan_decoder)
            .expect_err("an empty name must fail");
        assert!(
            err.to_string().contains("empty name"),
            "unexpected error: {err}"
        );
        assert_eq!(registry.names::<dyn Plan>().count(), 0);
    }

    #[test]
    fn a_decoder_of_another_type_reads_as_absent() -> Result<()> {
        let mut registry = ProtoDecoderRegistry::new();
        registry
            .register_decoder::<dyn Plan, OnePlan, PlanDecoder>("one", plan_decoder)?;

        // A facade always pairs the same `D` with the same `Kind`; a mismatch
        // means the caller asked the wrong facade.
        assert!(registry.decoder::<dyn Plan, ExprDecoder>("one").is_none());
        Ok(())
    }

    #[test]
    fn keyed_identity_distinguishes_same_rust_type_from_different_providers() -> Result<()>
    {
        struct FfiBridge;
        let mut registry = ProtoDecoderRegistry::new();

        registry.register_decoder_with_identity::<dyn Plan, PlanDecoder>(
            "shared.Exec",
            DecoderIdentity::keyed::<FfiBridge>(0x1000),
            plan_decoder,
        )?;

        // Same provider (same key): idempotent.
        registry.register_decoder_with_identity::<dyn Plan, PlanDecoder>(
            "shared.Exec",
            DecoderIdentity::keyed::<FfiBridge>(0x1000),
            plan_decoder,
        )?;

        // Different provider (same Rust TypeId, different key): collision.
        let err = registry
            .register_decoder_with_identity::<dyn Plan, PlanDecoder>(
                "shared.Exec",
                DecoderIdentity::keyed::<FfiBridge>(0x2000),
                other_plan_decoder,
            )
            .expect_err("two providers with the same name must collide");
        let msg = err.to_string();
        assert!(msg.contains("0x1000") && msg.contains("0x2000"), "{msg}");
        Ok(())
    }

    #[test]
    fn instance_identity_is_idempotent_for_same_ptr_and_collides_otherwise() -> Result<()>
    {
        #[expect(dead_code)]
        struct Stateful(u8);
        let a = Arc::new(Stateful(1));
        let b = Arc::new(Stateful(2));

        let mut registry = ProtoDecoderRegistry::new();
        registry.register_decoder_with_identity::<dyn Plan, PlanDecoder>(
            "stateful.Exec",
            DecoderIdentity::instance(Arc::as_ptr(&a)),
            plan_decoder,
        )?;

        // Same Arc allocation: idempotent.
        registry.register_decoder_with_identity::<dyn Plan, PlanDecoder>(
            "stateful.Exec",
            DecoderIdentity::instance(Arc::as_ptr(&a)),
            plan_decoder,
        )?;

        // Distinct allocation of the same struct: collision.
        let err = registry
            .register_decoder_with_identity::<dyn Plan, PlanDecoder>(
                "stateful.Exec",
                DecoderIdentity::instance(Arc::as_ptr(&b)),
                other_plan_decoder,
            )
            .expect_err("two distinct stateful instances under one name must collide");
        assert!(err.to_string().contains("already registered"), "{err}");
        Ok(())
    }
}
