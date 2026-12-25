// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

#![doc(
    html_logo_url = "https://raw.githubusercontent.com/apache/datafusion/19fe44cf2f30cbdd63d4a4f52c74055163c6cc38/docs/logos/standalone_logo/logo_original.svg",
    html_favicon_url = "https://raw.githubusercontent.com/apache/datafusion/19fe44cf2f30cbdd63d4a4f52c74055163c6cc38/docs/logos/standalone_logo/logo_original.svg"
)]
#![cfg_attr(docsrs, feature(doc_cfg))]
// Make sure fast / cheap clones on Arc are explicit:
// https://github.com/apache/datafusion/issues/11143
#![deny(clippy::clone_on_ref_ptr)]
#![cfg_attr(test, allow(clippy::needless_pass_by_value))]

//! Serialize / Deserialize DataFusion Plans to bytes
//!
//! This crate provides support for serializing and deserializing the
//! following structures to and from bytes:
//!
//! 1. [`LogicalPlan`]'s (including [`Expr`]),
//! 2. [`ExecutionPlan`]s (including [`PhysicalExpr`])
//!
//! [`LogicalPlan`]: datafusion_expr::LogicalPlan
//! [`Expr`]: datafusion_expr::Expr
//! [`ExecutionPlan`]: datafusion_physical_plan::ExecutionPlan
//! [`PhysicalExpr`]: datafusion_physical_expr::PhysicalExpr
//!
//! Internally, this crate is implemented by converting the plans to [protocol
//! buffers] using [prost].
//!
//! [protocol buffers]: https://developers.google.com/protocol-buffers
//! [prost]: https://docs.rs/prost/latest/prost/
//!
//! # Version Compatibility
//!
//! The serialized form are not guaranteed to be compatible across
//! DataFusion versions. A plan serialized with one version of DataFusion
//! may not be able to deserialized with a different version.
//!
//! # See Also
//!
//! The binary format created by this crate supports the full range of DataFusion
//! plans, but is DataFusion specific. See [datafusion-substrait] for a crate
//! which can encode many DataFusion plans using the [substrait.io] standard.
//!
//! [datafusion-substrait]: https://docs.rs/datafusion-substrait/latest/datafusion_substrait
//! [substrait.io]: https://substrait.io
//!
//! # Security
//!
//! Serialized plans are treated as trusted input. The application must validate
//! untrusted inputs as this crate does not validate that a plan is safe to
//! execute. See the [DataFusion Security Model] for more details.
//!
//! [DataFusion Security Model]: https://github.com/apache/datafusion/blob/main/SECURITY.md#serialized-plans
//!
//! # Serializing Custom Extensions
//!
//! Prefer per-type decoder registries backed by [`ProtoDecoderRegistry`] over
//! [`PhysicalExtensionCodec`] and [`ComposedPhysicalExtensionCodec`]. Each
//! extension type serializes its own wire name and state, and the decoding
//! session registers decoders in any order with
//! [`SessionConfig::update_extension`]:
//!
//! | Extension kind | Encode hook | Decoder trait |
//! | --- | --- | --- |
//! | [`ExecutionPlan`] | [`ExecutionPlan::try_to_proto`] | [`ExtensionPlanFromProto`] |
//! | [`PhysicalExpr`] | [`PhysicalExpr::try_to_proto`] | [`ExtensionExprFromProto`] |
//! | [`DataSource`] | [`DataSource::try_to_proto_source`] | [`ExtensionDataSourceFromProto`] |
//! | [`FileSource`] | [`FileSource::try_to_proto_file_source`] | [`ExtensionFileSourceFromProto`] |
//! | [`DataSink`] | [`DataSink::try_to_proto_sink`] | [`ExtensionDataSinkFromProto`] |
//! | Stateful `ScalarUDF` | [`ScalarUDFImpl::try_encode_state`] | [`ScalarUdfFromProto`] |
//! | Stateful `AggregateUDF` | [`AggregateUDFImpl::try_encode_state`] | [`AggregateUdfFromProto`] |
//! | Stateful `WindowUDF` | [`WindowUDFImpl::try_encode_state`] | [`WindowUdfFromProto`] |
//! | Stateful `HigherOrderUDF` | [`HigherOrderUDFImpl::try_encode_state`] | [`HigherOrderUdfFromProto`] |
//!
//! See the [`extension_crate` example] for a complete crate registering custom
//! plans, expressions, file sources, and stateful UDFs.
//!
//! [`ProtoDecoderRegistry`]: datafusion_proto_models::ProtoDecoderRegistry
//! [`PhysicalExtensionCodec`]: crate::physical_plan::PhysicalExtensionCodec
//! [`ComposedPhysicalExtensionCodec`]: crate::physical_plan::ComposedPhysicalExtensionCodec
//! [`SessionConfig::update_extension`]: datafusion_execution::config::SessionConfig::update_extension
//! [`ExecutionPlan::try_to_proto`]: datafusion_physical_plan::ExecutionPlan::try_to_proto
//! [`ExtensionPlanFromProto`]: datafusion_physical_plan::proto::ExtensionPlanFromProto
//! [`PhysicalExpr::try_to_proto`]: datafusion_physical_expr::PhysicalExpr::try_to_proto
//! [`ExtensionExprFromProto`]: datafusion_physical_plan::proto::ExtensionExprFromProto
//! [`DataSource`]: datafusion_datasource::source::DataSource
//! [`DataSource::try_to_proto_source`]: datafusion_datasource::source::DataSource::try_to_proto_source
//! [`ExtensionDataSourceFromProto`]: datafusion_datasource::source::ExtensionDataSourceFromProto
//! [`FileSource`]: datafusion_datasource::file::FileSource
//! [`FileSource::try_to_proto_file_source`]: datafusion_datasource::file::FileSource::try_to_proto_file_source
//! [`ExtensionFileSourceFromProto`]: datafusion_datasource::file::ExtensionFileSourceFromProto
//! [`DataSink`]: datafusion_datasource::sink::DataSink
//! [`DataSink::try_to_proto_sink`]: datafusion_datasource::sink::DataSink::try_to_proto_sink
//! [`ExtensionDataSinkFromProto`]: datafusion_datasource::sink::ExtensionDataSinkFromProto
//! [`ScalarUDFImpl::try_encode_state`]: datafusion_expr::ScalarUDFImpl::try_encode_state
//! [`ScalarUdfFromProto`]: datafusion_execution::proto::ScalarUdfFromProto
//! [`AggregateUDFImpl::try_encode_state`]: datafusion_expr::AggregateUDFImpl::try_encode_state
//! [`AggregateUdfFromProto`]: datafusion_execution::proto::AggregateUdfFromProto
//! [`WindowUDFImpl::try_encode_state`]: datafusion_expr::WindowUDFImpl::try_encode_state
//! [`WindowUdfFromProto`]: datafusion_execution::proto::WindowUdfFromProto
//! [`HigherOrderUDFImpl::try_encode_state`]: datafusion_expr::HigherOrderUDFImpl::try_encode_state
//! [`HigherOrderUdfFromProto`]: datafusion_execution::proto::HigherOrderUdfFromProto
//! [`extension_crate` example]: https://github.com/apache/datafusion/blob/main/datafusion-examples/examples/proto/extension_crate.rs
//!
//! # Example: Serializing [`Expr`]s
//! ```
//! # use datafusion_common::Result;
//! # use datafusion_expr::{col, lit, Expr};
//! # use datafusion_proto::bytes::Serializeable;
//! # fn main() -> Result<()>{
//! // Create a new `Expr` a < 5
//! let expr = col("a").lt(lit(5i32));
//!
//! // Convert it to bytes (for sending over the network, etc.)
//! let bytes = expr.to_bytes()?;
//!
//! // Decode bytes from somewhere (over network, etc.) back to Expr
//! let decoded_expr = Expr::from_bytes(&bytes)?;
//! assert_eq!(expr, decoded_expr);
//! # Ok(())
//! # }
//! ```
//!
//! # Example: Serializing [`LogicalPlan`]s
//! ```
//! # use datafusion::prelude::*;
//! # use datafusion_common::Result;
//! # use datafusion_proto::bytes::{logical_plan_from_bytes, logical_plan_to_bytes};
//! # #[tokio::main]
//! # async fn main() -> Result<()>{
//!  // Create a plan that scans table 't'
//!  let ctx = SessionContext::new();
//!  ctx.register_csv("t1", "tests/testdata/test.csv", CsvReadOptions::default()).await?;
//!  let plan = ctx.table("t1").await?.into_optimized_plan()?;
//!
//!  // Convert the plan into bytes (for sending over the network, etc.)
//!  let bytes = logical_plan_to_bytes(&plan)?;
//!
//!  // Decode bytes from somewhere (over network, etc.) back to LogicalPlan
//!  let logical_round_trip = logical_plan_from_bytes(&bytes, &ctx.task_ctx())?;
//!  assert_eq!(format!("{:?}", plan), format!("{:?}", logical_round_trip));
//! # Ok(())
//! # }
//! ```
//! # Example: Serializing [`ExecutionPlan`]s
//!
//! ```
//! # use datafusion::prelude::*;
//! # use datafusion_common::Result;
//! # use datafusion_proto::bytes::{physical_plan_from_bytes,physical_plan_to_bytes};
//! # #[tokio::main]
//! # async fn main() -> Result<()>{
//!  // Create a plan that scans table 't'
//!  let ctx = SessionContext::new();
//!  ctx.register_csv("t1", "tests/testdata/test.csv", CsvReadOptions::default()).await?;
//!  let physical_plan = ctx.table("t1").await?.create_physical_plan().await?;
//!
//!  // Convert the plan into bytes (for sending over the network, etc.)
//!  let bytes = physical_plan_to_bytes(physical_plan.clone())?;
//!
//!  // Decode bytes from somewhere (over network, etc.) back to ExecutionPlan
//!  let physical_round_trip = physical_plan_from_bytes(&bytes, &ctx.task_ctx())?;
//!  assert_eq!(format!("{:?}", physical_plan), format!("{:?}", physical_round_trip));
//! # Ok(())
//! # }
//! ```
pub mod bytes;
pub mod common;
pub mod logical_plan;
pub mod physical_plan;

pub mod protobuf {
    pub use datafusion_proto_common::common::proto_error;
    pub use datafusion_proto_common::protobuf_common::{
        ArrowFormat, ArrowOptions, ArrowType, AvroFormat, AvroOptions, CsvFormat,
        DfSchema, EmptyMessage, Field, JoinSide, NdJsonFormat, ParquetFormat,
        ScalarValue, Schema,
    };
    pub use datafusion_proto_common::{FromProtoError, ToProtoError};
    // Re-export every type from `datafusion-proto-models`'s generated module
    // so the existing `datafusion_proto::protobuf::Foo` paths keep resolving.
    // Going through the deeper `generated::datafusion` path (rather than
    // `datafusion_proto_models::protobuf`, which is itself a `pub use ::*`)
    // avoids a double wildcard re-export that some tools (cargo-semver-checks)
    // don't follow.
    pub use datafusion_proto_models::generated::datafusion::*;
}

/// Backwards-compatible re-export of the moved generated types.
///
/// The prost-generated structs now live in `datafusion-proto-models`;
/// this module preserves the legacy `datafusion_proto::generated::*` paths
/// for downstream callers. Prefer the [`protobuf`] module (or
/// [`datafusion_proto_models`] directly) in new code.
#[deprecated(
    since = "53.1.0",
    note = "use `datafusion_proto::protobuf` (or `datafusion_proto_models::protobuf`) instead"
)]
pub mod generated {
    /// Re-export of the prost-generated types defined in `datafusion.proto`.
    #[deprecated(
        since = "53.1.0",
        note = "use `datafusion_proto::protobuf` (or `datafusion_proto_models::protobuf`) instead"
    )]
    pub use datafusion_proto_models::generated::datafusion;

    /// Re-export of the prost-generated common types defined in
    /// `datafusion_common.proto`.
    #[deprecated(
        since = "53.1.0",
        note = "use `datafusion_proto_common::protobuf_common` instead"
    )]
    pub use datafusion_proto_models::generated::datafusion_common;
}

#[cfg(doctest)]
#[doc = include_str!("../README.md")]
mod readme_example_test {}
