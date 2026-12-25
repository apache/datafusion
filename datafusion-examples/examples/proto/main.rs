// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! # Examples demonstrating DataFusion's plan serialization via the `datafusion-proto` crate
//!
//! These examples show how to serialize plans that contain extension types defined
//! outside the core DataFusion crate.
//!
//! Start with [`extension_crate`]. It demonstrates the recommended
//! `ProtoDecoderRegistry` API: each type serializes itself, and a crate
//! registers all of its decoders on the decoding session with one function.
//! [`extension_plan_registry`] shows the same API for combining plans from two
//! independent crates without codec ordering constraints.
//!
//! [`composed_extension_codec`] demonstrates the legacy
//! [`PhysicalExtensionCodec`] and [`ComposedPhysicalExtensionCodec`] API, which
//! remains available as a fallback for unnamed payloads or third-party types
//! that cannot implement the per-type traits. [`expression_deduplication`]
//! demonstrates the orthogonal [`PhysicalProtoConverterExtension`] decorator
//! pattern for caching repeated expressions.
//!
//! [`PhysicalExtensionCodec`]: datafusion_proto::physical_plan::PhysicalExtensionCodec
//! [`ComposedPhysicalExtensionCodec`]: datafusion_proto::physical_plan::ComposedPhysicalExtensionCodec
//! [`PhysicalProtoConverterExtension`]: datafusion_proto::physical_plan::PhysicalProtoConverterExtension
//!
//! ## Usage
//! ```bash
//! cargo run --example proto -- [all|composed_extension_codec|expression_deduplication|extension_crate|extension_plan_registry]
//! ```
//!
//! Each subcommand runs a corresponding example:
//! - `all`: run all examples included in this module
//!
//! - `composed_extension_codec`
//!   (file: composed_extension_codec.rs, desc: Legacy API: compose multiple `PhysicalExtensionCodec` implementations)
//!
//! - `expression_deduplication`
//!   (file: expression_deduplication.rs, desc: Example of expression caching/deduplication using `PhysicalProtoConverterExtension`)
//!
//! - `extension_crate`
//!   (file: extension_crate.rs, desc: Recommended API: a crate whose custom expression, plan, file source, and stateful UDF serialize through `ProtoDecoderRegistry`)
//!
//! - `extension_plan_registry`
//!   (file: extension_plan_registry.rs, desc: Recommended API: decode two crates' extension plans by name with `ProtoDecoderRegistry`, replacing `ComposedPhysicalExtensionCodec`)

// The module docs link to the example modules, which are private
#![allow(rustdoc::private_intra_doc_links)]

mod composed_extension_codec;
mod expression_deduplication;
mod extension_crate;
mod extension_plan_registry;

use datafusion::error::{DataFusionError, Result};
use strum::{IntoEnumIterator, VariantNames};
use strum_macros::{Display, EnumIter, EnumString, VariantNames};

#[derive(EnumIter, EnumString, Display, VariantNames)]
#[strum(serialize_all = "snake_case")]
enum ExampleKind {
    All,
    ComposedExtensionCodec,
    ExpressionDeduplication,
    ExtensionCrate,
    ExtensionPlanRegistry,
}

impl ExampleKind {
    const EXAMPLE_NAME: &str = "proto";

    fn runnable() -> impl Iterator<Item = ExampleKind> {
        ExampleKind::iter().filter(|v| !matches!(v, ExampleKind::All))
    }

    async fn run(&self) -> Result<()> {
        match self {
            ExampleKind::All => {
                for example in ExampleKind::runnable() {
                    println!("Running example: {example}");
                    Box::pin(example.run()).await?;
                }
            }
            ExampleKind::ComposedExtensionCodec => {
                composed_extension_codec::composed_extension_codec()?
            }
            ExampleKind::ExpressionDeduplication => {
                expression_deduplication::expression_deduplication()?
            }
            ExampleKind::ExtensionCrate => extension_crate::extension_crate().await?,
            ExampleKind::ExtensionPlanRegistry => {
                extension_plan_registry::extension_plan_registry()?
            }
        }
        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let usage = format!(
        "Usage: cargo run --example {} -- [{}]",
        ExampleKind::EXAMPLE_NAME,
        ExampleKind::VARIANTS.join("|")
    );

    let example: ExampleKind = std::env::args()
        .nth(1)
        .unwrap_or_else(|| ExampleKind::All.to_string())
        .parse()
        .map_err(|_| DataFusionError::Execution(format!("Unknown example. {usage}")))?;

    example.run().await
}
