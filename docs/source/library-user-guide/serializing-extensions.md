<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
-->

# Serializing Extensions

Distributed engines use `datafusion-proto` to serialize physical plans to bytes
and reconstruct them on remote workers. Built-in DataFusion operators,
expressions, sources, sinks, and functions serialize automatically.

For custom physical extensions, use per-type decoder registries backed by
[`ProtoDecoderRegistry`]. This is the preferred serialization API. It replaces
[`PhysicalExtensionCodec`] and [`ComposedPhysicalExtensionCodec`].

## Why use `ProtoDecoderRegistry`

- Each extension type writes its own wire name and state directly on the type.
- One `ProtoDecoderRegistry` on `SessionConfig` holds decoders for every
  extension kind.
- Independent crates register their decoders with
  `SessionConfig::update_extension` in any order.
- Name collisions between two types fail immediately at registration instead of
  decoding the wrong type at runtime.
- Only the decoding session registers decoders. The encoding side needs no
  decoder registration.

## Extension traits by kind

Each extension kind pairs an encode hook on the runtime trait with a `*FromProto`
decoder trait:

| Extension kind            | Encode hook                                                           | Decoder trait                    | Crate module                       |
| ------------------------- | --------------------------------------------------------------------- | -------------------------------- | ---------------------------------- |
| `ExecutionPlan`           | `ExecutionPlan::try_to_proto` (via `ctx.extension_node::<Self>(...)`) | [`ExtensionPlanFromProto`]       | `datafusion::physical_plan::proto` |
| `PhysicalExpr`            | `PhysicalExpr::try_to_proto` (via `extension_expr_node::<Self>(...)`) | [`ExtensionExprFromProto`]       | `datafusion::physical_plan::proto` |
| `DataSource`              | `DataSource::try_to_proto_source`                                     | [`ExtensionDataSourceFromProto`] | `datafusion::datasource::source`   |
| `FileSource`              | `FileSource::try_to_proto_file_source`                                | [`ExtensionFileSourceFromProto`] | `datafusion::datasource::file`     |
| `DataSink`                | `DataSink::try_to_proto_sink`                                         | [`ExtensionDataSinkFromProto`]   | `datafusion::datasource::sink`     |
| Stateful `ScalarUDF`      | `ScalarUDFImpl::try_encode_state`                                     | [`ScalarUdfFromProto`]           | `datafusion::execution::proto`     |
| Stateful `AggregateUDF`   | `AggregateUDFImpl::try_encode_state`                                  | [`AggregateUdfFromProto`]        | `datafusion::execution::proto`     |
| Stateful `WindowUDF`      | `WindowUDFImpl::try_encode_state`                                     | [`WindowUdfFromProto`]           | `datafusion::execution::proto`     |
| Stateful `HigherOrderUDF` | `HigherOrderUDFImpl::try_encode_state`                                | [`HigherOrderUdfFromProto`]      | `datafusion::execution::proto`     |

Stateless functions require no serialization code. DataFusion writes the SQL
function name, and the decoding session resolves that name through
`SessionContext::register_udf` (or `register_udaf`, `register_udwf`).

## Registering decoders on a session

Namespace every `NAME` constant with your crate name (for example,
`"my_crate.MyExec"`). Expose one registration function per extension crate that
calls `SessionConfig::update_extension`:

```rust,ignore
use datafusion::common::Result;
use datafusion::execution::proto::ScalarUdfFromProto;
use datafusion::physical_plan::proto::{
    ExtensionExprFromProto, ExtensionPlanFromProto, ProtoDecoderRegistry,
};
use datafusion::datasource::file::ExtensionFileSourceFromProto;
use datafusion::prelude::SessionConfig;

pub fn register_proto_decoders(config: &mut SessionConfig) -> Result<()> {
    config.update_extension(|registry: &mut ProtoDecoderRegistry| {
        MyExec::register_proto(registry)?;
        MyExpr::register_proto(registry)?;
        MyFileSource::register_proto(registry)?;
        MyStatefulUdf::register_proto(registry)
    })
}
```

Always use `SessionConfig::update_extension`. Do not use
`SessionConfig::with_extension`, because it replaces the existing
`ProtoDecoderRegistry` and discards decoders registered by other crates.

Once decoders are registered on the decoding session, serialize and deserialize
plans with `physical_plan_to_bytes` and `physical_plan_from_bytes` without a
custom codec:

```rust,ignore
use std::sync::Arc;
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_proto::bytes::{physical_plan_from_bytes, physical_plan_to_bytes};

// Coordinator: no decoder registration required.
let bytes = physical_plan_to_bytes(Arc::clone(&plan))?;

// Worker: register extension decoders in any order.
let mut config = SessionConfig::new();
crate_a::register_proto_decoders(&mut config)?;
crate_b::register_proto_decoders(&mut config)?;
let ctx = SessionContext::new_with_config(config);

let decoded = physical_plan_from_bytes(&bytes, ctx.task_ctx().as_ref())?;
```

See the [`extension_crate`] example for a complete crate with a custom
`ExecutionPlan`, `PhysicalExpr`, `FileSource`, stateless UDF, and stateful UDF.
See [`extension_plan_registry`] for combining plans from two independent crates.

## Migrating from `PhysicalExtensionCodec`

Existing [`PhysicalExtensionCodec`] and [`ComposedPhysicalExtensionCodec`]
implementations continue to work as a fallback for unnamed payloads or
third-party types that cannot implement the traits directly. For new code and
migrations, replace each codec method with its registry equivalent:

| `PhysicalExtensionCodec` API                                            | `ProtoDecoderRegistry` equivalent                                         |
| ----------------------------------------------------------------------- | ------------------------------------------------------------------------- |
| `try_encode` / `try_decode`                                             | `ExecutionPlan::try_to_proto` + [`ExtensionPlanFromProto`]                |
| `try_encode_expr` / `try_decode_expr`                                   | `PhysicalExpr::try_to_proto` + [`ExtensionExprFromProto`]                 |
| `try_encode` / `try_decode` for `DataSourceExec`                        | `DataSource::try_to_proto_source` + [`ExtensionDataSourceFromProto`]      |
| `try_encode` / `try_decode` for file `DataSourceExec`                   | `FileSource::try_to_proto_file_source` + [`ExtensionFileSourceFromProto`] |
| `try_encode` / `try_decode` for `DataSinkExec`                          | `DataSink::try_to_proto_sink` + [`ExtensionDataSinkFromProto`]            |
| `try_encode_udf` / `try_decode_udf`                                     | `ScalarUDFImpl::try_encode_state` + [`ScalarUdfFromProto`]                |
| `try_encode_udaf` / `try_decode_udaf`                                   | `AggregateUDFImpl::try_encode_state` + [`AggregateUdfFromProto`]          |
| `try_encode_udwf` / `try_decode_udwf`                                   | `WindowUDFImpl::try_encode_state` + [`WindowUdfFromProto`]                |
| `try_encode_higher_order_function` / `try_decode_higher_order_function` | `HigherOrderUDFImpl::try_encode_state` + [`HigherOrderUdfFromProto`]      |
| `ComposedPhysicalExtensionCodec::new(vec![...])`                        | `SessionConfig::update_extension` per crate                               |

See the [57.0.0 upgrade guide](upgrading/index.md#migrating-from-physicalextensioncodec-to-protodecoderregistry)
for before-and-after code snippets for each migration case.

[`ProtoDecoderRegistry`]: https://docs.rs/datafusion-proto-models/latest/datafusion_proto_models/struct.ProtoDecoderRegistry.html
[`PhysicalExtensionCodec`]: https://docs.rs/datafusion-proto/latest/datafusion_proto/physical_plan/trait.PhysicalExtensionCodec.html
[`ComposedPhysicalExtensionCodec`]: https://docs.rs/datafusion-proto/latest/datafusion_proto/physical_plan/struct.ComposedPhysicalExtensionCodec.html
[`ExtensionPlanFromProto`]: https://docs.rs/datafusion-physical-plan/latest/datafusion_physical_plan/proto/trait.ExtensionPlanFromProto.html
[`ExtensionExprFromProto`]: https://docs.rs/datafusion-physical-expr/latest/datafusion_physical_expr/proto/trait.ExtensionExprFromProto.html
[`ExtensionDataSourceFromProto`]: https://docs.rs/datafusion-datasource/latest/datafusion_datasource/source/trait.ExtensionDataSourceFromProto.html
[`ExtensionFileSourceFromProto`]: https://docs.rs/datafusion-datasource/latest/datafusion_datasource/file/trait.ExtensionFileSourceFromProto.html
[`ExtensionDataSinkFromProto`]: https://docs.rs/datafusion-datasource/latest/datafusion_datasource/sink/trait.ExtensionDataSinkFromProto.html
[`ScalarUdfFromProto`]: https://docs.rs/datafusion-execution/latest/datafusion_execution/proto/trait.ScalarUdfFromProto.html
[`AggregateUdfFromProto`]: https://docs.rs/datafusion-execution/latest/datafusion_execution/proto/trait.AggregateUdfFromProto.html
[`WindowUdfFromProto`]: https://docs.rs/datafusion-execution/latest/datafusion_execution/proto/trait.WindowUdfFromProto.html
[`HigherOrderUdfFromProto`]: https://docs.rs/datafusion-execution/latest/datafusion_execution/proto/trait.HigherOrderUdfFromProto.html
[`extension_crate`]: https://github.com/apache/datafusion/blob/main/datafusion-examples/examples/proto/extension_crate.rs
[`extension_plan_registry`]: https://github.com/apache/datafusion/blob/main/datafusion-examples/examples/proto/extension_plan_registry.rs
