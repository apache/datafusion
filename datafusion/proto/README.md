<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
-->

# Apache DataFusion Protobuf Serialization / Deserialization

[Apache DataFusion] is an extensible query execution framework, written in Rust, that uses [Apache Arrow] as its in-memory format.

This crate contains code to convert DataFusion plans to and from bytes using [Protocol Buffers],
which can be useful for sending plans over the network, for example when building a distributed
query engine.

See [API Docs] for details and examples.

## Serializing custom extensions

Use per-type decoder registries backed by `ProtoDecoderRegistry` to serialize
custom physical extensions. This is the preferred extension serialization API
and replaces `PhysicalExtensionCodec` and `ComposedPhysicalExtensionCodec`.

Each extension type writes its own wire name and state, and each extension crate
registers its decoders on the decoding session's `SessionConfig` with
`SessionConfig::update_extension` in any order:

| Extension kind            | Encode hook                            | Decoder trait                  |
| ------------------------- | -------------------------------------- | ------------------------------ |
| `ExecutionPlan`           | `ExecutionPlan::try_to_proto`          | `ExtensionPlanFromProto`       |
| `PhysicalExpr`            | `PhysicalExpr::try_to_proto`           | `ExtensionExprFromProto`       |
| `DataSource`              | `DataSource::try_to_proto_source`      | `ExtensionDataSourceFromProto` |
| `FileSource`              | `FileSource::try_to_proto_file_source` | `ExtensionFileSourceFromProto` |
| `DataSink`                | `DataSink::try_to_proto_sink`          | `ExtensionDataSinkFromProto`   |
| Stateful `ScalarUDF`      | `ScalarUDFImpl::try_encode_state`      | `ScalarUdfFromProto`           |
| Stateful `AggregateUDF`   | `AggregateUDFImpl::try_encode_state`   | `AggregateUdfFromProto`        |
| Stateful `WindowUDF`      | `WindowUDFImpl::try_encode_state`      | `WindowUdfFromProto`           |
| Stateful `HigherOrderUDF` | `HigherOrderUDFImpl::try_encode_state` | `HigherOrderUdfFromProto`      |

Existing `PhysicalExtensionCodec` and `ComposedPhysicalExtensionCodec`
implementations remain supported as a fallback for unnamed payloads and
third-party types. See the [`extension_crate` example] and the
[Serializing Extensions guide] for end-to-end examples and migration steps.

## Migrating generate-series serialization helpers

Generate-series encoding now uses `LazyBatchGenerator::try_to_proto`, with the
`proto` feature enabled. Existing `PhysicalPlanNodeExt` helpers remain available
as deprecated compatibility methods:

- Replace `try_into_generate_series_physical_plan` with
  `datafusion_functions_table::generate_series::proto::try_from_proto`.
- Replace `try_from_lazy_memory_exec` with `ExecutionPlan::try_to_proto` when
  handling `Ok(None)` yourself, or `AsExecutionPlan::try_from_physical_plan` for
  serialization with an extension codec.
- Replace `generate_series_name_to_str` and `str_to_generate_series_name` with
  explicit matches on `GenerateSeriesName::{GsGenerateSeries, GsRange}`.

A custom generator returning `Some(node)` is reconstructed as a built-in series
generator. Its rows, batch boundaries, and schema after reset must match that
built-in generator. Encode the initial state, not a partially consumed cursor.
`Ok(None)` permits extension fallback; `Err` stops serialization. The existing
single-generator protobuf wire format is unchanged.

[apache arrow]: https://arrow.apache.org/
[apache datafusion]: https://datafusion.apache.org/
[protocol buffers]: https://protobuf.dev/
[api docs]: http://docs.rs/datafusion-proto/latest
[`extension_crate` example]: https://github.com/apache/datafusion/blob/main/datafusion-examples/examples/proto/extension_crate.rs
[serializing extensions guide]: https://datafusion.apache.org/library-user-guide/serializing-extensions.html
