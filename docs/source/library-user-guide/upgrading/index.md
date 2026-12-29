<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
-->

# Upgrade Guide

For released versions, see [Past Upgrade Guides](#past-upgrade-guides).

## DataFusion 57.0.0

**Note:** DataFusion `57.0.0` has not been released yet. The information provided
in this section pertains to features and changes that have already been merged
to the main branch and are awaiting release in this version.

### Migrating from `PhysicalExtensionCodec` to `ProtoDecoderRegistry`

Per-type decoder registries backed by [`ProtoDecoderRegistry`] are now the
preferred API for serializing custom physical extensions with
`datafusion-proto`. Existing `PhysicalExtensionCodec` and
`ComposedPhysicalExtensionCodec` implementations continue to work as a fallback,
but we recommend migrating to the per-type registry traits.

Each extension type writes its own wire name and state, and independent crates
register decoders into one session-scoped `ProtoDecoderRegistry` in any order
through `SessionConfig::update_extension`. Name collisions fail at registration
instead of silently decoding the wrong type.

| Before (`PhysicalExtensionCodec`)                                       | After (`ProtoDecoderRegistry`)                                                                 |
| ----------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------- |
| `try_encode` / `try_decode`                                             | `ExecutionPlan::try_to_proto` (`ctx.extension_node::<Self>(...)`) + [`ExtensionPlanFromProto`] |
| `try_encode_expr` / `try_decode_expr`                                   | `PhysicalExpr::try_to_proto` (`extension_expr_node::<Self>(...)`) + [`ExtensionExprFromProto`] |
| `try_encode` / `try_decode` for `DataSourceExec`                        | `DataSource::try_to_proto_source` + [`ExtensionDataSourceFromProto`]                           |
| `try_encode` / `try_decode` for file `DataSourceExec`                   | `FileSource::try_to_proto_file_source` + [`ExtensionFileSourceFromProto`]                      |
| `try_encode` / `try_decode` for `DataSinkExec`                          | `DataSink::try_to_proto_sink` + [`ExtensionDataSinkFromProto`]                                 |
| `try_encode_udf` / `try_decode_udf`                                     | `ScalarUDFImpl::try_encode_state` + [`ScalarUdfFromProto`]                                     |
| `try_encode_udaf` / `try_decode_udaf`                                   | `AggregateUDFImpl::try_encode_state` + [`AggregateUdfFromProto`]                               |
| `try_encode_udwf` / `try_decode_udwf`                                   | `WindowUDFImpl::try_encode_state` + [`WindowUdfFromProto`]                                     |
| `try_encode_higher_order_function` / `try_decode_higher_order_function` | `HigherOrderUDFImpl::try_encode_state` + [`HigherOrderUdfFromProto`]                           |
| `ComposedPhysicalExtensionCodec::new(vec![...])`                        | `config.update_extension(...)` per crate (order-independent)                                   |

#### Custom `ExecutionPlan` (`try_encode` / `try_decode`)

Before:

```rust,ignore
impl PhysicalExtensionCodec for MyCodec {
    fn try_encode(
        &self,
        node: Arc<dyn ExecutionPlan>,
        buf: &mut Vec<u8>,
        _proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<()> {
        let Some(plan) = node.downcast_ref::<MyExec>() else {
            return not_impl_err!("unsupported plan");
        };
        buf.extend_from_slice(&plan.encode_state()?);
        Ok(())
    }

    fn try_decode(
        &self,
        buf: &[u8],
        inputs: &[Arc<dyn ExecutionPlan>],
        _ctx: &TaskContext,
        _proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        MyExec::decode_state(buf, inputs)
    }
}
```

After:

```rust,ignore
impl ExecutionPlan for MyExec {
    fn try_to_proto(
        &self,
        ctx: &ExecutionPlanEncodeCtx<'_>,
    ) -> Result<Option<PhysicalPlanNode>> {
        Ok(Some(ctx.extension_node::<Self>(
            self.encode_state()?,
            self.children(),
        )?))
    }
    // ...
}

impl ExtensionPlanFromProto for MyExec {
    const NAME: &'static str = "my_crate.MyExec";

    fn try_from_proto(
        node: &PhysicalPlanNode,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let Some(PhysicalPlanType::Extension(ext)) = &node.physical_plan_type else {
            return internal_err!("MyExec expects an extension node");
        };
        let inputs = ctx.decode_children(&ext.inputs)?;
        MyExec::decode_state(&ext.node, &inputs)
    }
}
```

#### Custom `PhysicalExpr` (`try_encode_expr` / `try_decode_expr`)

Before:

```rust,ignore
impl PhysicalExtensionCodec for MyCodec {
    fn try_encode_expr(
        &self,
        node: &Arc<dyn PhysicalExpr>,
        buf: &mut Vec<u8>,
        _ctx: &PhysicalExprEncodeCtx<'_>,
    ) -> Result<()> {
        let Some(expr) = node.downcast_ref::<MyExpr>() else {
            return not_impl_err!("unsupported expr");
        };
        buf.extend_from_slice(&expr.encode_state()?);
        Ok(())
    }

    fn try_decode_expr(
        &self,
        buf: &[u8],
        inputs: &[Arc<dyn PhysicalExpr>],
        _ctx: &PhysicalExprDecodeCtx<'_>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        MyExpr::decode_state(buf, inputs)
    }
}
```

After:

```rust,ignore
impl PhysicalExpr for MyExpr {
    fn try_to_proto(
        &self,
        ctx: &PhysicalExprEncodeCtx<'_>,
    ) -> Result<Option<PhysicalExprNode>> {
        Ok(Some(extension_expr_node::<Self>(
            ctx,
            self.encode_state()?,
            self.children(),
        )?))
    }
    // ...
}

impl ExtensionExprFromProto for MyExpr {
    const NAME: &'static str = "my_crate.MyExpr";

    fn try_from_proto(
        node: &PhysicalExprNode,
        ctx: &PhysicalExprDecodeCtx<'_>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        let Some(ExprType::Extension(ext)) = &node.expr_type else {
            return internal_err!("MyExpr expects an extension node");
        };
        let inputs = ctx.decode_children_expressions(&ext.inputs)?;
        MyExpr::decode_state(&ext.expr, &inputs)
    }
}
```

#### Custom `DataSource`, `FileSource`, and `DataSink`

Implement `DataSource::try_to_proto_source` + `ExtensionDataSourceFromProto`,
`FileSource::try_to_proto_file_source` + `ExtensionFileSourceFromProto`, or
`DataSink::try_to_proto_sink` + `ExtensionDataSinkFromProto`. DataFusion
serializes and rebuilds `DataSourceExec`, `FileScanConfig`, and `DataSinkExec`
automatically. See [`DataSource`, `FileSource` and `DataSink` serialize only their own state](#datasource-filesource-and-datasink-serialize-only-their-own-state)
below for full snippets.

#### Stateful functions (`try_encode_udf` / `udaf` / `udwf` / `higher_order_function`)

Before:

```rust,ignore
impl PhysicalExtensionCodec for MyCodec {
    fn try_encode_udf(&self, node: &ScalarUDF, buf: &mut Vec<u8>) -> Result<()> {
        if let Some(udf) = node.inner().as_any().downcast_ref::<MyUdf>() {
            buf.extend_from_slice(&udf.offset.to_le_bytes());
        }
        Ok(())
    }

    fn try_decode_udf(&self, _name: &str, buf: &[u8]) -> Result<Arc<ScalarUDF>> {
        MyUdf::decode_state(buf)
    }
}
```

After:

```rust,ignore
impl ScalarUDFImpl for MyUdf {
    fn try_encode_state(&self, _ctx: &FunctionEncodeCtx<'_>) -> Result<Option<UDFState>> {
        Ok(Some(Self::encode_state(self.offset.to_le_bytes().to_vec())))
    }
    // ...
}

impl ScalarUdfFromProto for MyUdf {
    const NAME: &'static str = "my_crate.MyUdf";

    fn try_from_proto(
        payload: &[u8],
        _ctx: &FunctionDecodeCtx<'_>,
    ) -> Result<Arc<ScalarUDF>> {
        MyUdf::decode_state(payload)
    }
}
```

Use the matching `try_encode_state` hook and `*UdfFromProto` trait for
aggregate, window, and higher-order functions.

#### Replacing `ComposedPhysicalExtensionCodec`

Before:

```rust,ignore
// Codec order must match on both the encoding and decoding sides.
let codec = ComposedPhysicalExtensionCodec::new(vec![
    Arc::new(CrateACodec),
    Arc::new(CrateBCodec),
]);
let proto = PhysicalPlanNode::try_from_physical_plan(plan, &codec)?;
let decoded = proto.try_into_physical_plan(&ctx.task_ctx(), &codec)?;
```

After:

```rust,ignore
// Encoding requires no codec or decoder registration.
let bytes = physical_plan_to_bytes(plan)?;

// Decoding registers each crate's decoders in any order.
// Always use `update_extension`; `with_extension` replaces existing decoders.
let mut config = SessionConfig::new();
config.update_extension(|registry: &mut ProtoDecoderRegistry| {
    MyExec::register_proto(registry)?;
    MyExpr::register_proto(registry)?;
    MyUdf::register_proto(registry)
})?;
let ctx = SessionContext::new_with_config(config);
let decoded = physical_plan_from_bytes(&bytes, ctx.task_ctx().as_ref())?;
```

See the [Serializing Extensions guide](../serializing-extensions.md) and the
[`extension_crate` example](https://github.com/apache/datafusion/blob/main/datafusion-examples/examples/proto/extension_crate.rs)
for a complete end-to-end walkthrough.

[`ProtoDecoderRegistry`]: https://docs.rs/datafusion-proto-models/latest/datafusion_proto_models/struct.ProtoDecoderRegistry.html
[`ExtensionPlanFromProto`]: https://docs.rs/datafusion-physical-plan/latest/datafusion_physical_plan/proto/trait.ExtensionPlanFromProto.html
[`ExtensionExprFromProto`]: https://docs.rs/datafusion-physical-expr/latest/datafusion_physical_expr/proto/trait.ExtensionExprFromProto.html
[`ExtensionDataSourceFromProto`]: https://docs.rs/datafusion-datasource/latest/datafusion_datasource/source/trait.ExtensionDataSourceFromProto.html
[`ExtensionFileSourceFromProto`]: https://docs.rs/datafusion-datasource/latest/datafusion_datasource/file/trait.ExtensionFileSourceFromProto.html
[`ExtensionDataSinkFromProto`]: https://docs.rs/datafusion-datasource/latest/datafusion_datasource/sink/trait.ExtensionDataSinkFromProto.html
[`AggregateUdfFromProto`]: https://docs.rs/datafusion-execution/latest/datafusion_execution/proto/trait.AggregateUdfFromProto.html
[`WindowUdfFromProto`]: https://docs.rs/datafusion-execution/latest/datafusion_execution/proto/trait.WindowUdfFromProto.html
[`HigherOrderUdfFromProto`]: https://docs.rs/datafusion-execution/latest/datafusion_execution/proto/trait.HigherOrderUdfFromProto.html

### Stateful function serialization moved to decoder registries

A scalar, aggregate, window, or higher-order function with per-instance state
can serialize itself and no longer needs a `PhysicalExtensionCodec`
([#28009]). Existing codecs keep working. We recommend these changes:

| If your code                                                                    | Change it to                                                                                                                                     |
| ------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------ |
| Serializes a stateful function in `PhysicalExtensionCodec::try_encode_udf`      | Implement `try_encode_state` on the function and [`ScalarUdfFromProto`], then register it with `config.update_extension(MyUdf::register_proto)?` |
| Calls `ExecutionPlanEncodeCtx::encode_udaf` or `encode_udwf` (deprecated)       | Call `encode_udaf_definition` or `encode_udwf_definition`                                                                                        |
| Calls `ExecutionPlanEncodeCtx::encode_udf` (deprecated)                         | Call `encode_expr`                                                                                                                               |
| Builds `PhysicalScalarUdfNode` or `PhysicalHigherOrderUdfNode` with `name: ...` | Set `function: Some(Function::Name(...))`. The `name` field moved into a `oneof`                                                                 |

The first row applies in the same way to `try_encode_udaf`, `try_encode_udwf`,
and `try_encode_higher_order_function`, with the matching `*UdfFromProto`
trait.

[#28009]: https://github.com/apache/datafusion/pull/28009
[`ScalarUdfFromProto`]: https://docs.rs/datafusion-execution/latest/datafusion_execution/proto/trait.ScalarUdfFromProto.html

### `OutputRequirementExec` stays in the plan until the physical planner's final check

`PhysicalOptimizer::new()` no longer includes
`OutputRequirements::new_remove_mode()`, so that the physical planner can check
the query's `ORDER BY` after every rule ([#26481]). If you add physical
optimizer rules or run the rules yourself:

- A rule that matches on the root node must look through
  `OutputRequirementExec`:

  ```rust,ignore
  let root = match plan.downcast_ref::<OutputRequirementExec>() {
      Some(marker) => marker.input(),
      None => plan,
  };
  ```

- A rule that breaks the query's `ORDER BY` now fails planning. If it adds a
  node above the sort, that node must report the order it keeps in its plan
  properties.
- Do not position rules relative to the removal rule, which is gone from the
  list.
- If you run the rules without the physical planner, run
  `OutputRequirements::new_remove_mode()` and then `ProjectionPushdown` after
  them to get the plan the planner produces. The removal is required before
  serializing the plan with `datafusion-proto`.

[#26481]: https://github.com/apache/datafusion/issues/26481

### Removed `CoalesceBatchesExec` and the `coalesce_batches` option

Remove any explicit setting of `datafusion.execution.coalesce_batches`
([#28058]). The option has had no effect since 53.0.0.

```sql
-- Delete statements like this from your session setup.
SET datafusion.execution.coalesce_batches = false;
```

In Rust, remove uses of `ExecutionOptions::coalesce_batches`,
`SessionConfig::with_coalesce_batches`, and `SessionConfig::coalesce_batches`.
If your plan used `CoalesceBatchesExec`, coalesce batches inside your operators
using [`BatchCoalescer`] or [`LimitedBatchCoalescer`].

[#28058]: https://github.com/apache/datafusion/pull/28058
[`LimitedBatchCoalescer`]: https://docs.rs/datafusion/latest/datafusion/physical_plan/coalesce/struct.LimitedBatchCoalescer.html
[`BatchCoalescer`]: https://docs.rs/arrow/latest/arrow/compute/struct.BatchCoalescer.html

### Custom `MemoryPool`s should override `MemoryPool::transfer`

`MemoryPool` has a new provided method, `transfer`, that moves bytes between
the reservations of two consumers without making them free in between
([#28316]). DataFusion calls it when a producer hands memory over to a
`MergeMemoryPool`. The default grows the target reservation and then shrinks
the source, so the bytes are counted twice in between, and a pool backed by
another allocator acquires them there and releases them again. Override
`transfer` to move the bytes in one step. A pool that tracks only a total can
leave it empty, as `GreedyMemoryPool` does. A pool that keeps a count per
consumer, or per `can_spill`, must move the bytes between those counts, also
when it wraps another pool. A pool that wraps another should forward it:

```rust,ignore
fn transfer(&self, from: &MemoryReservation, to: &MemoryReservation, bytes: usize) {
    self.inner.transfer(from, to, bytes);
}
```

[#28316]: https://github.com/apache/datafusion/pull/28316

### `WindowAggExec` reserves memory

`WindowAggExec` now reserves the memory of the rows it buffers, their
concatenation and the window results ([#27868]). It cannot spill, so with a
memory limit, a window query that needs more than the limit now fails with
`ResourcesExhausted`. The results of each `PARTITION BY` partition, before they
are concatenated, are not reserved yet.

[#27868]: https://github.com/apache/datafusion/pull/27868

### Removed temporary aggregation migration flag

The `datafusion.execution.enable_migration_aggregate` flag and the old
aggregation implementation it selected have been removed ([#27743]). Remove
any explicit setting of the flag, including the
`ExecutionOptions::enable_migration_aggregate` Rust field. No replacement is
needed: the new implementation was already the default.

```sql
-- Remove statements like this one
SET datafusion.execution.enable_migration_aggregate = false;
```

[#27743]: https://github.com/apache/datafusion/pull/27743

### `ParquetSink`s created by `ParquetFormat` no longer retain written file metadata

`COPY` and `INSERT` no longer keep the `ParquetMetaData` of the files they
write, so that memory does not grow with the number of files written
([#27027]). If you downcast the sink of such a plan to call `written()`,
construct the `ParquetSink` yourself instead and don't call
`ParquetSink::with_retain_written_metadata(false)`.

[#27027]: https://github.com/apache/datafusion/pull/27027

### Range partitioning accepts equal split points

`datafusion_common::validate_range_split_points` and `RangePartitioning`
constructors now accept non-decreasing split points instead of requiring
strictly ordered ones. Equal adjacent split points describe empty partitions
([#27384]).

If your code relied on these functions returning an error for duplicate split
points, check for duplicates yourself before calling them.

[#27384]: https://github.com/apache/datafusion/pull/27384

### Parquet write buffer capacity must be nonzero

`ParquetOptions::maximum_buffered_record_batches_per_stream` now has type
`ConfigNonZeroUsize` instead of `usize`. Even for nonzero capacities, Rust
callers must replace direct assignments of `n` with
`ConfigNonZeroUsize::try_new(n)?` and use `.get()` to read the value as a `usize`.
The default remains `2`.

### Substrait consumers use explicit scope context

Custom relation and expression callbacks on `SubstraitConsumer` take a final
`&SubstraitConsumerContext` argument, which replaces the push and pop scope
methods ([#26890]). Forward it when calling conversion helpers or consuming
child relations and expressions:

```rust,ignore
// Before
async fn consume_filter(&self, rel: &FilterRel) -> Result<LogicalPlan> {
    let input = self.consume_rel(rel.input.as_deref().unwrap()).await?;
    // ...
}

// After
async fn consume_filter(
    &self,
    rel: &FilterRel,
    context: &SubstraitConsumerContext,
) -> Result<LogicalPlan> {
    let input = self.consume_rel(rel.input.as_deref().unwrap(), context).await?;
    // ...
}
```

- Remove implementations of `push_outer_schema`, `pop_outer_schema`,
  `get_outer_schema`, `push_lambda_parameters`, `pop_lambda_parameters`, and
  `lambda_variable`, and remove embedded `DefaultSubstraitLambdaConsumer` values.
- Resolve outer references and lambda parameters with the context's
  `get_outer_schema` and `lambda_variable` methods.
- To enter a scope, pass `context.with_outer_schema(...)` or
  `context.with_lambda_parameters(...)` to nested conversions. No pop operation
  is needed.
- For a new conversion started directly through a helper, pass
  `&SubstraitConsumerContext::default()`.
- Store custom scoped values with `context.with_extension(Arc::new(value))` and
  read them with `context.get_extension::<MyScope>()`.

[#26890]: https://github.com/apache/datafusion/pull/26890

### NULL results of set-monotonic aggregate UDFs

A UDAF that returns `SetMonotonicity::Increasing` or `Decreasing` must return a
non-NULL result once it has seen a non-NULL input, and must not go back to NULL
as more inputs are added, because window ordering inference now relies on this
([#27439]). See [`SetMonotonicity`] for details.

`AggregateFunctionExpr::get_result_ordering` now describes an ever-expanding
frame with `NULLS FIRST`. `PlainAggregateWindowExpr::add_equal_orderings` is
deprecated; inspect the window execution plan's equivalence properties instead.

[#27439]: https://github.com/apache/datafusion/pull/27439
[`SetMonotonicity`]: https://github.com/apache/datafusion/blob/4926a018a405890e82862d93b24317d51c082967/datafusion/expr/src/udaf.rs#L1730-L1755

### `datafusion-spark` moved to its own repository

The `datafusion-spark` crate is now developed and released in
[apache/datafusion-spark], starting with `57.0.0` ([#27337]). The crate name is
unchanged.

`datafusion-cli` no longer has a `--spark` flag. The Spark SQL dialect is still
available without the Spark function library:

```sql
SET datafusion.sql_parser.dialect = 'spark';
```

`SparkOptions` and `MapKeyDedupPolicy` have also been removed from
`datafusion_common::config`, along with the `ConfigOptions::spark` field and
the `datafusion.spark.map_key_dedup_policy` key ([#27371]). Use the key defined
by the [apache/datafusion-spark] extension instead:

```sql
SET spark.map_key_dedup_policy = 'LAST_WIN';
```

[apache/datafusion-spark]: https://github.com/apache/datafusion-spark
[#27337]: https://github.com/apache/datafusion/pull/27337
[#27371]: https://github.com/apache/datafusion/pull/27371

### `PruningPredicate` has a statistics key type

`PruningPredicate`, `RequiredColumns` and `PruningPredicateBuilder` have a new
type parameter with a default
([#27736](https://github.com/apache/datafusion/pull/27736)). Most code compiles
without changes.

`PruningStatistics` has a new type parameter `K` with the default `Column`. Its
methods take `&K` instead of `&Column`. Existing implementations of
`PruningStatistics`, bounds such as `T: PruningStatistics`, and trait objects
such as `dyn PruningStatistics` mean `PruningStatistics<Column>`, so they
compile without changes.

A type that implements `PruningStatistics` for more than one key must name the
key when it calls `num_containers` or `row_counts`, because these methods take
no key:

```rust,ignore
let rows = PruningStatistics::<Column>::row_counts(&statistics);
```

Code that lets the compiler infer the type of a `PruningPredicate` or a
`RequiredColumns` from nothing else must name the type.

The type parameter is the statistics key. It lets a statistics source prune
on expressions that are not columns, such as the fields of a struct. See the
[`datafusion-pruning` crate documentation] for an overview of statistics keys,
resolvers and statistics sources.

`LiteralGuarantee` has the same type parameter with the same default, and
`PruningPredicate::literal_guarantees` returns guarantees with the key type of
the predicate.

[`datafusion-pruning` crate documentation]: https://docs.rs/datafusion-pruning/latest/datafusion_pruning/

### `LiteralGuarantee` moved to `datafusion-pruning`

`LiteralGuarantee` and `Guarantee` moved from
`datafusion_physical_expr::utils` to the `datafusion-pruning` crate. The
pruning crate is the only user of these types. There is no deprecated
re-export, because `datafusion-physical-expr` cannot depend on
`datafusion-pruning`.

```diff
-use datafusion_physical_expr::utils::{Guarantee, LiteralGuarantee};
+use datafusion_pruning::{Guarantee, LiteralGuarantee};
```

In the `datafusion` crate, the types are at
`datafusion::physical_optimizer::pruning`.

The `column` field of `LiteralGuarantee` is renamed to `key`, because a
guarantee can be about an expression that is not a column:

```diff
-let name = guarantee.column.name();
+let name = guarantee.key.name();
```

`LiteralGuarantee::analyze_with` is removed. It was hidden from the
documentation and was not part of the public API. Use
`LiteralGuarantee::analyze` for guarantees on columns, or
`PruningPredicate::literal_guarantees` for guarantees on other expressions.

### `PagePruningAccessPlanFilter::new` is replaced by a builder

`PagePruningAccessPlanFilter` is built for one Parquet file, so that it can
prune with the statistics of struct fields
([#27736](https://github.com/apache/datafusion/pull/27736)). Use
`PagePruningAccessPlanFilterBuilder`, which also takes the Parquet schema of
the file:

```diff
-let filter = PagePruningAccessPlanFilter::new(&predicate, schema);
+let parquet_schema = metadata.file_metadata().schema_descr_ptr();
+let filter =
+    PagePruningAccessPlanFilterBuilder::new(&predicate, &schema, &parquet_schema)
+        .build();
```

Build one filter for each file. Before, one filter could prune every file of a
scan, because it found each column by name in each file. A filter now holds
leaf column indexes of the file that it was built for. If you use it with a
file that has another column layout, the filter does not prune that file.

### `RowGroupAccessPlanFilter::prune_by_statistics` takes a `ParquetPruningPredicate`

`RowGroupAccessPlanFilter::prune_by_statistics` and
`RowGroupAccessPlanFilter::prune_by_statistics_with_metadata` took a
`PruningPredicate` and built a predicate for the file again on each call. A
caller that prunes one row group at a time paid for that build on every call.

Both methods now take a `ParquetPruningPredicate`, which you build one time for
each file with `ParquetPruningPredicate::try_new`, and reuse for every call on
that file. They no longer take the Arrow schema, because the predicate holds
it. `try_new` returns `None` if the predicate can never prune:

```diff
-filter.prune_by_statistics_with_metadata(&arrow_schema, &metadata, &predicate, &metrics);
+let parquet_schema = metadata.file_metadata().schema_descr_ptr();
+if let Some(predicate) =
+    ParquetPruningPredicate::try_new(expr, &arrow_schema, &parquet_schema, max_in_list_size)?
+{
+    filter.prune_by_statistics_with_metadata(&metadata, &predicate, &metrics);
+}
```

`prune_by_statistics` changes in the same way: remove the first argument (the
Arrow schema). If you use the predicate with a file that has another column
layout, the predicate does not prune that file.

### `PagePruningAccessPlanFilter::prune_plan_with_page_index` no longer takes the Arrow schema

The filter uses the Arrow schema that `PagePruningAccessPlanFilterBuilder::new`
got:

```diff
-filter.prune_plan_with_page_index(plan, &arrow_schema, parquet_schema, &metadata, &metrics);
+filter.prune_plan_with_page_index(plan, parquet_schema, &metadata, &metrics);
```

### `FileMetadataCache` is keyed by object store and path

`FileMetadataCache` is shared by all object stores of a `RuntimeEnv` but was
keyed only by the file's path, so files with the same path in different stores
could be served each other's metadata. Its key is now `FileMetadataCacheKey`, the
store's `ObjectStoreUrl` together with the path:

```diff
- pub type FileMetadataCache = dyn Cache<Path, CachedFileMetadataEntry>;
+ pub type FileMetadataCache = dyn Cache<FileMetadataCacheKey, CachedFileMetadataEntry>;
```

The store's `ObjectStoreUrl` is now passed along with the cache:

- `CachedParquetFileReaderFactory::new` takes it as a new second argument.
- `DFParquetMetadata::with_file_metadata_cache` and
  `ParquetFileReader::with_metadata_cache` take
  `Option<(Arc<FileMetadataCache>, ObjectStoreUrl)>`.
- `ObjectStoreRegistry` has a new required method, `get_store_url`, the reverse
  of `get_store`. A registry that wraps another should forward it. Returning
  `None` is correct, but disables metadata caching where only the `ObjectStore`
  is known, such as schema inference.
- The `metadata_cache` table function in `datafusion-cli` has a new first
  column, `object_store_url`.

### `COPY TO` ordering

`COPY TO` no longer guarantees preservation of its input's ordering, which
aligns with the SQL specification ([#27393]). Add an explicit `ORDER BY` when
output order matters. No extra sort runs if the input is already ordered that
way.

```sql
-- Before
COPY (SELECT * FROM t) TO 'ordered.parquet';
-- After
COPY (SELECT * FROM t ORDER BY c1) TO 'ordered.parquet';
```

[#27393]: https://github.com/apache/datafusion/pull/27393

### `SET` parses runtime byte sizes exactly

`SET datafusion.runtime.*` byte size settings, such as
`datafusion.runtime.memory_limit`, use an exact integer parser ([#28186]).

- `SET` accepts a plain byte count, such as `'1025'`.
- `SET` rejects inputs that the old `f64` parser accepted: exponents such as
  `'1e3K'`, a leading `+` such as `'+1K'`, `'NaNK'`, a fraction without a unit
  such as `'1.5'`, and a `.` without a digit on each side such as `'1.K'` or
  `'.5K'`. Write `'1000K'`, `'1K'` or `'0.5K'` instead.
- A value that does not fit in the setting returns an error. Before, it
  clamped to the largest value.

The error message for an invalid value also changed. It now has the form
`Invalid value '<value>' for '<setting>': invalid byte size: <reason>`.

[#28186]: https://github.com/apache/datafusion/pull/28186

### `PARTITIONED BY` column names are normalized like other identifiers

`PARTITIONED BY` column names in `COPY TO` and `CREATE EXTERNAL TABLE` are now
normalized the same way as other SQL identifiers ([#27808]).

Quote partition column names that contain uppercase letters:

```sql
-- Before
CREATE EXTERNAL TABLE t STORED AS PARQUET PARTITIONED BY (Year) LOCATION 'data/';
-- After
CREATE EXTERNAL TABLE t STORED AS PARQUET PARTITIONED BY ("Year") LOCATION 'data/';
```

`CopyToStatement::partitioned_by` and
`CreateExternalTable::table_partition_cols` in `datafusion_sql::parser` are now
`Vec<Ident>`. Use `Ident::with_quote('"', name)` to keep a name's exact
spelling.

[#27808]: https://github.com/apache/datafusion/pull/27808

### Deprecated `Expr::Wildcard` has been removed

`Expr::Wildcard`, deprecated since version 46.0.0, has been removed, including
from the Protobuf and Substrait serialization ([#27380]). For counting rows,
use `count_all()` or `count_all_window()`.

[#27380]: https://github.com/apache/datafusion/pull/27380

### Statistics must have one `ColumnStatistics` per schema field

Planning now fails with an error if an `ExecutionPlan` or `StatisticsProvider`
reports a different number of `Statistics::column_statistics` than its schema
has fields ([#25694]). Before, this could panic or return another column's
values.

Start from `Statistics::new_unknown`, or project a child's statistics with
`Statistics::project` if the plan changes its columns:

```rust
# use datafusion::arrow::datatypes::SchemaRef;
# use datafusion::common::{Statistics, stats::Precision};
# struct MyExec { schema: SchemaRef }
# impl MyExec {
# fn schema(&self) -> SchemaRef { self.schema.clone() }
# fn statistics(&self, num_rows: usize) -> Statistics {
let statistics = Statistics::new_unknown(&self.schema())
    .with_num_rows(Precision::Exact(num_rows));
# statistics
# }
# }
```

[#25694]: https://github.com/apache/datafusion/pull/25694

### `aggregate_functional_dependencies` is deprecated

Use `aggregate_functional_dependencies_with_computed_inputs` instead
([#27113]). Its additional `computed_input_indices` argument lists, for each
`GROUP BY` expression, the input fields that a computed expression reads.

[#27113]: https://github.com/apache/datafusion/pull/27113

### `CreateFunction` argument and return types are `FieldRef`s

`OperateFunctionArg::data_type` is replaced by `OperateFunctionArg::field`, and
`CreateFunction::return_type` by `CreateFunction::return_field` ([#27102]).
Both are now `FieldRef`s instead of `DataType`s, so that `CREATE FUNCTION` can
declare argument and return types that need field metadata, such as extension
types.

```rust,ignore
// Before
let arg_types: Vec<DataType> = args.iter().map(|a| a.data_type.clone()).collect();
let return_type: Option<DataType> = definition.return_type;
```

```rust
# use datafusion::arrow::datatypes::DataType;
# use datafusion::logical_expr::{CreateFunction, OperateFunctionArg};
# fn example(args: &[OperateFunctionArg], definition: CreateFunction) {
// After
let arg_types: Vec<DataType> = args.iter().map(|a| a.field.data_type().clone()).collect();
let return_type: Option<DataType> = definition
    .return_field
    .map(|field| field.data_type().clone());
# }
```

`CreateFunction::try_new` takes `Option<FieldRef>` for the return type.

[#27102]: https://github.com/apache/datafusion/pull/27102

### `DataFrame`s built from arrays derive field nullability from the data

`DataFrame::from_columns` and the `dataframe!` macro now mark a field as
nullable only when its array may contain nulls (`Array::is_nullable`), instead
of marking every field as nullable ([#26934]). Update code that expects every
field of the resulting schema to be nullable.

[#26934]: https://github.com/apache/datafusion/pull/26934

### `CatalogProvider` and `SchemaProvider` lookup methods now return `Result`

The following methods now return `Result`, so that implementations backed by a
remote catalog can report a failed request ([#27644]):

- `CatalogProvider::schema_names`
- `CatalogProvider::schema`
- `SchemaProvider::table_names`
- `SchemaProvider::table_exist`

Implementations that cannot fail can wrap their existing return value in `Ok`:

```rust,ignore
// 56.0.0
fn table_exist(&self, name: &str) -> bool {
    self.tables.contains_key(name)
}
```

```rust
# use datafusion::error::Result;
# use std::collections::HashMap;
# struct MySchema { tables: HashMap<String, ()> }
# impl MySchema {
// 57.0.0
fn table_exist(&self, name: &str) -> Result<bool> {
    Ok(self.tables.contains_key(name))
}
# }
```

Callers need to handle the error, typically with `?`:

```rust,ignore
// 56.0.0
if let Some(schema) = catalog.schema("public") {
    for table in schema.table_names() { /* ... */ }
}
```

```rust
# use datafusion::catalog::CatalogProvider;
# use datafusion::error::Result;
# fn example(catalog: &dyn CatalogProvider) -> Result<()> {
// 57.0.0
if let Some(schema) = catalog.schema("public")? {
    for table in schema.table_names()? { /* ... */ }
}
# Ok(())
# }
```

The FFI wrappers (`FFI_CatalogProvider` and `FFI_SchemaProvider`) carry these
errors across the FFI boundary instead of dropping them.

[#27644]: https://github.com/apache/datafusion/pull/27644

### `DataSource`, `FileSource` and `DataSink` serialize only their own state

This change affects you if you serialize physical plans with `datafusion-proto`
and you have your own `DataSource`, `FileSource` or `DataSink` ([#26824]).
See [issue #27941] for the use case and the design.

Replace each whole-plan hook with the hook for its level, and return only your
own state. DataFusion writes the wrappers (`DataSourceExec`, `FileScanConfig`,
`DataSinkExec`). A type that DataFusion does not define uses the `extension`
arm, which carries a name and an opaque payload.

| Removed                                                    | Replacement                                                    |
| ---------------------------------------------------------- | -------------------------------------------------------------- |
| `DataSource::try_to_proto` → `PhysicalPlanNode`            | `DataSource::try_to_proto_source` → `DataSourceNode`           |
| `FileSource::try_to_proto(base, ctx)` → `PhysicalPlanNode` | `FileSource::try_to_proto_file_source(ctx)` → `FileSourceNode` |
| `DataSink::try_to_proto(exec, ctx)` → `PhysicalPlanNode`   | `DataSink::try_to_proto_sink(ctx)` → `DataSinkNode`            |

Before:

```rust,ignore
impl FileSource for MySource {
    fn try_to_proto(
        &self,
        base: &FileScanConfig,
        ctx: &ExecutionPlanEncodeCtx<'_>,
    ) -> Result<Option<PhysicalPlanNode>> {
        let my_msg = MyScan {
            base_conf: Some(base.try_to_proto(ctx)?),
            predicate: self.encode_predicate(ctx)?,
        };
        Ok(Some(PhysicalPlanNode { /* a plan-level extension node */ }))
    }
}
```

After:

```rust,ignore
impl FileSource for MySource {
    fn try_to_proto_file_source(
        &self,
        ctx: &ExecutionPlanEncodeCtx<'_>,
    ) -> Result<Option<FileSourceNode>> {
        Ok(Some(FileSourceNode {
            file_source_type: Some(FileSourceType::Extension(
                ExtensionFileSourceNode {
                    name: "my_source".into(),
                    payload: self.encode_predicate(ctx)?,
                },
            )),
        }))
    }
}
```

To decode the `extension` arm, implement
`datafusion_datasource::source::ExtensionDataSourceFromProto` (for a
`DataSource`) or `datafusion_datasource::file::ExtensionFileSourceFromProto`
(for a `FileSource`), and register it in the decoding session's
`ProtoDecoderRegistry`. The decoder receives the payload. A file source decoder
also receives the scan's `TableSchema`. DataFusion rebuilds `DataSourceExec`
and `FileScanConfig` around the decoded source.

```rust,ignore
impl ExtensionFileSourceFromProto for MySource {
    const NAME: &'static str = "my_crate.MySource";

    fn try_from_proto(
        payload: &[u8],
        table_schema: &TableSchema,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn FileSource>> {
        MySource::decode(payload, table_schema.clone(), ctx)
    }
}

let mut config = SessionConfig::new();
config.update_extension(MySource::register_proto)?;
```

To decode the `DataSink` `extension` arm, implement
`datafusion_datasource::sink::ExtensionDataSinkFromProto` and register it in
the decoding session's `ProtoDecoderRegistry`. DataFusion rebuilds
`DataSinkExec` around the decoded sink:

```rust,ignore
let mut config = SessionConfig::new();
config.update_extension(MySink::register_proto)?;
```

See the [`extension_crate` example](https://github.com/apache/datafusion/blob/main/datafusion-examples/examples/proto/extension_crate.rs)
for a custom expression, plan and file source that serialize, with one
function that registers all of their decoders.

[#26824]: https://github.com/apache/datafusion/pull/26824
[issue #27941]: https://github.com/apache/datafusion/issues/27941

### `TypeCoercionRewriter` no longer implements `TreeNodeRewriter`

`TypeCoercionRewriter` now coerces expressions via direct recursion to avoid
repeated subtree walks ([#28114]), so it no longer implements
`TreeNodeRewriter`. Call `TypeCoercionRewriter::coerce_expr` instead of
`TreeNode::rewrite` or `TreeNodeRewriter::f_up`:

<!-- Not run as a doctest: the "Before" code uses the removed TreeNodeRewriter impl -->

```rust,ignore
// Before
let coerced = expr.rewrite(&mut TypeCoercionRewriter::new(&schema))?.data;
```

```rust
# use datafusion::common::DFSchema;
# use datafusion::error::Result;
# use datafusion::logical_expr::Expr;
# use datafusion::optimizer::analyzer::type_coercion::TypeCoercionRewriter;
# fn example(expr: Expr, schema: DFSchema) -> Result<Expr> {
// After
let coerced = TypeCoercionRewriter::new(&schema).coerce_expr(expr)?;
# Ok(coerced)
# }
```

Note that `coerce_expr` always coerces the entire expression subtree, whereas
direct `TreeNodeRewriter::f_up` calls previously coerced only the outermost
node.

[#28114]: https://github.com/apache/datafusion/pull/28114

### Array constructors reject conflicting Arrow extension types

`make_array`, `array_append`, `array_prepend`, and `array_replace` (between the
input array and replacement value, including `_n` / `_all` variants) now
propagate element field metadata and fail during planning when inputs with the
same storage type carry different `ARROW:extension:name` annotations ([#27502]).
The same check applies recursively to nested `List`, `LargeList`,
`FixedSizeList`, `Struct`, and `Map` fields (including in `coalesce`). Cast
inputs to their storage type before combining values from different extension
types:

```sql
-- Before: succeeded with List(Utf8) and dropped extension metadata
SELECT make_array(first_ext, second_ext) FROM t;

-- After: fails during planning with differing values of 'ARROW:extension:name';
-- cast explicitly when plain storage values are intended
SELECT make_array(CAST(first_ext AS VARCHAR), CAST(second_ext AS VARCHAR)) FROM t;
```

[#27502]: https://github.com/apache/datafusion/pull/27502

### Decimal `avg` rounds instead of truncating

`avg` over decimals now rounds its result to the output scale, half away from
zero, instead of truncating it ([#27786]). Update expected results that relied
on truncation. Only the last digit of an inexact average changes.

```txt
SELECT avg(x) FROM (VALUES (CAST(1 AS DECIMAL(10, 2))), (CAST(2 AS DECIMAL(10, 2))), (CAST(2 AS DECIMAL(10, 2)))) AS t(x);
-- Before
1.666666
-- After
1.666667
```

[#27786]: https://github.com/apache/datafusion/pull/27786

### `FFI_ScalarUDF` passes scalar arguments as scalars

`FFI_ScalarUDF::invoke_with_args` now takes its arguments as
`FFI_ColumnarValue` instead of `WrappedArray`. A scalar argument reaches the
producer as `ColumnarValue::Scalar` instead of an array repeated to
`number_rows`. Both sides of the FFI boundary must be rebuilt against 57.0.0.
See [#28408] for details.

[#28408]: https://github.com/apache/datafusion/pull/28408

### `SessionStateBuilder::new_from_existing` keeps the existing function registries

`SessionStateBuilder::new_from_existing` now keeps every function registered under the
same names as in the existing `SessionState`. Previously it registered the functions again
in a random order, so a built-in function could replace one that had overridden it.

The builder's `scalar_functions()`, `higher_order_functions()`, `aggregate_functions()` and
`window_functions()` no longer return the existing functions, only those added to the
builder. Read the existing functions from the `SessionState` instead:

```rust,ignore
// Before
let mut builder = SessionStateBuilder::new_from_existing(state);
let functions = builder.scalar_functions().clone().unwrap_or_default();

// After
let functions = state.scalar_functions().clone();
let builder = SessionStateBuilder::new_from_existing(state);
```

### `PartitionedFile` extensions implement `FileExtension`

`PartitionedFile::with_extension` and `PartitionedFile::extension` accept only
types that implement the new `FileExtension` trait. `FileExtensions` is no longer
an alias of `datafusion_common::extensions::Extensions`. Implement the trait for
the types that you attach, and wrap a type from another crate:

```rust,ignore
// Before
let file = file.with_extension(String::from("my metadata"));

// After
struct MyMetadata(String);
impl FileExtension for MyMetadata {}

let file = file.with_extension(MyMetadata("my metadata".into()));
```

`datafusion-proto` now serializes `ParquetAccessPlan` and `ParquetRowSelection`.
Any other extension is an error unless it implements `FileExtension::try_to_proto`:

- To send the extension, also implement `FileExtensionFromProto`, and register the
  type on the session that decodes the plan.
- To leave it out, return `Ok(None)`. Do this only if the scan returns the same rows
  without the extension, for example because it is a cache.

See [#28615](https://github.com/apache/datafusion/issues/28615) for details.

## Past Upgrade Guides

The upgrade guides for released versions can be found here:

- [DataFusion 56.0.0](https://datafusion.apache.org/versions/56.0.0/library-user-guide/upgrading/56.0.0.html)
- [DataFusion 55.0.0](https://datafusion.apache.org/versions/55.2.0/library-user-guide/upgrading/55.0.0.html)
- [DataFusion 54.0.0](https://datafusion.apache.org/versions/54.1.0/library-user-guide/upgrading/54.0.0.html)
- [DataFusion 53.0.0](https://datafusion.apache.org/versions/53.0.0/library-user-guide/upgrading/53.0.0.html)
- [DataFusion 52.0.0](https://datafusion.apache.org/versions/52.0.0/library-user-guide/upgrading.html#datafusion-52-0-0)
- [DataFusion 51.0.0](https://datafusion.apache.org/versions/51.0.0/library-user-guide/upgrading.html#datafusion-51-0-0)
- [DataFusion 50.0.0](https://datafusion.apache.org/versions/50.0.0/library-user-guide/upgrading.html#datafusion-50-0-0)
- [DataFusion 49.0.0](https://datafusion.apache.org/versions/53.0.0/library-user-guide/upgrading/49.0.0.html)
- [DataFusion 48.0.1](https://datafusion.apache.org/versions/53.0.0/library-user-guide/upgrading/48.0.1.html)
- [DataFusion 48.0.0](https://datafusion.apache.org/versions/53.0.0/library-user-guide/upgrading/48.0.0.html)
- [DataFusion 47.0.0](https://datafusion.apache.org/versions/53.0.0/library-user-guide/upgrading/47.0.0.html)
- [DataFusion 46.0.0](https://datafusion.apache.org/versions/53.0.0/library-user-guide/upgrading/46.0.0.html)
