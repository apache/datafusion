<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
-->

# Physical plan Substrait

This module converts between DataFusion [`ExecutionPlan`] trees and Substrait.
The consumer maps each supported `Rel` directly to a physical operator. It does
not build a [`LogicalPlan`], and it does not call the logical optimizer or
`SessionState::create_physical_plan`.

[`ExecutionPlan`]: https://docs.rs/datafusion/latest/datafusion/physical_plan/trait.ExecutionPlan.html
[`LogicalPlan`]: https://docs.rs/datafusion/latest/datafusion/logical_expr/enum.LogicalPlan.html

## Layout

The layout follows [`logical_plan`](../logical_plan):

```text
physical_plan/
  mod.rs
  consumer/
    mod.rs
    plan.rs                 # from_substrait_plan, Root names
    substrait_consumer.rs   # SubstraitConsumer trait
    rel/
      mod.rs                # from_substrait_rel, Rel dispatch, emit
      read_rel.rs
      filter_rel.rs
      project_rel.rs
      fetch_rel.rs
      sort_rel.rs
  producer/
    mod.rs                  # ExecutionPlan -> Substrait Rel
```

Later operators should follow the same split: one file per relation under
`consumer/rel/` (`join_rel.rs`, `hash_join_rel.rs`, `aggregate_rel.rs`,
`set_rel.rs`, `window_rel.rs`, `exchange_rel.rs`), with dispatch added in
`consumer/rel/mod.rs`.

## Public API

| Function                                      | Role                                                                           |
| --------------------------------------------- | ------------------------------------------------------------------------------ |
| `consumer::from_substrait_plan`               | Consume a full Substrait `Plan`, including `Root` names                        |
| `consumer::from_substrait_plan_with_consumer` | Consume a `Plan` with a custom `SubstraitConsumer`                             |
| `consumer::from_substrait_rel`                | Consume a single `Rel`. Existing tests pass a `HashMap` of function extensions |
| `consumer::from_substrait_rel_with_consumer`  | Consume a `Rel` with a custom `SubstraitConsumer`                              |
| `producer::to_substrait_rel`                  | Encode a physical plan as Substrait                                            |

`from_substrait_plan` accepts one relation tree. Expressions are decoded with the
logical expression consumer, then lowered with `SessionState::create_physical_expr`.
Implement `SubstraitConsumer` to override relation or expression conversion.

## Current coverage

Consumer:

| Rel                             | ExecutionPlan                                                    |
| ------------------------------- | ---------------------------------------------------------------- |
| `Read` (`LocalFiles`)           | Parquet `DataSourceExec` on the local filesystem                 |
| `Read` (`NamedTable`)           | `TableProvider::scan` for a table registered on `SessionContext` |
| `Read` (`VirtualTable`)         | memory `DataSourceExec`, `EmptyExec`, or `PlaceholderRowExec`    |
| `Filter`                        | `FilterExec`                                                     |
| `Project`                       | `ProjectionExec` (input columns, then new expressions)           |
| `Fetch`                         | `GlobalLimitExec`, with `CoalescePartitionsExec` when needed     |
| `Sort`                          | `SortExec`                                                       |
| `RelCommon.emit` / `Root.names` | `ProjectionExec`                                                 |

Producer currently encodes only Parquet `DataSourceExec` scans as `LocalFiles`.

Unsupported relations return `not_impl` with the Rel type name. That includes
joins, `Exchange`, `Aggregate`, `Set`, `Window`, `Write`, `Ddl`, `Update`,
`Reference`, `Expand`, and `Extension*`.

## Tests

- Consumer cases: `datafusion/substrait/tests/cases/consume_physical_plan.rs`
- JSON fixtures: `datafusion/substrait/tests/testdata/physical_plans/`
- Producer roundtrip: `datafusion/substrait/tests/cases/roundtrip_physical_plan.rs`

```shell
cargo test -p datafusion-substrait --test substrait_integration consume_physical_plan -- --nocapture
```

To add the remaining operators, follow
[`.ai/skills/physical-substrait-operators/SKILL.md`](../../../../.ai/skills/physical-substrait-operators/SKILL.md).
