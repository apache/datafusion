---
name: physical-substrait-operators
description: Add remaining DataFusion physical-plan Substrait consumer operators. Use when implementing HashJoin, MergeJoin, NestedLoopJoin, Join, Cross, Exchange, Aggregate, Set, or Window in datafusion/substrait/src/physical_plan, or when asked to complete physical Substrait operator support.
---

# Physical Substrait operator support

Use this skill when extending `datafusion/substrait/src/physical_plan/consumer`
so DataFusion can execute more Substrait relations as `ExecutionPlan`s.

Read [`datafusion/substrait/src/physical_plan/README.md`](../../../datafusion/substrait/src/physical_plan/README.md)
first. P0 already maps Read / Filter / Project / Fetch / Sort / emit / Root.

## Hard rules

1. Map each Rel directly to an `ExecutionPlan`. Do not call
   `logical_plan::consumer::from_substrait_rel`, `from_substrait_plan`,
   `SessionState::create_physical_plan`, or `DefaultPhysicalPlanner`.
2. Reuse the logical **expression** consumer only:
   logical `DefaultSubstraitConsumer::consume_expression` → `Expr` →
   `SessionState::create_physical_expr`. Default physical
   `SubstraitConsumer::consume_expression` already does this.
3. Keep the physical LocalFiles path: open Parquet by URI/path. Do not switch it
   to the logical consumer's "filename as table name" lookup.
4. Do not expand `physical_plan::producer` unless the task explicitly asks for
   producer or roundtrip coverage.
5. Unsupported Rel types stay `not_impl` with the Rel type name. Do not fall
   back to logical planning.
6. Search DataFusion and this crate for existing helpers before adding new ones.
   Logical join type mapping, `from_substrait_sorts`, `from_substrait_agg_func`,
   and `from_window_function` are the first places to look.

## Delivery order

Implement one phase at a time. Each delivered Rel must already be a pure
physical mapping.

| Phase | Rels                                                                   | Target files                                                                                |
| ----- | ---------------------------------------------------------------------- | ------------------------------------------------------------------------------------------- |
| P1    | `HashJoin`, `MergeJoin`, `NestedLoopJoin`, `Join`, `Cross`, `Exchange` | `consumer/rel/join_rel.rs`, `consumer/rel/hash_join_rel.rs`, `consumer/rel/exchange_rel.rs` |
| P2    | `Aggregate`, `Set`, `Window`                                           | `consumer/rel/aggregate_rel.rs`, `consumer/rel/set_rel.rs`, `consumer/rel/window_rel.rs`    |

Leave these unimplemented: `Write`, `Ddl`, `Update`, `Reference`, `Expand`,
`ExtensionLeaf`, `ExtensionSingle`, `ExtensionMulti`.

## How to add one operator

1. Add a `from_*_rel` function in the family file. Recurse with
   `consumer.consume_input` / left and right inputs first so custom
   [`SubstraitConsumer`] overrides still apply.
2. Build `DFSchema` from the child `ExecutionPlan` schema. Join conditions use
   the concatenated left-then-right schema.
3. Decode expressions through `consumer.consume_expression`.
4. Construct the DataFusion physical operator listed below.
5. Add a default `consume_*` method on `SubstraitConsumer` that calls the new
   handler, and dispatch the `RelType` in `from_substrait_rel_with_consumer`
   in `consumer/rel/mod.rs`. `apply_emit_kind` already runs after dispatch.
6. Add JSON fixtures under `datafusion/substrait/tests/testdata/physical_plans/`
   and tests in `datafusion/substrait/tests/cases/`. Register new case modules in
   `tests/cases/mod.rs` behind `#[cfg(feature = "physical")]` when needed.
7. Assert both `collect` results and the target operator name in
   `displayable(plan)`. Do not require EXPLAIN text to match the SQL planner.

## Operator mapping

### P1 joins and exchange

**HashJoinRel → `HashJoinExec`**

- Prefer `keys`. If `keys` is empty, fall back to `left_keys` / `right_keys` as EQ.
- Empty keys are an error. Do not rewrite a keyless hash join as NestedLoop.
- EQ or missing comparison → `NullEquality::NullEqualsNothing`.
- `IS_NOT_DISTINCT_FROM` → `NullEquality::NullEqualsNull`.
- Mixed EQ and `IS_NOT_DISTINCT_FROM`, `MIGHT_EQUAL`, and custom comparison
  functions: `not_impl` unless an existing logical join helper already covers
  the same case.
- `PartitionMode::Auto`, `projection: None`, `null_aware: false`.
- `build_input = Left`: swap inputs, invert the join type, then project back to
  the original column order.
- Apply `post_join_filter` as a `FilterExec` after the join. Resolve field
  references against that join type's output schema.

**MergeJoinRel → `SortMergeJoinExec`**

- Insert `SortExec` on each side unless that child already satisfies the join
  key order. Default sort options: ASC NULLS LAST.

**NestedLoopJoinRel → `NestedLoopJoinExec`**

- Missing `expression` means true.
- Parse the expression on the join schema and build a `JoinFilter`.

**JoinRel**

Physical plans may still contain logical `JoinRel`. Use a fixed rule:

1. Extract equality keys from the join expression.
2. Equality keys → `HashJoinExec`.
3. No equality keys → `NestedLoopJoinExec`.
4. `post_join_filter` → `FilterExec` after the join.

Reuse the logical consumer's join-type table. Do not ask the query planner to
choose the algorithm.

**CrossRel → `CrossJoinExec`**

**ExchangeRel → `RepartitionExec`**

| ExchangeKind                           | Partitioning      |
| -------------------------------------- | ----------------- |
| ScatterByFields                        | `Hash`            |
| RoundRobin                             | `RoundRobinBatch` |
| Broadcast / SingleTarget / MultiTarget | `not_impl` in P1  |

`partition_count = 0` uses `SessionConfig` target partitions.

### P2 analytic operators

**AggregateRel → `AggregateExec`**

- Mode is `AggregateMode::Single`. Do not split Partial/Final or insert a
  group-key repartition.
- Lower grouping and measures with `LoweredAggregateBuilder`.
- No grouping and only measures is a global aggregate.
- Substrait grouping-set output order is `groups, measures, grouping_id`.
  DataFusion emits `groups, grouping_id, measures`; add a `ProjectionExec` to
  restore Substrait order.

**SetRel**

Consume every input physically, then combine:

| SetOp                                      | Plan                                                                                         |
| ------------------------------------------ | -------------------------------------------------------------------------------------------- |
| UnionAll                                   | `UnionExec`                                                                                  |
| UnionDistinct                              | `UnionExec` then all-column `AggregateExec(Single)` with no measures                         |
| IntersectionMultisetAll                    | left-fold `HashJoinExec(Inner)` on all columns, `NullEqualsNull`                             |
| IntersectionMultiset / IntersectionPrimary | Distinct, then the multiset-all join. Primary: UnionAll the right inputs first               |
| MinusPrimaryAll                            | `HashJoinExec(LeftAnti)` on all columns, `NullEqualsNull`. UnionAll extra right inputs first |
| MinusPrimary                               | Distinct the left input, then LeftAnti                                                       |

NULL compares equal in set operations. Reject mismatched input column counts.

**Window → `WindowAggExec` / `BoundedWindowAggExec`**

- Parse with `from_window_function`, then `create_window_expr`.
- Use `BoundedWindowAggExec` when every window expr `uses_bounded_memory()`.
- Insert `SortExec` when the input does not already satisfy partition/order.
- Default `can_repartition` to `false`.
- Direct output is input columns plus window columns.

## Tests

Prefer constructed Substrait JSON. The current producer cannot emit Filter or
Join physical plans.

Minimum cases for each new operator:

- One positive plan that executes and contains the target operator name.
- One negative plan for a missing input, missing key, or unsupported subtype.
- One mixed pipeline that places the new operator between existing P0 nodes.

Keep existing parquet roundtrip tests passing:

```shell
cargo test -p datafusion-substrait --test substrait_integration consume_physical_plan -- --nocapture
cargo test -p datafusion-substrait --test substrait_integration roundtrip_physical_plan -- --nocapture
```

## Checklist

- [ ] Rel is dispatched and mapped to the operator in this skill
- [ ] No logical-plan fallback and no `create_physical_plan`
- [ ] emit / Root names still apply
- [ ] Tests assert results and operator names
- [ ] README coverage table is updated
- [ ] `cargo fmt --all` and crate tests pass
