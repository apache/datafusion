<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
-->

# Grouped aggregate memory POC

This standalone runner uses real ClickBench hits, but these four queries are not
the official ClickBench query set:

- [Extended Q15](../extended/q15.sql): sample covariance of resolution width
  and height per `UserID`, followed by the maximum covariance.
- [Extended Q16](../extended/q16.sql): the same calculation per `RegionID`.
- [Page covariance](page_covariance.sql): per (`CounterID`, `URLHash`) page-view
  count and sample covariance of positive connect and response-start timings for
  non-refresh hits. It keeps groups with at least 100 hits and returns the top 10.
- [Page p95](page_p95.sql): the same grouping and count with positive
  response-start timing for non-refresh hits, using exact `PERCENTILE_CONT(0.95)`.
  It also requires at least 100 hits and returns the top 10.

The page queries break ties by `CounterID` and `URLHash`; `URLHash` is a hash,
not the URL string. Q15 and Q16 are reused unchanged from the existing extended
queries. The runner registers its Parquet input as `hits` and enables
`datafusion.execution.parquet.binary_as_string`. It does not cast `EventDate`;
these four queries do not use that column.

## Data

For a reproducible subset, download the real ClickBench partition
[`hits_0.parquet`](https://datasets.clickhouse.com/hits_compatible/athena_partitioned/hits_0.parquet)
from the [ClickBench dataset](https://github.com/ClickHouse/ClickBench#data-loading):

```bash
mkdir -p benchmarks/data
curl -L --fail --retry 3 -o benchmarks/data/hits_0.parquet \
  https://datasets.clickhouse.com/hits_compatible/athena_partitioned/hits_0.parquet
```

This is one of the 100 files in the partitioned dataset, not the full dataset.
Keep the input fixed when comparing runs. A Parquet directory can be supplied
instead of a file.

## Run

Run from the repository root, using Bash. Both the target partition count and
Tokio runtime concurrency are set to `--partitions` (a current-thread runtime
for one). The target partition count is not a guarantee of how many partitions
are active in every operator. The pool is unbounded unless
`--memory-limit-bytes` is supplied; both numeric options must be positive.
`--verify` executes once without warmup or timing.
Without it, the runner executes one warmup and then one timed query.

```bash
HITS=benchmarks/data/hits_0.parquet
Q15=benchmarks/queries/clickbench/extended/q15.sql
QUERIES=(
  "$Q15"
  benchmarks/queries/clickbench/extended/q16.sql
  benchmarks/queries/clickbench/group_memory/page_covariance.sql
  benchmarks/queries/clickbench/group_memory/page_p95.sql
)

# Inspect and time each query with one and eight target partitions.
for p in 1 8; do
  for q in "${QUERIES[@]}"; do
    cargo run --release -p datafusion-benchmarks --bin group_memory -- \
      "$HITS" "$q" --partitions "$p" --verify
    cargo run --release -p datafusion-benchmarks --bin group_memory -- \
      "$HITS" "$q" --partitions "$p"
  done
done

# Q15 under 12 MiB and 4 MiB pool budgets, with one and eight partitions.
for p in 1 8; do
  for bytes in 12582912 4194304; do
    cargo run --release -p datafusion-benchmarks --bin group_memory -- \
      "$HITS" "$Q15" --partitions "$p" --memory-limit-bytes "$bytes" --verify
    cargo run --release -p datafusion-benchmarks --bin group_memory -- \
      "$HITS" "$Q15" --partitions "$p" --memory-limit-bytes "$bytes"
  done
done
```

These budgets can cause a query to spill or fail; neither outcome is assumed.
If the warmup fails, the timed execution is not started. Execution failures
print the available plan and pool diagnostics before returning an error;
planning failures may occur before a physical plan is available. If the
measured execution fails, the reported duration is time to failure, not a
completed-query measurement.

## Interpretation

Timing starts at `ctx.sql` and ends after collection into record batches. It
includes SQL and physical planning and execution, but excludes registration,
SQL-file reading, and output formatting. When the root plan has multiple output
partitions, the runner explicitly adds the `CoalescePartitionsExec` that
`collect` would otherwise add internally, so it is included in the printed
executed plan. It is one timed observation after one warmup, not a statistical
benchmark; caches, hardware, and concurrency matter.

The peak is reset before each execution and includes any bytes already reserved
at that point. `pool_reserved_after_bytes` is sampled after collection while the
plan and results are still held, including when collection fails. Separately,
`pool_reserved_after_shutdown_bytes` is sampled after `block_on` returns and the
session context, plan, and Tokio runtime have been dropped. It is printed when
`block_on` returns, whether the run succeeds or fails; it is an immediate sample,
not a subsequent check that reservations reach zero. All three values count only
reservations tracked by the DataFusion memory pool. The limit is a pool limit, **not** a
process-RSS limit, and does not include untracked allocations. DataFusion's
infallible pool reservations may exceed the configured budget. Peak RSS is not
reported.

Spill counts, rows, and bytes are reported per plan node, summed across that
node's partitions. `None` means the metric is unavailable, not zero; a node
without a metric set is explicitly marked unavailable. Do not sum across plan
nodes as though each were a separate query. Verification also prints the executed
physical plan, full per-node metrics, aggregate expression details, and the
expression's `groups_accumulator_supported` capability. That capability is not
by itself proof of the aggregate implementation actually selected. Results of
up to 100 rows are printed in full with column types and explicit nulls; larger
results are counted but not printed. The supplied queries return at most 10
rows. No performance or correctness comparison is implied by this POC.
