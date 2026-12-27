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

## Reproducing the #28687 Q15 accounting comparison

The [experiment results and discussion](https://github.com/apache/datafusion/issues/28648#issuecomment-8102219454)
compare three variants on the full ClickBench partitioned dataset. `tls` is
thread-local accounting at `3a74d3c95`; `auto` is per-allocation atomics at
`820be411a`; `manual` is the manually accounted adapter from `ad3139b8d` plus
[`manual-accounting.patch`](manual-accounting.patch). All three count state
slots once. The manual patch also changes index handling and failure-path tests;
it is an experimental control, not a production change. The three variants differ
only in the adapter source and its TLS helper; the same remaining files and
`Cargo.lock` are used for all variants.

These commands create independent scratch source copies, not worktrees, and
apply [`perf-fifo.patch`](perf-fifo.patch) to **all** three runners. The patches
have zero context and must be applied with `--unidiff-zero`. Run from a clone
containing the three commits, in Bash on Linux; choose a new scratch location
with enough space for three builds and about 14 GB of input. Avoid commas in
its path because perf uses a comma to separate FIFO names.

```bash
set -euo pipefail
REPO="$(pwd -P)"
PATCHES="$REPO/benchmarks/queries/clickbench/group_memory"
SCRATCH="$HOME/datafusion-q15-28687" # choose a new absolute path
mkdir -p "$SCRATCH"
SCRATCH="$(cd "$SCRATCH" && pwd -P)"
GROUP_SOURCE=datafusion/functions-aggregate-common/src/aggregate/groups_accumulator.rs
RUNNER=benchmarks/src/bin/group_memory.rs

for variant in manual auto tls; do
  for path in "$SCRATCH/$variant" "$SCRATCH/target-$variant"; do
    test ! -e "$path" || { echo "Choose a new SCRATCH" >&2; exit 1; }
  done
done
for variant in manual auto tls; do
  mkdir "$SCRATCH/$variant"
  rev=820be411a
  if [[ "$variant" == tls ]]; then rev=3a74d3c95; fi
  git -C "$REPO" archive "$rev" | tar -x -C "$SCRATCH/$variant"
done

git -C "$REPO" show "ad3139b8d:$GROUP_SOURCE" > "$SCRATCH/manual/$GROUP_SOURCE"
(cd "$SCRATCH/manual" && git apply --unidiff-zero "$PATCHES/manual-accounting.patch")
for variant in manual auto tls; do
  (cd "$SCRATCH/$variant" && git apply --unidiff-zero "$PATCHES/perf-fifo.patch")
  printf '%s  %s\n' \
    0f6b437fd7e141eee37d744ce4b87f59e6f5e685caf0f806efadf1e7ac6a1349 \
    "$SCRATCH/$variant/$RUNNER" | sha256sum -c -
  printf '%s  %s\n' \
    63aac7023e1c7044676ee184f8a8ec43ef61911c8df2f9799299e41bff368d3b \
    "$SCRATCH/$variant/Cargo.lock" | sha256sum -c -
done
printf '%s  %s\n' \
  c126ec3c16c555846a8dcc0960eb85ce91d001c527e4ee13b8090334a039ac78 \
  "$SCRATCH/manual/$GROUP_SOURCE" \
  c55dc0a4afea34b879e6a6dfc1e47bd7d667b5358fa6024f195febdd37a6de5a \
  "$SCRATCH/auto/$GROUP_SOURCE" \
  7fae3432a0837bc9049db9b01d03163a985172c99a5b135b00d99d25c6e93dfc \
  "$SCRATCH/tls/$GROUP_SOURCE" | sha256sum -c -

for variant in manual auto tls; do
  (cd "$SCRATCH/$variant" && \
    CARGO_TARGET_DIR="$SCRATCH/target-$variant" \
      cargo build --locked --profile release-nonlto \
        -p datafusion-benchmarks --bin group_memory)
done
```

Use the same Rust toolchain and build environment for all three. The pinned
lockfile includes the Arrow patch in these revisions. The reference machine was
an Intel Core i7-12700; this recipe needs Linux `perf` with permission to read
`cpu_core` user-mode events and a perf FIFO implementation that sends the
five-byte `ack\n\0` expected by the patch. Other hardware or perf versions may
not expose the same events or protocol. Run the instrumented binary under perf
as shown below: its normal measured run waits for FIFO acknowledgements.

Download all 100 files into a dedicated directory (or set `HITS` to an existing
copy with exactly these files). This is the full workload, not the one-file
subset above:

```bash
HITS="$SCRATCH/hits"
mkdir -p "$HITS"
for i in {0..99}; do
  curl -L --fail --retry 3 -o "$HITS/hits_$i.parquet" \
    "https://datasets.clickhouse.com/hits_compatible/athena_partitioned/hits_$i.parquet"
done

# Also run these checks if using an existing directory instead of downloading.
for i in {0..99}; do test -s "$HITS/hits_$i.parquet"; done
files="$(find "$HITS" -maxdepth 1 -type f -name '*.parquet' -printf '.')"
test "${#files}" -eq 100
Q15="$SCRATCH/tls/benchmarks/queries/clickbench/extended/q15.sql"
```

The following runs six interleaved rounds, using each of the six variant
orderings once and alternating which partition count runs first. The CPU lists
match the reference machine; confirm these CPUs are available performance cores
on your machine. The runner starts with an unbounded pool, warms up once, then
sends `enable` and `disable` around planning and collection of the measured
query. It waits for each perf acknowledgement. The reported elapsed time also
includes the final disable handshake; perf counts include the small control
sequence around the query. Do not use `--verify` here.

```bash
(
  set -euo pipefail
  RESULTS="$SCRATCH/results"
  test ! -e "$RESULTS" || { echo "Choose a new results directory" >&2; exit 1; }
  mkdir "$RESULTS"
  export PERF_CTL_FIFO="$RESULTS/control.fifo"
  export PERF_ACK_FIFO="$RESULTS/ack.fifo"
  mkfifo "$PERF_CTL_FIFO" "$PERF_ACK_FIFO"
  trap 'rm -f "$PERF_CTL_FIFO" "$PERF_ACK_FIFO"' EXIT

  orders=(
    'manual auto tls' 'manual tls auto' 'auto manual tls'
    'auto tls manual' 'tls manual auto' 'tls auto manual'
  )
  for round in {0..5}; do
    if (( round % 2 == 0 )); then parts=(1 8); else parts=(8 1); fi
    read -r -a variants <<< "${orders[$round]}"
    for p in "${parts[@]}"; do
      if (( p == 1 )); then cpus=8; else cpus=0,2,4,6,8,10,12,14; fi
      for variant in "${variants[@]}"; do
        out="$RESULTS/round${round}-p${p}-${variant}"
        echo "round=$round partitions=$p variant=$variant cpus=$cpus"
        perf stat -D -1 --control="fifo:$PERF_CTL_FIFO,$PERF_ACK_FIFO" \
          -x, -o "$out.stat" \
          -e cpu_core/cycles/u -e cpu_core/instructions/u \
          -e cpu_core/mem_inst_retired.lock_loads/u -- \
          taskset -c "$cpus" "$SCRATCH/target-$variant/release-nonlto/group_memory" \
          "$HITS" "$Q15" --partitions "$p" 2>&1 | tee "$out.log"
      done
    done
  done
)
```

For each partition count, pair observations with the same round number. For
elapsed time and each counter separately, calculate
`100 * (tls / manual - 1)` and `100 * (tls / auto - 1)` in each round, then
report the median of the six paired percentages. Do not substitute a ratio of
separate medians. Check every log for successful warmup and measurement,
matching plans and results within each partition count, no spills and zero
reserved bytes after shutdown. The reference input produced 99,997,497 rows
and 17,630,976 groups. Inspect the `.stat` files for unavailable or multiplexed
counters; the reference counters had 100% running time. Elapsed time, cycles,
instructions and locked loads are whole-query measurements and depend on the
machine, cache and scheduling; they do not establish memory-limit behavior.
