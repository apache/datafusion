<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
-->

# DataFusion Benchmarks

This crate contains benchmarks based on popular public data sets and
open source benchmark suites, to help with performance and scalability
testing of DataFusion.

## Other engines

The benchmarks measure changes to DataFusion itself, rather than
its performance against other engines. For competitive benchmarking,
DataFusion is included in the benchmark setups for several popular
benchmarks that compare performance with other engines. For example:

- [ClickBench] scripts are in the [ClickBench repo](https://github.com/ClickHouse/ClickBench/tree/main/datafusion)
- [H2o.ai `db-benchmark`] scripts are in [db-benchmark](https://github.com/apache/datafusion/tree/main/benchmarks/src/h2o.rs)

[clickbench]: https://github.com/ClickHouse/ClickBench/tree/main
[h2o.ai `db-benchmark`]: https://github.com/h2oai/db-benchmark

# Running the benchmarks

The easiest way to run benchmarks is the [bench.sh](bench.sh) script. It
creates or downloads the data, runs the benchmarks and compares results
between branches.

Most benchmarks are SQL suites in [sql_benchmarks](sql_benchmarks), which
`bench.sh` runs with the `benchmark_runner` binary. See
[sql_benchmarks/README.md](sql_benchmarks/README.md) for how the runner works
and how to write a suite.

`cancellation` is a Criterion benchmark. `ITERATIONS`, `MAX_TIME`,
`BENCH_SUBGROUP` and the lockstep variables have no effect on it.

## `bench.sh`

To see the usage and the list of benchmarks:

```shell
cd ./benchmarks/
./bench.sh
```

## Generating data

Create or download all datasets:

```shell
./bench.sh data
```

Create or download a specific dataset (TPC-H with SF=1):

```shell
./bench.sh data tpch

# or with a custom scale, e.g. SF=10
./bench.sh data tpch10
```

Data is placed in the `data` subdirectory. Set `DATA_DIR` to put it somewhere
else.

## Running benchmarks

Run the TPC-H benchmark (SF=1):

```shell
./bench.sh run tpch

# or with a custom scale, e.g. SF=10
./bench.sh run tpch10
```

To run a specific query, for example Q21:

```shell
./bench.sh run tpch10 21
```

Results are written to `benchmarks/results/<RESULTS_NAME>/<benchmark>.json`,
where `RESULTS_NAME` defaults to the current git branch.

`bench.sh` prints each `benchmark_runner` command before running it. Add
`--dry-run` to that command to see what it will do without running any queries.

## Environment variables

`bench.sh` reads environment variables such as `ITERATIONS`, `MAX_TIME`,
`BENCH_SUBGROUP`, `DATA_DIR` and `RESULTS_NAME`. Run `./bench.sh` without
arguments, or see the `usage` function in [bench.sh](bench.sh), for the full
list.

```shell
ITERATIONS=10 ./bench.sh run tpch
MAX_TIME=30 ./bench.sh run tpch 21
```

## Benchmark with modified configurations

### Configure with environment variables

You can set any [DataFusion option](https://datafusion.apache.org/user-guide/configs.html)
with its `DATAFUSION_*` environment variable. For example, to run TPC-H with
DataFusion configured to _not_ repartition join keys:

```shell
DATAFUSION_OPTIMIZER_REPARTITION_JOINS=false ./bench.sh run tpch
```

Or to run TPC-H with joins other than hash join:

```shell
DATAFUSION_OPTIMIZER_PREFER_HASH_JOIN=false ./bench.sh run tpch
```

You might want to set `RESULTS_NAME` to avoid overwriting previous results.
DataFusion logs the configuration it picked up from the environment at `info`
level, so run with `RUST_LOG=info` to verify that your setting was applied.

### Different features

To use the `mimalloc` or `snmalloc` allocator, pass the feature in
`CARGO_COMMAND`:

```shell
CARGO_COMMAND="cargo run --release --features mimalloc" ./bench.sh run tpch
```

## Comparing performance of main and a branch

Run the same benchmark on both branches, then compare the results:

```shell
git checkout main

# Create the data
./benchmarks/bench.sh data tpch

# Gather baseline data for the tpch benchmark
./benchmarks/bench.sh run tpch

# Switch to the branch named mybranch and gather data
git checkout mybranch
./benchmarks/bench.sh run tpch

# Compare results in the two branches
./benchmarks/bench.sh compare main mybranch
./benchmarks/bench.sh compare_detail main mybranch
```

`compare` prints one table per benchmark, like the one below.
`compare_detail` also shows the minimum, average (± stddev) and maximum time
of each query.

```text
Comparing main and mybranch
--------------------
Benchmark tpch_sf1.json
--------------------
┏━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━┓
┃ Query        ┃         main ┃     mybranch ┃        Change ┃
┡━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━┩
│ QQuery 1     │    2520.52ms │    2795.09ms │  1.11x slower │
│ QQuery 2     │     222.37ms │     216.01ms │     no change │
│ QQuery 3     │     248.41ms │     239.07ms │     no change │
│ QQuery 4     │     144.01ms │     129.28ms │ +1.11x faster │
│ ...          │          ... │          ... │           ... │
└──────────────┴──────────────┴──────────────┴───────────────┘
```

You can also compare two results files directly:

```shell
uv run ./benchmarks/compare.py benchmarks/results/main/tpch_sf1.json benchmarks/results/mybranch/tpch_sf1.json
```

The `compare_tpch.sh` and `compare_tpcds.sh` scripts do all of this for you:

```shell
./benchmarks/compare_tpch.sh main mybranch

# TPC-DS: first generate the data with ./benchmarks/bench.sh data tpcds
./benchmarks/compare_tpcds.sh main mybranch
```

## Comparing performance of main and a PR

```shell
export PR_NUMBER=19464
git fetch upstream pull/$PR_NUMBER/head:pr-$PR_NUMBER
git checkout main
git pull
./benchmarks/compare_tpcds.sh main pr-$PR_NUMBER
```

Note: if `gh` is installed, you can run `gh pr checkout $PR_NUMBER` instead of
the `git fetch` command.

## Running `benchmark_runner` directly

You can also run a suite from [sql_benchmarks](sql_benchmarks) without
`bench.sh`. Create the data first with `./bench.sh data <benchmark>`, and make
sure to build in release mode.

```shell
# List the available suites
cargo run -p datafusion-benchmarks --release --bin benchmark_runner -- --list

# Show the options of the tpch suite
cargo run -p datafusion-benchmarks --release --bin benchmark_runner -- tpch --help

# Run TPC-H Q1 three times and save the results
cargo run -p datafusion-benchmarks --release --bin benchmark_runner -- tpch --query 1 --iterations 3 -o /tmp/tpch.json
```

See [sql_benchmarks/README.md](sql_benchmarks/README.md) for the runner
options, the suite format and how to add a suite.

## Compile profile benchmark

Generate the data required for the compile profile helper (TPC-H SF=1):

```shell
./bench.sh data compile_profile
```

Run the benchmark across all default Cargo profiles (`dev`, `release`, `ci`, `ci-optimized`, `release-nonlto`, `profiling`):

```shell
./bench.sh run compile_profile
```

Limit the run to one profile or a subset of profiles:

```shell
./bench.sh run compile_profile dev
./bench.sh run compile_profile dev release
```

You can also run the helper directly to customize arguments further:

```shell
./benchmarks/compile_profile.py --profiles dev release --data /path/to/tpch_sf1
```

# Profiling Memory Stats for each benchmark query

The `mem_profile` program wraps benchmark execution to measure memory usage statistics, such as peak RSS. It runs each benchmark query in a separate subprocess, capturing the child process’s stdout to print structured output.

Subcommands supported by mem_profile are the subset of those in `dfbench`.
Currently supported benchmarks include: Clickbench, H2o, Imdb, SortTpch, Tpch, TPCDS

Before running benchmarks, `mem_profile` automatically compiles the benchmark binary (`dfbench`) using `cargo build`. Note that the build profile used for `dfbench` is not tied to the profile used for running `mem_profile` itself. We can explicitly specify the desired build profile using the `--bench-profile` option (e.g. release-nonlto). By prebuilding the binary and running each query in a separate process, we can ensure accurate memory statistics.

Currently, `mem_profile` only supports `mimalloc` as the memory allocator, since it relies on `mimalloc`'s API to collect memory statistics.

Because it runs the compiled binary directly from the target directory, make sure your working directory is the top-level datafusion/ directory, where the target/ is also located.

The benchmark subcommand (e.g., `tpch`) and all following arguments are passed directly to `dfbench`. Be sure to specify `--bench-profile` before the benchmark subcommand.

Example:

```shell
datafusion$ cargo run --profile release-nonlto --bin mem_profile -- --bench-profile release-nonlto tpch --path benchmarks/data/tpch_sf1 --partitions 4 --format parquet
```

Example Output:

```
Query     Time (ms)     Peak RSS  Peak Commit  Major Page Faults
----------------------------------------------------------------
1            503.42     283.4 MB       3.0 GB                  0
2            431.09     240.7 MB       3.0 GB                  0
3            594.28     350.1 MB       3.0 GB                  0
4            468.90     462.4 MB       3.0 GB                  0
5            653.58     385.4 MB       3.0 GB                  0
6            296.79     247.3 MB       2.0 GB                  0
7            662.32     652.4 MB       3.0 GB                  0
8            702.48     396.0 MB       3.0 GB                  0
9            774.21     611.5 MB       3.0 GB                  0
10           733.62     397.9 MB       3.0 GB                  0
11           271.71     209.6 MB       3.0 GB                  0
12           512.60     212.5 MB       2.0 GB                  0
13           507.83     381.5 MB       2.0 GB                  0
14           420.89     313.5 MB       3.0 GB                  0
15           539.97     288.0 MB       2.0 GB                  0
16           370.91     229.8 MB       3.0 GB                  0
17           758.33     467.0 MB       2.0 GB                  0
18          1112.32     638.9 MB       3.0 GB                  0
19           712.72     280.9 MB       2.0 GB                  0
20           620.64     402.9 MB       2.9 GB                  0
21           971.63     388.9 MB       2.9 GB                  0
22           404.50     164.8 MB       2.0 GB                  0
```

## Reported Metrics

When running benchmarks, `mem_profile` collects several memory-related statistics using the mimalloc API:

- Peak RSS (Resident Set Size):
  The maximum amount of physical memory used by the process.
  This is a process-level metric collected via OS-specific mechanisms and is not mimalloc-specific.

- Peak Commit:
  The peak amount of memory committed by the allocator (i.e., total virtual memory reserved).
  This is mimalloc-specific. It gives a more allocator-aware view of memory usage than RSS.

- Major Page Faults:
  The number of major page faults triggered during execution.
  This metric is obtained from the operating system and is not mimalloc-specific.

# Writing a new benchmark

New benchmarks should be SQL suites under [sql_benchmarks](sql_benchmarks),
which do not need any Rust code. See
[Adding a new benchmark suite](sql_benchmarks/README.md#adding-a-new-benchmark-suite)
for how to write one.

To run the suite from [bench.sh](bench.sh):

1. If the suite needs data, define a function named `data_<name>` that creates
   or downloads it. Call that function in the `data` command case and in the
   `data all` case.
2. Define a function named `run_<name>` that calls `run_benchmark_runner` with
   the results name, the suite name and any suite options (for example
   `run_benchmark_runner nlj nlj`). Call that function in the `run` command
   case and in the `run all` case.
3. Add documentation for your benchmark to the `usage` function and to this
   file.

# Benchmarks

The sections below describe each benchmark. Run `./bench.sh` to see the name to pass to `bench.sh` for each one.

## ClickBench

The ClickBench[1] benchmarks are widely cited in the industry and
focus on grouping / aggregation / filtering. This runner uses the
scripts and queries from [2].

The runner applies two ClickBench-specific setup steps automatically:

- ClickBench stores `EventDate` as `UInt16` days since `1970-01-01`.
  The runner registers the parquet data as `hits_raw`, then creates a
  `hits` view that casts `EventDate` through `INTEGER` to `DATE` for the
  benchmark queries.
- The source partitioned ClickBench dataset stores string columns without
  the `string` Parquet logical type annotation. For partitioned runs, the
  runner enables the parquet `binary_as_string` option so those columns
  are read as strings.

If you set up ClickBench manually through SQL, register the single-file
dataset as follows:

```sql
CREATE EXTERNAL TABLE hits_raw
STORED AS PARQUET
LOCATION 'benchmarks/data/hits.parquet';
```

For the partitioned dataset, register the directory and enable
`binary_as_string`:

```sql
CREATE EXTERNAL TABLE hits_raw
STORED AS PARQUET
LOCATION 'benchmarks/data/hits_partitioned'
OPTIONS ('binary_as_string' 'true');
```

After registering either dataset as `hits_raw`, create the `hits` view with
the required `EventDate` conversion:

```sql
CREATE VIEW hits AS
SELECT * EXCEPT ("EventDate"),
       CAST(CAST("EventDate" AS INTEGER) AS DATE) AS "EventDate"
FROM hits_raw;
```

From the repository root, download data and run the default ClickBench
queries against the single parquet file:

```shell
./benchmarks/bench.sh data clickbench_1
./benchmarks/bench.sh run clickbench_1
```

Or run against the partitioned dataset:

```shell
./benchmarks/bench.sh data clickbench_partitioned
./benchmarks/bench.sh run clickbench_partitioned
```

[1]: https://github.com/ClickHouse/ClickBench
[2]: https://github.com/ClickHouse/ClickBench/tree/main/datafusion

## Sort TPCH

Test performance of end-to-end sort SQL queries. (This benchmark tests how sorting is executed across multiple CPU cores by benchmarking sorting the whole relational table.)

Sort integration benchmark runs whole table sort queries on TPCH `lineitem` table, with different characteristics. For example, different number of sort keys, different sort key cardinality, different number of payload columns, etc.

The `--sorted` flag does not sort or rewrite the input files. It declares that the `lineitem` Parquet input is already sorted ascending by its first column (`l_orderkey`). DataFusion can then leverage that ordering during query execution.

To generate the expected TPC-H SF=1 Parquet input for this benchmark, run:

```bash
./bench.sh data tpch
```

For the `lineitem` table used by `sort-tpch`, this uses `tpcgen-cli` to generate Parquet data that is already ordered by `l_orderkey`. If you use a different input directory, only pass `--sorted` when the `lineitem` files already have that ordering.

Additionally, an optional `--limit` flag is available for the sort benchmark. When specified, this flag appends a `LIMIT n` clause to the SQL query, effectively converting the query into a TopK query. Combining the `--sorted` and `--limit` options enables benchmarking of TopK queries on pre-sorted inputs.

See [`sort_tpch.rs`](src/sort_tpch.rs) for more details.

### Sort TPCH Benchmark Example Runs

1. Run all queries with the default settings:

```bash
cargo run --release --bin benchmark_runner -- sort_tpch --scale-factor 1 -o '/tmp/sort_tpch.json'
```

2. Run a specific query:

```bash
cargo run --release --bin benchmark_runner -- sort_tpch --scale-factor 1 --query 2 -o '/tmp/sort_tpch.json'
```

3. Run all queries as TopK queries on already sorted data:

```bash
cargo run --release --bin benchmark_runner -- sort_tpch --scale-factor 1 --sorted true --limit true -o '/tmp/sort_tpch.json'
```

4. Run all queries with the `bench.sh` script:

```bash
./bench.sh run sort_tpch

# or with a custom scale, e.g. SF=10
./bench.sh run sort_tpch10
```

### TopK TPCH

In addition, topk_tpch is available from the bench.sh script:

```bash
./bench.sh run topk_tpch
```

To benchmark TopK queries on TPC-H `lineitem` input ordered by `l_orderkey`, use:

```bash
./bench.sh run topk_sorted_tpch
```

This runs the `sort_tpch` suite with `--sorted true --limit true`, using `--sorted` to declare the existing `l_orderkey` ordering.

## IMDB

Run Join Order Benchmark (JOB) on IMDB dataset.

The Internet Movie Database (IMDB) dataset contains real-world movie data. Unlike synthetic datasets like TPCH, which assume uniform data distribution and uncorrelated columns, the IMDB dataset includes skewed data and correlated columns (which are common for real dataset), making it more suitable for testing query optimizers, particularly for cardinality estimation.

This benchmark is derived from [Join Order Benchmark](https://github.com/gregrahn/join-order-benchmark).

See paper [How Good Are Query Optimizers, Really](http://www.vldb.org/pvldb/vol9/p204-leis.pdf) for more details.

## TPCH

Run the tpch benchmark.

This benchmarks is derived from the [TPC-H][1] version
[2.17.1]. The data and answers are generated using `tpch-gen` from
[2].

[1]: http://www.tpc.org/tpch/
[2]: https://github.com/databricks/tpch-dbgen.git,
[2.17.1]: https://www.tpc.org/tpc_documents_current_versions/pdf/tpc-h_v2.17.1.pdf

## Wide-schema benchmark

`wide_schema` measures the per-file metadata overhead of a wide schema
in selective parquet scans — the regime where most of the work is
loading footers / column-chunk metadata rather than reading row data,
and that cost scales linearly with the number of column chunks in the
dataset rather than with the number of columns the query references.

The suite has two subgroups, selected via `BENCH_SUBGROUP`:

- **`wide`** — runs against a 1024-col synthetic dataset. This is the
  actual workload.
- **`narrow`** — runs the same SQL against an 8-col version of the same
  dataset (same row count, file count, per-file row-group shape).
  This subgroup exists **only as a baseline for the wide subgroup** —
  reading its numbers in isolation tells you very little. The
  per-query wide-vs-narrow ratio is what isolates the schema-width
  cost.

All queries reference only base columns (no suffix-renamed copies),
so each one runs on both subgroups and produces a directly comparable
wide-vs-narrow pair.

The data preparation step (`gen_wide_data`) synthesizes a generic
8-column base schema (`id`, `value`, `count`, `ts`, `category`,
`flag`, `status`, `text`) with deterministic data, then replicates it
128× via suffix renaming (`_2`, `_3`, …) for 1024 columns total —
written across 256 files at 50 k rows per file with one row group per
file and ZSTD(1) compression. Copies 2..128 are zero-filled arrays so
the schema is wide (every column still has its own footer / page
index / column-chunk metadata) but the on-disk size stays around
225 MB. The narrow dataset is written the same way without the suffix
copies. The only variable between wide and narrow is schema width.

```shell
./benchmarks/bench.sh data wide_schema    # synthesizes wide (1024 cols × 256 files) + narrow (8 cols × 256 files), ~60 s, ~335 MB
./benchmarks/bench.sh run  wide_schema    # runs both 'wide' and 'narrow' subgroups; compare the per-query times for the slowdown ratio
```

The queries are deliberately small-projection (touch ≤ 4 columns) so
the wide-schema overhead is the dominant signal. Coverage:

- `Q01` — filter + project + `ORDER BY` + `LIMIT` (TopK shortcut)
- `Q02` — project 1 column with a tight filter and `LIMIT 1`
- `Q03` — tight filter + small projection, no sort
- `Q04` — two low-cardinality string filters + a non-stat-prunable
  modulo predicate for tight selectivity, project two columns, no
  `LIMIT` or `ORDER BY`

For cold-start measurements that include planner setup (the regime
where this overhead is most visible), invoke `datafusion-cli`
directly against `data/wide_schema/{wide,narrow}/`.

## TPCDS

Run the tpcds benchmark.

Generate the SF1 parquet data with [`tpcgen-cli`](https://github.com/datafusion-contrib/tpcgen-rs)
(install it with `cargo install tpcgen-cli --version ^4 --locked`):

```shell
./benchmarks/bench.sh data tpcds

# or with a custom scale, e.g. SF=10
./benchmarks/bench.sh data tpcds10
```

Then run the benchmark with the following command (SF=1):

```shell
./benchmarks/bench.sh run tpcds
```

Alternatively benchmark the specific query (Q30, SF=1):

```shell
./benchmarks/bench.sh run tpcds 30
```

More help

```shell
cargo run --release --bin benchmark_runner -- tpcds --help
```

## External Aggregation

Run the benchmark for aggregations with limited memory.

When the memory limit is exceeded, the aggregation intermediate results will be spilled to disk, and finally read back with sort-merge.

External aggregation benchmarks run `DISTINCT` aggregation queries under several memory limits. The queries are in the [`external_aggr` SQL suite](sql_benchmarks/external_aggr).

This benchmark is inspired by [DuckDB's external aggregation paper](https://hannes.muehleisen.org/publications/icde2024-out-of-core-kuiper-boncz-muehleisen.pdf), specifically Section VI.

### External Aggregation Example Runs

```bash
# Under 'benchmarks/' directory
cargo run --release --bin benchmark_runner -- external_aggr
# All queries under the greedy pool with a 64M limit
EXTERNAL_AGGR_LIMIT=64M cargo run --release --bin benchmark_runner -- external_aggr --pool greedy
# With bench.sh
./bench.sh run external_aggr
```

## h2o.ai benchmarks

The h2o.ai benchmarks are a set of performance tests for groupby and join operations. Beyond the standard h2o benchmark, there is also an extended benchmark for window functions. These benchmarks use synthetic data with configurable sizes (small: 1e7 rows, medium: 1e8 rows, big: 1e9 rows) to evaluate DataFusion's performance across different data scales.

Reference:

- [H2O AI Benchmark](https://duckdb.org/2023/04/14/h2oai.html)
- [Extended window benchmark](https://duckdb.org/2024/06/26/benchmarks-over-time.html#window-functions-benchmark)

### h2o benchmarks for groupby

#### Generate data for h2o benchmarks

There are three options for generating data for h2o benchmarks: `small`, `medium`, and `big`. The data is generated in the `data` directory.

1. Generate small data (1e7 rows)

```bash
./bench.sh data h2o_small
```

2. Generate medium data (1e8 rows)

```bash
./bench.sh data h2o_medium
```

3. Generate large data (1e9 rows)

```bash
./bench.sh data h2o_big
```

#### Run h2o benchmarks

There are three options for running h2o benchmarks: `small`, `medium`, and `big`.

1. Run small data benchmark

```bash
./bench.sh run h2o_small
```

2. Run medium data benchmark

```bash
./bench.sh run h2o_medium
```

3. Run large data benchmark

```bash
./bench.sh run h2o_big
```

4. Run a specific query

For example, to run query 1 with the small data generated above:

```bash
cargo run --release --bin benchmark_runner -- h2o --subgroup groupby --size small --format csv --query 1
```

### h2o benchmarks for join

There are three options for generating data for h2o benchmarks: `small`, `medium`, and `big`. The data is generated in the `data` directory.

Here is a example to generate `small` dataset and run the benchmark. To run other
dataset size configuration, change the command similar to the previous example.

```bash
# Generate small data (4 table files, the largest is 1e7 rows)
./bench.sh data h2o_small_join

# Run the benchmark
./bench.sh run h2o_small_join
```

To run a specific query, select the `join` subgroup. The suite reads the 4 join table files from `data/h2o`.

For example, to run query 1 with the small data generated above:

```bash
cargo run --release --bin benchmark_runner -- h2o --subgroup join --size small --format csv --query 1
```

### Extended h2o benchmarks for window

This benchmark extends the h2o benchmark suite to evaluate window function performance. H2o window benchmark uses the same dataset as the h2o join benchmark. There are three options for generating data for h2o benchmarks: `small`, `medium`, and `big`.

Here is a example to generate `small` dataset and run the benchmark. To run other
dataset size configuration, change the command similar to the previous example.

```bash
# Generate small data
./bench.sh data h2o_small_window

# Run the benchmark
./bench.sh run h2o_small_window
```

To run a specific query, select the `window` subgroup. It reads the same 4 table files as the h2o join benchmark.

For example, to run query 1 with the small data generated above:

```bash
cargo run --release --bin benchmark_runner -- h2o --subgroup window --size small --format csv --query 1
```

# Micro-Benchmarks

## ASOF Join

This benchmark exercises ASOF joins across relative input sizes, available
input ordering, equality-group cardinality and skew, match direction, and
payload width. One keyed workload reads pre-sorted Parquet inputs from
`benchmarks/data/asof_join` with declared ordering so it measures the join
without including an input sort.

### Example Run

```bash
./bench.sh data asof_join
./bench.sh run asof_join
```

### Lateral ASOF joins

Each request asks for the latest observation at or before its timestamp
whose value falls within the request's bounds. The `lateral` subgroup sets
`datafusion.optimizer.enable_top_down_decorrelation = true` for each case.
It builds 65,536 requests and 16,384 observations in memory before timing.
Run it from `benchmarks/` without generating Parquet files.

```bash
cargo run --release --bin benchmark_runner -- asof_join --subgroup lateral --result-mode validate
```

- **Q12** uses one upper bound per key across 256 keys.
- **Q13** pairs each key with all 256 upper bounds. Restricting candidates
  to observed key and bound pairs cannot eliminate any pairs here.
- **Q14** uses the same bounds as Q12 without an equality key.
- **Q15** repeats each request twice and accepts values in `[k - 8, k)`
  within key `k`.
- **Q16** skews Q12's requests toward key 11. It gets 57,376 requests
  while each of the other 255 keys gets 32.
- **Q17** uses 256 intervals per key. Each spans 85 integers.
- **Q18** repeats one interval per key that accepts every observation.
- **Q19** changes the interval from `[0, 256)` to `[-128, 128)` for
  requests after time 16,184.

Validation checks the request count, match count, and sums of the matched
timestamps and values. To see how many rows enter the join, add `--debug`
and read `output_rows` on the second child of `AsOfJoinExec` in the physical
plan with metrics. The runner rounds large counts. The suite checks for
`AsOfJoinExec` and `bound` in each physical plan. All eight queries search
16,384 observations. Pairing observations with distinct eligible limits
would send 2,088,960 rows into Q13. For the two-sided intervals it would
send 503 rows into Q15 and 1,158,720 into Q17.

The planner cannot tell those distributions apart from the input counts.
For intervals on one reading, each partition keeps a winner for its
current key. An interval change can require another scan of the buffered
observations that satisfy the time condition. If the estimated savings
from indexed lookups would pay for sorting those rows, the partition
builds an index. Newly eligible readings can win immediately. They
enter the index only when repeated scans would pay for the extra
entries. Check `candidate_mem_used` and `interval_sort_mem_used` on
`AsOfJoinExec`. Q15 and Q18 repeat one interval. Q19 changes it once
late in the scan. Q17 changes it often enough to build the index.
The direct plan keeps the complete right input, even when few
observations qualify.

## Nested Loop Join

This benchmark focuses on the performance of queries with nested loop joins, minimizing other overheads such as scanning data sources or evaluating predicates.

Different queries are included to test nested loop joins under various workloads.

### Example Run

```bash
# No need to generate data: this benchmark uses table function `range()` as the data source

./bench.sh run nlj
```

## Hash Join

This benchmark focuses on the performance of queries with hash joins, minimizing other overheads such as scanning data sources or evaluating predicates.

Several queries are included to test hash joins under various workloads.

### Example Run

```bash
# No need to generate data: this benchmark uses table function `range()` as the data source

./bench.sh run hj
```

## Null-Aware Join

This benchmark focuses on `NOT IN` subqueries, which plan as null-aware joins: an
outer row that finds no match is TRUE only if neither side has a NULL in scope,
and UNKNOWN otherwise.

Deciding which outer rows are UNKNOWN is cheap when the `NOT IN` is uncorrelated
(Q01-Q03) and is linear in the table sizes. When the subquery is correlated, the
correlation predicate stays behind as a join filter, and the join has to evaluate
that filter per candidate (build row x probe row) pair to decide which rows the
NULLs actually reach. A non-equality correlation leaves no equality key to narrow
those pairs, so Q04-Q07 measure how that cost grows with the NULL fraction, while
Q08 adds an equality correlation that turns the candidate pairs into a hash
lookup.

Both table sizes are knobs: `NAJ_ROWS` (default `10000`) sizes the correlated
queries, whose cost grows with its square, and `NAJ_LARGE_ROWS` (default
`1000000`) sizes the uncorrelated ones.

### Example Run

```bash
# No need to generate data: this benchmark uses table function `range()` as the data source

./bench.sh run null_aware_join

# Or, with more rows for the correlated queries (~4x the per-pair filter work)
NAJ_ROWS=20000 ./bench.sh run null_aware_join

# Or, directly with the benchmark runner
cargo run --release --bin benchmark_runner -- null_aware_join -r 20000
```

## Sort Merge Join

This benchmark focuses on the performance of queries with sort merge joins, minimizing other overheads such as scanning data sources or evaluating predicates.

Several queries are included to test sort merge joins under various workloads.

### Example Run

```bash
# No need to generate data: this benchmark uses table function `range()` as the data source

./bench.sh run smj
```

## Projection Subquery

This benchmark measures `IN`, `NOT IN` and `EXISTS` subqueries that sit in the `SELECT` list instead of a filter
(see <https://github.com/apache/datafusion/issues/25341>).

A projected `IN` must return `NULL`, and not `false`, when there is no match and the inner side holds a `NULL`.
The decorrelation therefore turns one projected `IN` into more than one mark join.
If a mark join has no hashable join predicate, it runs as a nested-loop join, and the cost grows with the outer row count times the inner row count.

Every query projects the boolean subquery result and aggregates it, so the measured cost is the plan and not the size of the output.
Query `q07` correlates on `<` instead of `=`, so it stays on the nested-loop path.
It is the control: its time must not change when the hashable shapes get faster.

The two tables are built inline by the suite's load SQL, so there is no data step.
Set `PSQ_ROWS` to change the row count in each table.
The default is 30,000, which keeps the nested-loop plans at a few hundred milliseconds.
The checked-in result files hold the counts for that default, so `--result-mode validate` needs it.

### Example Run

```bash
# No need to generate data: the suite's load SQL builds the two tables inline

./bench.sh run projection_subquery
```
## Cancellation

Test performance of cancelling queries.

Queries in DataFusion should stop executing "quickly" after they are
cancelled (the output stream is dropped).

The queries are executed on a synthetic dataset generated during
the benchmark execution that is an anonymized version of a
real-world data set.

The query is an anonymized version of a real-world query, and the
test starts the query then cancels it and reports how long it takes
for the runtime to fully exit.

Example output:

```
Using 7 files found on disk
Starting to load data into in-memory object store
Done loading data into in-memory object store
in main, sleeping
Starting spawned
Creating logical plan...
Creating physical plan...
Executing physical plan...
Getting results...
cancelling thread
done dropping runtime in 83.531417ms
```

## Sorted Data Benchmarks

### Data Sorted ClickBench

Benchmark for queries on pre-sorted data to test sort order optimization.
This benchmark uses a subset of the ClickBench dataset (hits.parquet, ~14GB) that has been pre-sorted by the EventTime column. The queries are designed to test DataFusion's performance when the data is already sorted as is common in timeseries workloads.

The benchmark includes queries that:
- Scan pre-sorted data with ORDER BY clauses that match the sort order
- Test reverse scans on sorted data
- Verify the performance result

#### Generating Sorted Data

The sorted dataset is automatically generated from the ClickBench partitioned dataset. You can configure the memory used during the sorting process with the `DATAFUSION_MEMORY_GB` environment variable. The default memory limit is 12GB.
```bash
./bench.sh data clickbench_sorted
```

To create the sorted dataset, for example with 16GB of memory, run:

```bash
DATAFUSION_MEMORY_GB=16 ./bench.sh data clickbench_sorted
```

This command will:
1. Download the ClickBench partitioned dataset if not present
2. Sort hits.parquet by EventTime in ascending order
3. Save the sorted file as hits_sorted.parquet

#### Running the Benchmark

```bash
./bench.sh run clickbench_sorted
```

This runs queries against the pre-sorted dataset with the `--sorted-by EventTime` flag, which informs DataFusion that the data is pre-sorted, allowing it to optimize away redundant sort operations.

## Sort Pushdown

Benchmarks for sort pushdown optimizations on TPC-H lineitem data (SF=1).
Each variant is a subgroup of the [`sort_pushdown` SQL suite](sql_benchmarks/sort_pushdown/README.md),
which `bench.sh` runs with `benchmark_runner`.

### Variants

| Benchmark | Description |
|-----------|-------------|
| `sort_pushdown` | Baseline — no `WITH ORDER`, tests standard sort behavior |
| `sort_pushdown_sorted` | With `WITH ORDER` — tests sort elimination on sorted files |
| `sort_pushdown_inexact` | Inexact path (`WITH ORDER`, DESC queries) — multi-file with scrambled RGs, tests reverse scan + RG reorder |
| `sort_pushdown_inexact_unsorted` | No `WITH ORDER` — same data, tests Unsupported path + RG reorder |
| `sort_pushdown_inexact_overlap` | Multi-file scrambled RGs — streaming data scenario |

### Queries

**sort_pushdown / sort_pushdown_sorted** (q1-q8):
- q1-q4: ASC queries (sort elimination with `WITH ORDER`)
- q5-q8: DESC LIMIT queries (reverse scan + TopK optimization with `WITH ORDER`)

**sort_pushdown_inexact** (q1-q5): DESC LIMIT queries on scrambled data
- q5: selective `WHERE` (30 narrow `l_orderkey` ranges) that the page index turns into a row selection, plus TopK

### Data Generation

The inexact/overlap data requires pyarrow (`pip install pyarrow`) to generate
multi-file parquet with scrambled row group order. DataFusion's COPY cannot produce
narrow-range RGs in scrambled order because the parquet writer merges rows from
adjacent chunks at RG boundaries.

The inexact data has the page index and several data pages per RG.

### Running

```bash
# Generate data and run all sort pushdown benchmarks
./bench.sh data sort_pushdown
./bench.sh data sort_pushdown_inexact
./bench.sh run sort_pushdown
./bench.sh run sort_pushdown_sorted
./bench.sh run sort_pushdown_inexact
./bench.sh run sort_pushdown_inexact_overlap
```
