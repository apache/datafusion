<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
-->

# Wide struct projection

Read two fields from a struct stored in Parquet files. This reproduces the
high-level workload in [#28455](https://github.com/apache/datafusion/issues/28455)
using SQL, without calling the schema adapter directly.

| Case              | Logical fields | File schemas              | Expected matched, present, total |
| ----------------- | -------------: | ------------------------- | -------------------------------- |
| `narrow_evolving` |             16 | Alternating subsets       | 304, 152, 4912                   |
| `wide_evolving`   |           4096 | Alternating subsets       | 304, 152, 4912                   |
| `wide_matching`   |           4096 | Every field in every file | 304, 304, 9824                   |

Every case has 16 files with 64 rows each. `key_0000` exists in every file.
Evolving files alternate even and odd remaining field numbers, so `key_0001`
exists in half the files. Every eighth row has null values in every struct field;
the struct itself is non-null. Other rows have
`key_0000 = 'v' || (row % 3)` and `key_N = row + N`, stored as strings.
Each file contributes 19 matching rows, whose `row + 1` values sum to 614.
The expected results follow from those counts, independently of DataFusion.

The query filters on `key_0000`, counts present `key_0001` values and sums them
after casting to integers. Missing fields become null through schema adaptation.
The matching case is a control for the schema-equality path; it stores roughly
twice as many physical fields per file as the wide evolving case. Compare
engine versions within a case, rather than treating differences between cases
as the cost of adaptation alone.

## Generate and run

From the repository root:

```shell
./benchmarks/bench.sh data wide_struct
ITERATIONS=10 ./benchmarks/bench.sh run wide_struct
```

Generation uses Python 3's standard library to write setup SQL, then
`datafusion-cli` to execute its `COPY` statements. `bench.sh` skips complete
data and regenerates incomplete data. Delete `wide_struct` under `DATA_DIR` to
force regeneration. When run directly, `generate.py` refuses an existing
destination. Generated data is about 44 MiB.

From `benchmarks/`, validate the query results or select one case:

```shell
cargo run --release --bin benchmark_runner -- wide_struct --result-mode validate
cargo run --release --bin benchmark_runner -- wide_struct --subgroup wide_evolving
```

The suite checks row counts, distinct IDs, logical struct width, settings and
query answers before timing. `--result-mode validate` also runs the benchmark
query and checks its output against the checked-in results before timing.
Timed iterations stream results without comparing them. Data generation and
table registration are outside timing. Query planning and execution are timed.

## Reproduce with only datafusion-cli

With `datafusion-cli` on PATH, from the repository root:

```shell
python3 benchmarks/sql_benchmarks/wide_struct/generate.py /tmp/df-wide-struct
datafusion-cli -f /tmp/df-wide-struct/setup.sql
datafusion-cli --format csv -f /tmp/df-wide-struct/wide_evolving/query.sql
```

Use `narrow_evolving/query.sql` or `wide_matching/query.sql` for the controls.
Each generated query script contains the same settings, table registration
and SELECT as the suite. For execution metrics, prefix the SELECT with
`EXPLAIN ANALYZE`.

All cases use one execution partition, a 512 MiB query memory pool, and a
100 MiB metadata cache set before registration. The wide matching metadata
needs about 78 MiB, exceeding the default 50 MiB cache. The explicit limit
keeps cache eviction from dominating that control. The correctness assertions
also warm the files before timing; this suite does not measure cold startup.
The standalone CLI command includes registration and has no benchmark warmup,
so its elapsed time is not directly comparable to the suite's timing.
