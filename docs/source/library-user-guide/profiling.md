<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
-->

# Profiling Cookbook

The section contains examples of how to perform CPU profiling for Apache DataFusion on different operating systems.

Here is a video walkthrough of the profiling cookbook:

[![Video walkthrough of the profiling cookbook][profiling-video-thumbnail]][profiling-video]

## Step 1: Prepare the workload, and build the profiling binary

First, gather the command and ensure you're in the directory containing the
necessary data files for your DataFusion query.

To run an individual query or arbitrary SQL, use
[`datafusion-cli`][datafusion-cli]. For example, to run a simple
query using `datafusion-cli` against the ClickBench files in the
`benchmarks/data` directory, you can use:

If you haven't already, fetch the ClickBench data using `./benchmarks/bench.sh
data clickbench_partitioned` to download data used by the example.

```shell
datafusion-cli -c "SELECT COUNT(*) FROM 'benchmarks/data/hits_partitioned' WHERE \"URL\" LIKE '%google%';"
```

To run ClickBench or other benchmarks, use the
[`benchmark_runner`][benchmark-runner].
For example, to run Q22 from the ClickBench benchmark, you can use:

```shell
benchmark_runner clickbench --query 22
```

Note that the `release` profile strips debug information. To get debug symbols,
you need to build the binary with either the `release-nonlto` or `profiling`
profile.

```shell
# release-nonlto is the fastest to recompile, but is not as optimized as a
# real release build. You should always use `profiling` to verify any findings.
cargo build --profile=release-nonlto --bin datafusion-cli
```

```shell
# `profiling` is a full release build with debug symbols.
# It is slower to compile but gives the most accurate profiling results.
cargo build --profile=profiling --bin datafusion-cli
```

## Step 2: Generate a profile

You can use multiple tools to generate a profile, including [`samply`][samply],
an excellent cross-platform profiler that works on Linux, macOS, and Windows. It
can profile any binary, including `datafusion-cli` or `benchmark_runner`.

First install Samply.

```shell
# samply is also distributed via homebrew `brew install samply`
cargo install --locked samply
```

Then run it with the binary you want to profile.

For example, to profile a query using `samply` and `datafusion-cli`, you could
use:

```shell
samply record \
  ./target/release-nonlto/datafusion-cli \
    -c "SELECT COUNT(*) FROM 'benchmarks/data/hits_partitioned' WHERE \"URL\" LIKE '%google%';"
```

To profile Q22 from the ClickBench benchmark using `samply`, use:

```shell
# Fetch ClickBench data if you haven't already
./benchmarks/bench.sh data clickbench_partitioned
# Build benchmark runner if you haven't already
cargo build --profile=release-nonlto --bin benchmark_runner
# Run the benchmark runner with a specific query and profile it with Samply
samply record \
  target/release-nonlto/benchmark_runner clickbench --partitioning partitioned --query 22
```

**NOTE**: If you see symbols such as `fun_2810aa4` rather than Rust names, you
need to rebuild your binary with symbols (e.g. `release-nonlto` or `profiling`
as described above).

To profile Q22 from the TPC-H benchmark using `samply`, use:

```shell
# Create TPC-H SF=10 data if you haven't already
./benchmarks/bench.sh data tpch10
# Build benchmark runner if you haven't already
cargo build --profile profiling --bin benchmark_runner
samply record ./target/profiling/benchmark_runner tpch --scale-factor 10 --iterations 5 --query 22
```

After sampling has completed, Samply opens the Firefox profiler in your default
browser and starts a local server.

```shell
Local server listening at http://127.0.0.1:3000
```

![img.png](samply_profiler.png)

Note: If the Firefox profiler does not load in Safari, please use Chrome or
Firefox instead.

## Step 3: Analyze the profile

Analyzing profiles is a complex topic and there are many ways to do it. The
Samply profiler provides a flame graph view of the profile, which can help you
identify hotspots in your code. You can also use other tools like `perf` on
Linux or `Instruments` on macOS to analyze the profile.

In general, you want to look for

1. The functions that take a significant amount of time.
2. The call stack to see which functions are calling the expensive functions

Optimization typically involves optimizing the expensive functions or
reducing the number of calls to them (e.g. caching or changing the algorithm).

[datafusion-cli]: ../user-guide/cli/overview.md
[benchmark-runner]: https://github.com/apache/datafusion/blob/main/benchmarks/README.md#running-benchmark_runner-directly
[samply]: https://github.com/mstange/samply
[profiling-video]: https://youtu.be/5T0c4MOxDxI
[profiling-video-thumbnail]: profiling_video.jpg
