<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
-->

# Profiling Cookbook

The section contains examples how to perform CPU profiling for Apache DataFusion on different operating systems.

## Step 1: Prepare the workload, and build the profiling binary

First, gather the command and ensure you're in the directory containing the
necessary data files for your DataFusion query. 

To run an individual query or arbitrary SQL, use `datafusion-cli` (TODO doc
link). For example, to run a simple query using `datafusion-cli` against the
ClickBench files in the `benchmarks/data` directory, you can use:

[^1]: Fetch Clickbench data if you haven't already using `./benchmarks/bench.sh data clickbench_partitioned`


```shell
datafusion-cli   -c "SELECT COUNT(*) FROM 'benchmarks/data/hits_partitioned' WHERE \"URL\" LIKE '%google%';"
```

To run ClickBench or other benchmarks, use the `benchmark_runner` (todo doc
link). For example to run the Q22 query from TPC-H benchmark, you can use:
    
```shell
benchmark_runner clickbench --query 22
```

Note that the default builds `datafusion-cli` does not have debug symbols (all
symbols will have names like `fun_2810aa4`). To get debug symbols, you need to
build the binary with either the `release-nonlto` or  `profiling` profile

```shell
# release-nonlto is the fastest to recompile, but is not as optimized as a 
# real release build. You should always use `profiling` to verify any findings
cargo build --profile=release-nonlto --bin datafusion-cli
```

```shell
# `profiling` is a full release build with debug symbols, 
# it is slower to compile but gives the most accurate profiling results
cargo build --profile=profiling --bin datafusion-cli
```


## Step 2: Generate a profile

You can use multiple tools to generate a profile, including  `samply` (TODO
LINK), an excellent cross platform profiler that works on Linux, MacOS, and
Windows. It can generate a profile for any binary, including `datafusion-cli` or
`benchmark_runner`.

First install samply and then run it with the binary you want to profile.

For example to profile a query using `samply` and the datafusion-cli` you could use
```shell
samply record \
  ./target/release-nonlto/datafusion-cli \
    -c "SELECT COUNT(*) FROM 'benchmarks/data/hits_partitioned' WHERE \"URL\" LIKE '%google%';"
```



To profile the Q22 query from ClickBench benchmark using `samply` use:

```shell
# Fetch Clickbench data if you haven't already
./benchmarks/bench.sh data clickbench_partitioned
# build benchmark runner if you haven't already
cargo build --profile=release-nonlto --bin benchmark_runner
# Run the benchmark runner with a specific query and profile it with samply
samply record \
  target/release-nonlto/benchmark_runner clickbench --query 22
``` 

**NOTE**: if you and see symbols such as `fun_2810aa4` rather than rust names,
you need to build the binary with either the `release-nonlto` or  `profiling`
profile as described above.

To profile the Q22 query from TPC-H benchmark using `samply` use:
```shell
cargo build --profile profiling --bin benchmark_runner
samply record ./target/profiling/benchmark_runner tpch --scale-factor 10 --iterations 5 --query 22
```

After sampling has completed the Samply starts a local server and navigates to the profiler

```shell
Local server listening at http://127.0.0.1:3000
```

![img.png](samply_profiler.png)

Note: The Firefox profiler cannot be opened in Safari, please use Chrome or Firefox instead

## Step 3: Analyze the profile

Analyzing profiles is a complex topic and there are many ways to do it. The Samply profiler provides a flamegraph view of the profile, which can help you identify hotspots in your code. You can also use other tools like `perf` on Linux or `Instruments` on MacOS to analyze the profile.

In general, you want to look for
1. The functions that take a significant amount of time. 
2. The call stack to see which functions are calling the expensive functions

Optimization then typically involves optimizing the expensive functions or reducing the number of calls to them (e.g. caching or changing the algorithm).
