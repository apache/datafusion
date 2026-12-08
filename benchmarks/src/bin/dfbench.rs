// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Benchmarks that `benchmark_runner` cannot express as SQL.
//!
//! `dict` and `sort-pushdown` remain until their SQL ports land.
use datafusion::error::Result;
use datafusion_benchmarks::sort_pushdown;

use clap::{Parser, Subcommand};

#[cfg(feature = "snmalloc")]
#[global_allocator]
static ALLOC: snmalloc_rs::SnMalloc = snmalloc_rs::SnMalloc;

// `cargo clippy --all-features` enables both allocator features, so prefer
// `snmalloc` in that case and fall back to `mimalloc` otherwise.
#[cfg(all(not(feature = "snmalloc"), feature = "mimalloc"))]
#[global_allocator]
static ALLOC: mimalloc::MiMalloc = mimalloc::MiMalloc;

use datafusion_benchmarks::dict;

#[derive(Debug, Parser)]
#[command(about = "benchmark command")]
struct Cli {
    #[command(subcommand)]
    command: Options,
}

#[derive(Debug, Subcommand)]
enum Options {
    Dict(dict::RunOpt),
    SortPushdown(sort_pushdown::RunOpt),
}

// Main benchmark runner entrypoint
#[tokio::main]
pub async fn main() -> Result<()> {
    datafusion_benchmarks::util::configure_allocator();
    env_logger::init();

    let cli = Cli::parse();
    match cli.command {
        Options::Dict(opt) => opt.run().await,
        Options::SortPushdown(opt) => opt.run().await,
    }
}
