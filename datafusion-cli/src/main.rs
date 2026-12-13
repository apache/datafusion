// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::process::ExitCode;

use clap::Parser;
use datafusion_cli::{CliArgs, CliSession};
use mimalloc::MiMalloc;

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

#[tokio::main]
async fn main() -> ExitCode {
    env_logger::init();
    let result = match CliSession::new(CliArgs::parse()) {
        Ok(cli) => cli.run().await,
        Err(err) => Err(err),
    };
    if let Err(e) = result {
        println!("Error: {e}");
        return ExitCode::FAILURE;
    }

    ExitCode::SUCCESS
}
