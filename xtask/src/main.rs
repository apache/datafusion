// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! # DataFusion repository development tools
//!
//! ## Example
//!
//! Run the default CI test suite locally:
//!
//! ```sh
//! cargo xtask ci step test workspace
//! ```
//!
//! Implementing the command inside `xtask` can make it easier to maintain. For example,
//! the local test runs and CI runs can keep in sync.
//!
//! ## Mechanism
//!
//! `xtask` is an internal Rust binary in this workspace. The `cargo xtask` alias
//! builds and runs that binary, forwarding the remaining arguments to it.
//!
//! ## Reference
//!
//! The [`xtask` convention](https://github.com/matklad/cargo-xtask) keeps project
//! automation in ordinary Rust code. It is used by projects such as
//! [rust-analyzer](https://github.com/rust-lang/rust-analyzer/tree/master/xtask).
//! Cargo uses the same pattern for several
//! [`xtask-*` maintenance commands](https://github.com/rust-lang/cargo/blob/master/.cargo/config.toml).
//!
//! # Supported Commands
//!
//! ## CI steps
//!
//! A CI step is one command used by DataFusion's CI that can also be run
//! locally. `--explain` prints the shell commands without executing them. Workspace
//! coverage prints its runnable xtask entry point, with targets resolved at runtime.
//!
//! Use `cargo xtask ci step help` to list the available steps and
//! `cargo xtask ci step <step-name> help` for step-specific arguments.
//!
//! ## CI jobs and workflows
//!
//! A job groups CI steps; a workflow groups jobs.
//!
//! ```sh
//! # Run a job
//! cargo xtask ci job linux-datafusion-common-features
//!
//! # Explain its inner steps
//! cargo xtask ci job linux-datafusion-common-features --explain
//!
//! # Continue after failures
//! cargo xtask ci workflow rust --keep-going
//! ```
//!
//! # Examples
//!
//! Show all available CI steps:
//!
//! ```sh
//! cargo xtask help
//! ```
//!
//! Show the arguments and examples for the `test` step:
//!
//! ```sh
//! cargo xtask ci step test help
//! ```
//!
//! Run the `cli` variant of the `test` step:
//!
//! ```sh
//! cargo xtask ci step test cli
//! ```
//!
//! Print that step's shell command without running it:
//!
//! ```sh
//! cargo xtask ci step test cli --explain
//! ```

mod ci_steps;
mod ci_workflows;
mod command;
mod coverage;

use std::env;
use std::path::PathBuf;

type Result<T> = std::result::Result<T, String>;

fn main() {
    let args = env::args().skip(1).collect::<Vec<_>>();
    let result = Xtask::new().and_then(|xtask| xtask.run(&args));

    if let Err(error) = result {
        eprintln!("error: {error}");
        std::process::exit(1);
    }
}

struct Xtask {
    root: PathBuf,
}

impl Xtask {
    fn new() -> Result<Self> {
        let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        let root = manifest_dir
            .parent()
            .ok_or_else(|| {
                format!(
                    "could not find workspace root from {}",
                    manifest_dir.display()
                )
            })?
            .to_path_buf();
        Ok(Self { root })
    }

    fn run(&self, args: &[String]) -> Result<()> {
        match args {
            [] => {
                print!("{}", help());
                Ok(())
            }
            [help_arg] if ci_steps::is_help_arg(help_arg) => {
                print!("{}", help());
                Ok(())
            }
            [ci] if ci == "ci" => {
                print!("{}", help());
                Ok(())
            }
            [ci, help_arg] if ci == "ci" && ci_steps::is_help_arg(help_arg) => {
                print!("{}", help());
                Ok(())
            }
            [ci, step, step_args @ ..] if ci == "ci" && step == "step" => {
                ci_steps::run(&self.root, step_args).map_err(|error| error.to_string())
            }
            [ci, scope, args @ ..]
                if ci == "ci" && matches!(scope.as_str(), "job" | "workflow") =>
            {
                ci_workflows::run(&self.root, scope, args)
            }
            _ => Err(format!("unknown command\n\n{}", help())),
        }
    }
}

fn help() -> String {
    format!("{}\n{}", ci_steps::help(), ci_workflows::help())
}
