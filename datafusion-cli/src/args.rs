// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use crate::object_storage::instrumented::{
    InstrumentedObjectStoreMode, InstrumentedObjectStoreRegistry,
};
use crate::{CliSession, CliSessionOptions, DATAFUSION_CLI_VERSION};
use crate::{
    pool_type::PoolType,
    print_format::PrintFormat,
    print_options::{MaxRows, PrintOptions, TargetWidth},
};
use clap::Parser;
use datafusion::common::config_err;
use datafusion::config::ConfigOptions;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::context::SessionConfig;
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::{
    FairSpillPool, GreedyMemoryPool, MemoryPool, TrackConsumersPool,
};
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::logical_expr::ExplainFormat;
use datafusion::prelude::SessionContext;
use std::collections::HashMap;
use std::env;
use std::num::NonZeroUsize;
use std::path::Path;
use std::sync::{Arc, LazyLock};

/// Command-line arguments for the DataFusion CLI.
///
/// Downstream binaries can use [`clap::Parser`] to parse these arguments or
/// flatten them into their own parser. Flattened arguments share the same
/// namespace as downstream arguments.
#[derive(Debug, Parser, PartialEq)]
#[clap(author, version, about, long_about= None)]
pub struct CliArgs {
    #[clap(
        short = 'p',
        long,
        help = "Path to your data, default to current directory",
        value_parser(parse_valid_data_dir)
    )]
    data_path: Option<String>,

    #[clap(
        short = 'b',
        long,
        help = "The batch size of each query, or use DataFusion default",
        value_parser(parse_batch_size)
    )]
    batch_size: Option<usize>,

    #[clap(
        short = 'c',
        long,
        num_args = 0..,
        help = "Execute the given command string(s), then exit. Commands are expected to be non empty.",
        value_parser(parse_command)
    )]
    command: Vec<String>,

    #[clap(
        short = 'm',
        long,
        help = "The memory pool limitation (e.g. '10g'), default to None (no limit)",
        value_parser(extract_memory_pool_size)
    )]
    memory_limit: Option<usize>,

    #[clap(
        short,
        long,
        num_args = 0..,
        help = "Execute commands from file(s), then exit",
        value_parser(parse_valid_file)
    )]
    file: Vec<String>,

    #[clap(
        short = 'r',
        long,
        num_args = 0..,
        help = "Run the provided files on startup instead of ~/.datafusionrc",
        value_parser(parse_valid_file),
        conflicts_with = "file"
    )]
    rc: Option<Vec<String>>,

    #[clap(long, value_enum, default_value_t = PrintFormat::Automatic)]
    format: PrintFormat,

    #[clap(
        short,
        long,
        help = "Reduce printing other than the results and work quietly"
    )]
    quiet: bool,

    #[clap(
        long,
        help = "Specify the memory pool type 'greedy' or 'fair'",
        default_value_t = PoolType::Greedy
    )]
    mem_pool_type: PoolType,

    #[clap(
        long,
        help = "The number of top memory consumers to display when query fails due to memory exhaustion. To disable memory consumer tracking, set this value to 0",
        default_value = "3"
    )]
    top_memory_consumers: usize,

    #[clap(
        long,
        help = "The max number of rows to display for 'Table' format\n[possible values: numbers(0/10/...), inf(no limit)]",
        default_value = "40"
    )]
    maxrows: MaxRows,

    #[clap(
        long,
        help = "Target output width in terminal columns (auto, 1..65535, 0 or inf for no limit). A wide character or TREE node may exceed this width.",
        default_value = "auto"
    )]
    target_width: TargetWidth,

    #[clap(long, help = "Enables console syntax highlighting")]
    color: bool,

    #[clap(
        short = 'd',
        long,
        help = "Available disk space for spilling queries (e.g. '10g'), default to None (uses DataFusion's default value of '100g')",
        value_parser(extract_disk_limit)
    )]
    disk_limit: Option<usize>,

    #[clap(
        long,
        help = "Specify the default object_store_profiling mode, defaults to 'disabled'.\n[possible values: disabled, summary, trace]",
        default_value_t = InstrumentedObjectStoreMode::Disabled
    )]
    object_store_profiling: InstrumentedObjectStoreMode,
}

impl CliArgs {
    /// Builds a session with the stock CLI settings.
    ///
    /// Prints the startup banner unless quiet mode is enabled. If a data path
    /// is supplied, changes the process working directory.
    pub fn into_session(self) -> Result<CliSession> {
        if !self.quiet {
            println!("DataFusion CLI v{DATAFUSION_CLI_VERSION}");
        }

        if let Some(path) = &self.data_path {
            env::set_current_dir(path).map_err(|err| {
                DataFusionError::from(err)
                    .context(format!("Failed to change working directory to '{path}'"))
            })?;
        }

        let session_config = self.session_config()?;
        let instrumented_registry = Arc::new(
            InstrumentedObjectStoreRegistry::new()
                .with_profile_mode(self.object_store_profiling),
        );
        let runtime_env = self.runtime_env(Arc::clone(&instrumented_registry))?;
        let ctx = SessionContext::new_with_config_rt(session_config, runtime_env)
            .enable_url_table();
        let options = CliSessionOptions {
            commands: self.command,
            files: self.file,
            rc: self.rc,
            print_options: PrintOptions {
                format: self.format,
                quiet: self.quiet,
                maxrows: self.maxrows,
                target_width: self.target_width,
                color: self.color,
                instrumented_registry,
            },
        };
        Ok(CliSession::new(ctx, options))
    }

    /// Get the session configuration based on the provided arguments
    /// and environment settings.
    fn session_config(&self) -> Result<SessionConfig> {
        // Read options from environment variables and merge with command line options
        let mut config_options = ConfigOptions::from_env()?;

        if let Some(batch_size) = self.batch_size {
            if batch_size == 0 {
                return config_err!("batch_size must be greater than 0");
            }
            config_options.execution.batch_size =
                datafusion_common::config::ConfigNonZeroUsize::try_new(batch_size)?;
        }

        // use easier to understand "tree" mode by default
        // if the user hasn't specified an explain format in the environment
        if env::var_os("DATAFUSION_EXPLAIN_FORMAT").is_none() {
            config_options.explain.format = ExplainFormat::Tree;
        }

        // in the CLI, we want to show NULL values rather the empty strings
        if env::var_os("DATAFUSION_FORMAT_NULL").is_none() {
            config_options.format.null = String::from("NULL");
        }

        Ok(SessionConfig::from(config_options).with_information_schema(true))
    }

    fn runtime_env(
        &self,
        instrumented_registry: Arc<InstrumentedObjectStoreRegistry>,
    ) -> Result<Arc<RuntimeEnv>> {
        let mut rt_builder = RuntimeEnvBuilder::new();
        // set memory pool size
        if let Some(memory_limit) = self.memory_limit {
            // set memory pool type
            let pool: Arc<dyn MemoryPool> = match self.mem_pool_type {
                PoolType::Fair if self.top_memory_consumers == 0 => {
                    Arc::new(FairSpillPool::new(memory_limit))
                }
                PoolType::Fair => Arc::new(TrackConsumersPool::new(
                    FairSpillPool::new(memory_limit),
                    NonZeroUsize::new(self.top_memory_consumers).unwrap(),
                )),
                PoolType::Greedy if self.top_memory_consumers == 0 => {
                    Arc::new(GreedyMemoryPool::new(memory_limit))
                }
                PoolType::Greedy => Arc::new(TrackConsumersPool::new(
                    GreedyMemoryPool::new(memory_limit),
                    NonZeroUsize::new(self.top_memory_consumers).unwrap(),
                )),
            };

            rt_builder = rt_builder.with_memory_pool(pool)
        }

        // set disk limit
        if let Some(disk_limit) = self.disk_limit {
            let builder = DiskManagerBuilder::default()
                .with_mode(DiskManagerMode::OsTmpDirectory)
                .with_max_temp_directory_size(disk_limit.try_into().unwrap());
            rt_builder = rt_builder.with_disk_manager_builder(builder);
        }

        rt_builder
            .with_object_store_registry(instrumented_registry)
            .build_arc()
    }
}

fn parse_valid_file(dir: &str) -> Result<String, String> {
    if Path::new(dir).is_file() {
        Ok(dir.to_string())
    } else {
        Err(format!("Invalid file '{dir}'"))
    }
}

fn parse_valid_data_dir(dir: &str) -> Result<String, String> {
    if Path::new(dir).is_dir() {
        Ok(dir.to_string())
    } else {
        Err(format!("Invalid data directory '{dir}'"))
    }
}

fn parse_batch_size(size: &str) -> Result<usize, String> {
    match size.parse::<usize>() {
        Ok(size) if size > 0 => Ok(size),
        _ => Err(format!("Invalid batch size '{size}'")),
    }
}

fn parse_command(command: &str) -> Result<String, String> {
    if !command.is_empty() {
        Ok(command.to_string())
    } else {
        Err("-c flag expects only non empty commands".to_string())
    }
}

#[derive(Debug, Clone, Copy)]
enum ByteUnit {
    Byte,
    KiB,
    MiB,
    GiB,
    TiB,
}

impl ByteUnit {
    fn multiplier(&self) -> u64 {
        match self {
            ByteUnit::Byte => 1,
            ByteUnit::KiB => 1 << 10,
            ByteUnit::MiB => 1 << 20,
            ByteUnit::GiB => 1 << 30,
            ByteUnit::TiB => 1 << 40,
        }
    }
}

fn parse_size_string(size: &str, label: &str) -> Result<usize, String> {
    static BYTE_SUFFIXES: LazyLock<HashMap<&'static str, ByteUnit>> =
        LazyLock::new(|| {
            let mut m = HashMap::new();
            m.insert("b", ByteUnit::Byte);
            m.insert("k", ByteUnit::KiB);
            m.insert("kb", ByteUnit::KiB);
            m.insert("m", ByteUnit::MiB);
            m.insert("mb", ByteUnit::MiB);
            m.insert("g", ByteUnit::GiB);
            m.insert("gb", ByteUnit::GiB);
            m.insert("t", ByteUnit::TiB);
            m.insert("tb", ByteUnit::TiB);
            m
        });

    static SUFFIX_REGEX: LazyLock<regex::Regex> =
        LazyLock::new(|| regex::Regex::new(r"^(-?[0-9]+)([a-z]+)?$").unwrap());

    let lower = size.to_lowercase();
    if let Some(caps) = SUFFIX_REGEX.captures(&lower) {
        let num_str = caps.get(1).unwrap().as_str();
        let num = num_str
            .parse::<usize>()
            .map_err(|_| format!("Invalid numeric value in {label} '{size}'"))?;

        let suffix = caps.get(2).map(|m| m.as_str()).unwrap_or("b");
        let unit = BYTE_SUFFIXES
            .get(suffix)
            .ok_or_else(|| format!("Invalid {label} '{size}'"))?;
        let total_bytes = usize::try_from(unit.multiplier())
            .ok()
            .and_then(|multiplier| num.checked_mul(multiplier))
            .ok_or_else(|| format!("{label} '{size}' is too large"))?;

        Ok(total_bytes)
    } else {
        Err(format!("Invalid {label} '{size}'"))
    }
}

fn extract_memory_pool_size(size: &str) -> Result<usize, String> {
    parse_size_string(size, "memory pool size")
}

fn extract_disk_limit(size: &str) -> Result<usize, String> {
    parse_size_string(size, "disk limit")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_reports_working_directory_error() {
        // A parsed data path can stop referring to a directory before session construction.
        let mut args = CliArgs::parse_from(["datafusion-cli", "--quiet"]);
        let path = "tests/sql/select.sql";
        args.data_path = Some(path.to_string());

        let err = args
            .into_session()
            .err()
            .expect("invalid working directory");

        assert!(matches!(err.find_root(), DataFusionError::IoError(_)));
        assert!(
            err.to_string()
                .contains(&format!("Failed to change working directory to '{path}'"))
        );
    }

    fn assert_conversion(input: &str, expected: Result<usize, String>) {
        let result = extract_memory_pool_size(input);
        match expected {
            Ok(v) => assert_eq!(result.unwrap(), v),
            Err(e) => assert_eq!(result.unwrap_err(), e),
        }
    }

    #[test]
    fn memory_pool_size() -> Result<(), String> {
        // Test basic sizes without suffix, assumed to be bytes
        assert_conversion("5", Ok(5));
        assert_conversion("100", Ok(100));

        // Test various units
        assert_conversion("5b", Ok(5));
        assert_conversion("4k", Ok(4 * 1024));
        assert_conversion("4kb", Ok(4 * 1024));
        assert_conversion("20m", Ok(20 * 1024 * 1024));
        assert_conversion("20mb", Ok(20 * 1024 * 1024));
        assert_conversion("2g", Ok(2 * 1024 * 1024 * 1024));
        assert_conversion("2gb", Ok(2 * 1024 * 1024 * 1024));
        assert_conversion("3t", Ok(3 * 1024 * 1024 * 1024 * 1024));
        assert_conversion("4tb", Ok(4 * 1024 * 1024 * 1024 * 1024));

        // Test case insensitivity
        assert_conversion("4K", Ok(4 * 1024));
        assert_conversion("4KB", Ok(4 * 1024));
        assert_conversion("20M", Ok(20 * 1024 * 1024));
        assert_conversion("20MB", Ok(20 * 1024 * 1024));
        assert_conversion("2G", Ok(2 * 1024 * 1024 * 1024));
        assert_conversion("2GB", Ok(2 * 1024 * 1024 * 1024));
        assert_conversion("2T", Ok(2 * 1024 * 1024 * 1024 * 1024));

        // Test invalid input
        assert_conversion(
            "invalid",
            Err("Invalid memory pool size 'invalid'".to_string()),
        );
        assert_conversion("4kbx", Err("Invalid memory pool size '4kbx'".to_string()));
        assert_conversion(
            "-20mb",
            Err("Invalid numeric value in memory pool size '-20mb'".to_string()),
        );
        assert_conversion(
            "-100",
            Err("Invalid numeric value in memory pool size '-100'".to_string()),
        );
        assert_conversion(
            "12k12k",
            Err("Invalid memory pool size '12k12k'".to_string()),
        );

        Ok(())
    }
}
