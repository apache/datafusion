// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Shows an example of registering custom udf and reusing datafusion-cli argument parsing.
//! You can use the following to run the example through cargo
//!
//! ```console
//! $ cargo run --example cli-custom-udf -- --datafusion-cli-start --command "select hello(1);" --datafusion-cli-end
//! ```

use arrow::array::StringBuilder;
use arrow::datatypes::DataType;
use clap::{Command, CommandFactory, FromArgMatches, Parser, error::ErrorKind};
use datafusion::logical_expr::{ColumnarValue, Volatility, create_udf};
use datafusion::prelude::SessionContext;
use datafusion_cli::CliArgs;
use datafusion_common::cast::as_string_array;
use mimalloc::MiMalloc;
use std::fmt::Write as _;
use std::process::ExitCode;
use std::sync::Arc;

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

#[derive(Debug, Parser, PartialEq)]
#[clap(author, version, about, long_about= None)]
struct CustomArgs {
    // There are simpler ways, to parse arguments. When done this way if datafusion-cli ever adds a "register-hello"
    // argument (however unlikely), the argument parsing will still work unambiguously.
    #[arg(
        long,
        allow_hyphen_values = true,
        num_args = 0..,
        value_terminator = "--datafusion-cli-end",
        value_name = "DATAFUSION_ARGS",
        help = "Arguments between `--datafusion-cli-start` and `--datafusion-cli-end`"
    )]
    datafusion_cli_start: Option<Vec<String>>,

    #[clap(long, help = "Register the hello udf function", action = clap::ArgAction::Set, default_value_t = true)]
    register_hello: bool,
}

/// Reuses the datafusion-cli arguments, extending the `SessionContext` with custom udf.
///
/// 1. Declares a `hello` udf function.
/// 2. Handle argument parsing.
/// 3. Construct a `CliSession`
/// 4. Registers the udf function with the `SessionContext` so the user can input `select hello(1)` at the prompt.
/// 5. Runs the cli using [datafusion_cli::CliSession::run], printing any errors then exits.
#[tokio::main]
pub async fn main() -> ExitCode {
    env_logger::init();

    let hello_udf = create_udf(
        "hello",
        vec![DataType::Utf8],
        DataType::Utf8,
        Volatility::Immutable,
        Arc::new(|args: &[ColumnarValue]| {
            assert_eq!(args.len(), 1);
            const HELLO: &str = "hello ";
            let args = ColumnarValue::values_to_arrays(args)?;
            let vals = as_string_array(&args[0])?;
            let mut builder = StringBuilder::new();
            for val in vals {
                if let Some(val) = val {
                    builder.write_str(HELLO)?;
                    builder.append_value(val);
                } else {
                    builder.append_null();
                }
            }
            Ok(ColumnarValue::Array(Arc::new(builder.finish())))
        }),
    );

    // Append the datafusion help text to ours
    let matches = CustomArgs::command()
        .after_help(cli_args_cmd().render_long_help())
        .get_matches();
    let args = match CustomArgs::from_arg_matches(&matches) {
        Ok(args) => args,
        Err(e) => {
            println!("Error: {e}");
            return ExitCode::FAILURE;
        }
    };

    if let Some(datafusion_cli_args) = args.datafusion_cli_start {
        let arg_matches =
            match cli_args_cmd().try_get_matches_from_mut(datafusion_cli_args) {
                Ok(m) => m,
                Err(e)
                    if matches!(
                        e.kind(),
                        ErrorKind::DisplayHelp
                            | ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand
                    ) =>
                {
                    println!("{}", cli_args_cmd().render_long_help());
                    return ExitCode::SUCCESS;
                }
                Err(e) => e.exit(),
            };
        let cli_args =
            CliArgs::from_arg_matches(&arg_matches).unwrap_or_else(|e| e.exit());
        let result = match cli_args.into_session() {
            Ok(mut cli_session) => {
                let ctx: &SessionContext = cli_session.session_context_mut();
                if args.register_hello {
                    ctx.register_udf(hello_udf);
                }
                cli_session.run().await
            }
            Err(e) => Err(e),
        };
        if let Err(e) = result {
            println!("Error: {e}");
            return ExitCode::FAILURE;
        }
    }
    ExitCode::SUCCESS
}

fn cli_args_cmd() -> Command {
    CliArgs::command()
        .name("DATAFUSION_ARGS")
        .no_binary_name(true)
        .about("")
        .long_about("")
        .override_usage(
            "--datafusion-cli-start [<DATAFUSION_ARGS>...] --datafusion-cli-end",
        )
}
