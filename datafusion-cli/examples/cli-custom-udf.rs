// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Shows an example of registering custom udf and reusing datafusion-cli argument parsing.
//! You can use the following to run the example through cargo
//!
//! ```console
//! $ cargo run --example cli-custom-udf -- --command "select hello(1);"
//! ```

use arrow::array::StringBuilder;
use arrow::datatypes::DataType;
use clap::Parser;
use datafusion::logical_expr::ScalarUDF;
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
    // Note that it is possible that future additions to the CliArgs structure could clash with the
    // custom arguments below here. For simplicity, we just flatten all the arguments as future proofing
    // this is beyond the scope of the example.
    #[clap(flatten)]
    cli_args: CliArgs,

    #[clap(long, help = "Register the hello udf function", action = clap::ArgAction::Set, default_value_t = true)]
    register_hello: bool,
}

fn register_extension_package(ctx: &mut SessionContext) {
    ctx.register_udf(hello_udf());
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

    let args = CustomArgs::parse();
    let result = match args.cli_args.into_session() {
        Ok(mut cli_session) => {
            register_extension_package(cli_session.session_context_mut());
            cli_session.run().await
        }
        Err(e) => Err(e),
    };

    if let Err(e) = result {
        println!("Error: {e}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

fn hello_udf() -> ScalarUDF {
    create_udf(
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
    )
}
