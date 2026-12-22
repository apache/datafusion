// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Workspace coverage with one SLT run and separate SLT-only and combined reports.

use crate::Result;
use crate::ci_steps::{require_coverage_tools, test_data};
use crate::command::{CommandError, CommandSpec, CommandSpecBuilder, EnvReader};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

const FEATURES: &str =
    "serde,avro,json,backtrace,integration-tests,parquet_encryption,substrait";
const EXCLUDES: &[&str] = &[
    "datafusion-examples",
    "ffi_example_table_provider",
    "datafusion-cli",
];

fn package_args() -> Vec<String> {
    let mut args = vec!["--workspace".to_string()];
    for package in EXCLUDES {
        args.extend(["--exclude".to_string(), (*package).to_string()]);
    }
    args.extend(["--features".to_string(), FEATURES.to_string()]);
    args
}

pub(crate) fn test_args() -> Vec<String> {
    let mut args = vec!["--profile".to_string(), "ci".to_string()];
    args.extend(package_args());
    args
}

fn cargo(root: &Path, env_reader: EnvReader) -> CommandSpecBuilder {
    let mut builder = CommandSpec::builder(env_reader);
    builder
        .program("cargo")
        .current_dir(root)
        .env("RUST_BACKTRACE", "1")
        .failure_message("Workspace coverage failed");
    builder
}

fn llvm_cov(root: &Path, env_reader: EnvReader, args: &[String]) -> Result<CommandSpec> {
    let mut builder = cargo(root, env_reader);
    builder.args(["llvm-cov"]).args(args);
    test_data(root, env_reader, &mut builder);
    require_coverage_tools(&mut builder);
    builder.build()
}

fn workspace_tests(
    root: &Path,
    env_reader: EnvReader,
    selection: &[String],
) -> Result<(Vec<String>, Vec<String>)> {
    let mut metadata = cargo(root, env_reader);
    metadata.args(["metadata", "--no-deps", "--format-version", "1", "--locked"]);
    let metadata = metadata.build()?.output()?;
    let metadata: Value = serde_json::from_slice(&metadata)
        .map_err(|error| format!("invalid Cargo metadata: {error}"))?;

    // Unlike metadata's workspace-wide resolve graph, tree honors --exclude.
    let mut tree = cargo(root, env_reader);
    tree.args(["tree"]).args(selection).args([
        "--locked",
        "--depth",
        "0",
        "--prefix",
        "none",
        "--no-dedupe",
        "--color",
        "never",
        "--format",
        "{p}|{f}",
    ]);
    let tree = String::from_utf8(tree.build()?.output()?)
        .map_err(|error| format!("invalid Cargo tree output: {error}"))?;
    let mut features = BTreeMap::<String, BTreeSet<String>>::new();
    for line in tree.lines().filter(|line| !line.is_empty()) {
        let (package, enabled) = line
            .rsplit_once('|')
            .ok_or_else(|| format!("unexpected Cargo tree entry: {line}"))?;
        let name = package
            .split_whitespace()
            .next()
            .ok_or_else(|| format!("missing package name: {line}"))?;
        features.insert(
            name.to_string(),
            enabled
                .split(',')
                .filter(|f| !f.is_empty())
                .map(String::from)
                .collect(),
        );
    }
    let mut packages = Vec::new();
    let mut tests = BTreeMap::new();
    for package in array(&metadata["packages"])? {
        let name = string(&package["name"])?;
        let Some(enabled) = features.get(name) else {
            continue;
        };
        packages.push(name.to_string());
        for target in array(&package["targets"])? {
            if !array(&target["kind"])?.iter().any(|kind| kind == "test") {
                continue;
            }
            let name = string(&target["name"])?;
            let required = target
                .get("required-features")
                .map(array)
                .transpose()?
                .unwrap_or_default();
            let active = required
                .iter()
                .all(|feature| feature.as_str().is_some_and(|f| enabled.contains(f)));
            // A workspace-wide --test selects every target with that name.
            if let Some(previous) = tests.insert(name, active)
                && (previous != active || name == "sqllogictests")
            {
                return Err(format!("ambiguous workspace test target `{name}`"));
            }
        }
    }
    if packages.len() != features.len() {
        return Err("Cargo tree selected packages absent from Cargo metadata".to_string());
    }
    if tests.remove("sqllogictests") != Some(true) {
        return Err(
            "Cargo selection must include an enabled sqllogictests target".to_string(),
        );
    }
    let tests = tests
        .into_iter()
        .filter(|(_, active)| *active)
        .map(|(name, _)| name.to_string())
        .collect();
    Ok((packages, tests))
}

fn commands(
    root: &Path,
    env_reader: EnvReader,
    selection: &[String],
    packages: &[String],
    tests: &[String],
) -> Result<[CommandSpec; 5]> {
    let mut report = strings(&["report", "--profile", "ci", "--codecov"]);
    for package in packages {
        report.extend(["--package".to_string(), package.clone()]);
    }
    let write_report = |path: &str| {
        let mut args = report.clone();
        args.extend(strings(&["--output-path", path]));
        llvm_cov(root, env_reader, &args)
    };

    let mut workspace = strings(&["--profile", "ci"]);
    workspace.extend_from_slice(selection);
    workspace.push("--no-report".to_string());
    let mut slt = workspace.clone();
    slt.extend(strings(&["--test", "sqllogictests"]));
    // --tests would run SLT twice.
    workspace.extend(strings(&["--lib", "--bins"]));
    for name in tests {
        workspace.extend(["--test".to_string(), name.clone()]);
    }

    Ok([
        llvm_cov(root, env_reader, &strings(&["clean", "--workspace"]))?,
        llvm_cov(root, env_reader, &slt)?,
        // Report before other tests add their profiles to the SLT-only coverage.
        write_report("target/codecov-slt.json")?,
        llvm_cov(root, env_reader, &workspace)?,
        write_report("target/codecov.json")?,
    ])
}

pub(crate) fn explanation(root: &Path, env_reader: EnvReader) -> Result<String> {
    let [clean, rest @ ..] = commands(
        root,
        env_reader,
        &package_args(),
        &strings(&["<selected-package>"]),
        &strings(&["<enabled-test-except-sqllogictests>"]),
    )?;
    Ok(format!(
        "# Cargo resolves the --package and --test placeholders at runtime.\n{}\n\n{}",
        clean.explanation(),
        rest.iter()
            .map(CommandSpec::full_command)
            .collect::<Vec<_>>()
            .join("\n\n")
    ))
}

pub(crate) fn run(
    root: &Path,
    env_reader: EnvReader,
) -> std::result::Result<(), CommandError> {
    let selection = package_args();
    let (packages, tests) =
        workspace_tests(root, env_reader, &selection).map_err(CommandError::Failed)?;
    let commands = commands(root, env_reader, &selection, &packages, &tests)
        .map_err(CommandError::Failed)?;
    for command in commands {
        command.execute()?;
    }
    Ok(())
}

fn array(value: &Value) -> Result<&[Value]> {
    value
        .as_array()
        .map(Vec::as_slice)
        .ok_or_else(|| "expected an array in Cargo metadata".to_string())
}

fn string(value: &Value) -> Result<&str> {
    value
        .as_str()
        .ok_or_else(|| "expected a string in Cargo metadata".to_string())
}

fn strings(args: &[&str]) -> Vec<String> {
    args.iter().map(|arg| (*arg).to_string()).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::command::system_env;

    #[test]
    fn excluded_member_does_not_enable_an_integration_target() -> Result<()> {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        for package in ["core", "examples"] {
            std::fs::create_dir_all(root.join(package).join("src")).unwrap();
            std::fs::write(root.join(package).join("src/lib.rs"), "").unwrap();
        }
        std::fs::write(
            root.join("Cargo.toml"),
            "[workspace]\nmembers = ['core', 'examples']\nresolver = '3'\n",
        )
        .unwrap();
        std::fs::create_dir_all(root.join("core/tests")).unwrap();
        for target in ["sqllogictests", "enabled", "excluded"] {
            std::fs::write(root.join("core/tests").join(format!("{target}.rs")), "")
                .unwrap();
        }
        std::fs::write(
            root.join("core/Cargo.toml"),
            r#"
[package]
name = "coverage-core"
version = "0.1.0"
edition = "2024"
[features]
enabled = []
excluded-only = []
[[test]]
name = "sqllogictests"
path = "tests/sqllogictests.rs"
[[test]]
name = "enabled"
path = "tests/enabled.rs"
required-features = ["enabled"]
[[test]]
name = "excluded"
path = "tests/excluded.rs"
required-features = ["excluded-only"]
"#,
        )
        .unwrap();
        std::fs::write(
            root.join("examples/Cargo.toml"),
            r#"
[package]
name = "datafusion-examples"
version = "0.1.0"
edition = "2024"
[dependencies]
coverage-core = { path = "../core", features = ["excluded-only"] }
"#,
        )
        .unwrap();

        let mut lockfile = cargo(root, system_env);
        lockfile.args(["generate-lockfile", "--offline"]);
        lockfile
            .build()?
            .execute()
            .map_err(|error| error.to_string())?;
        let selection = strings(&[
            "--workspace",
            "--exclude",
            "datafusion-examples",
            "--features",
            "enabled",
        ]);
        let (packages, tests) = workspace_tests(root, system_env, &selection)?;
        assert_eq!(packages, ["coverage-core"]);
        assert_eq!(tests, ["enabled"]);
        let commands = commands(root, system_env, &selection, &packages, &tests)?;
        let rendered = commands
            .iter()
            .map(CommandSpec::full_command)
            .collect::<Vec<_>>();
        let rendered = rendered
            .join("\n\n")
            .replace(root.to_str().unwrap(), "/workspace");
        insta::assert_snapshot!(rendered, @r"
cd /workspace && \
RUST_BACKTRACE=1 \
cargo llvm-cov clean \
--workspace

cd /workspace && \
RUST_BACKTRACE=1 \
cargo llvm-cov \
--profile ci \
--workspace \
--exclude datafusion-examples \
--features enabled \
--no-report \
--test sqllogictests

cd /workspace && \
RUST_BACKTRACE=1 \
cargo llvm-cov report \
--profile ci \
--codecov \
--package coverage-core \
--output-path target/codecov-slt.json

cd /workspace && \
RUST_BACKTRACE=1 \
cargo llvm-cov \
--profile ci \
--workspace \
--exclude datafusion-examples \
--features enabled \
--no-report \
--lib \
--bins \
--test enabled

cd /workspace && \
RUST_BACKTRACE=1 \
cargo llvm-cov report \
--profile ci \
--codecov \
--package coverage-core \
--output-path target/codecov.json
");
        let (_, tests) = workspace_tests(
            root,
            system_env,
            &strings(&["--workspace", "--features", "enabled"]),
        )?;
        assert_eq!(tests, ["enabled", "excluded"]);
        Ok(())
    }
}
