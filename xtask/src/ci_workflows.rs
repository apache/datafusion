// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Best-effort local workflows. Each job lists existing xtask steps and checks
//! that still need migration. Steps check their prerequisites before execution.
//! The same definitions drive help, explain, and execution; GitHub Actions setup
//! and scheduling are not reproduced.

#![expect(
    clippy::disallowed_types,
    reason = "xtask is a host-only tool with no DataFusion dependencies"
)]

use crate::command::CommandError;
use crate::{Result, ci_steps};
use std::fmt::Write as _;
use std::path::Path;
use std::time::{Duration, Instant};

struct Job {
    name: &'static str,
    /// Arguments after `cargo xtask ci step`, separated by whitespace.
    steps: &'static [&'static str],
    skipped: &'static [(&'static str, &'static str)],
}

struct Workflow {
    name: &'static str,
    jobs: &'static [Job],
}

// Keep job names and migrated steps in .github/workflows/rust.yml order.
const WORKFLOWS: &[Workflow] = &[Workflow {
    name: "rust",
    jobs: &[
        Job {
            name: "linux-build-lib",
            steps: &["check workspace"],
            skipped: &[],
        },
        Job {
            name: "linux-datafusion-common-features",
            steps: &[
                "check datafusion-common default",
                "check datafusion-common no-default",
            ],
            skipped: &[],
        },
        Job {
            name: "linux-datafusion-substrait-features",
            steps: &[
                "check datafusion-substrait default",
                "check datafusion-substrait no-default",
                "check datafusion-substrait physical",
                "check datafusion-substrait protoc",
            ],
            skipped: &[],
        },
        Job {
            name: "linux-datafusion-proto-features",
            steps: &[
                "check datafusion-proto default",
                "check datafusion-proto no-default",
                "check datafusion-proto json",
                "check datafusion-proto parquet",
                "check datafusion-proto avro",
            ],
            skipped: &[],
        },
        Job {
            name: "linux-datafusion-ffi-features",
            steps: &["check datafusion-ffi no-default"],
            skipped: &[],
        },
        Job {
            name: "linux-cargo-check-datafusion",
            steps: &[
                "check datafusion default",
                "check datafusion no-default",
                "check datafusion nested_expressions",
                "check datafusion array_expressions",
                "check datafusion avro",
                "check datafusion backtrace",
                "check datafusion compression",
                "check datafusion crypto_expressions",
                "check datafusion datetime_expressions",
                "check datafusion encoding_expressions",
                "check datafusion force_hash_collisions",
                "check datafusion math_expressions",
                "check datafusion parquet",
                "check datafusion regex_expressions",
                "check datafusion recursive_protection",
                "check datafusion serde",
                "check datafusion sql",
                "check datafusion string_expressions",
                "check datafusion unicode_expressions",
                "check datafusion parquet_encryption",
            ],
            skipped: &[],
        },
        Job {
            name: "linux-cargo-check-datafusion-functions",
            steps: &[
                "check datafusion-functions default",
                "check datafusion-functions no-default",
                "check datafusion-functions crypto_expressions",
                "check datafusion-functions datetime_expressions",
                "check datafusion-functions encoding_expressions",
                "check datafusion-functions math_expressions",
                "check datafusion-functions regex_expressions",
                "check datafusion-functions string_expressions",
                "check datafusion-functions unicode_expressions",
            ],
            skipped: &[],
        },
        Job {
            name: "linux-test",
            steps: &["test workspace", "test slt-coverage"],
            skipped: &[
                ("tracked-file cleanliness", "not yet migrated to xtask"),
                ("untracked-file cleanliness", "not yet migrated to xtask"),
            ],
        },
        Job {
            name: "linux-test-datafusion-cli",
            steps: &["test cli"],
            skipped: &[("tracked-file cleanliness", "not yet migrated to xtask")],
        },
        Job {
            name: "linux-test-example",
            steps: &[],
            skipped: &[(
                "SQL and DataFusion examples; tracked-file cleanliness",
                "not yet migrated to xtask",
            )],
        },
        Job {
            name: "linux-test-doc",
            steps: &["test doctest"],
            skipped: &[("tracked-file cleanliness", "not yet migrated to xtask")],
        },
        Job {
            name: "linux-rustdoc",
            steps: &[],
            skipped: &[("rustdoc checks", "not yet migrated to xtask")],
        },
        Job {
            name: "linux-wasm-pack",
            steps: &[],
            skipped: &[(
                "wasm-pack Firefox and Chrome tests",
                "not yet migrated to xtask",
            )],
        },
        Job {
            name: "verify-benchmark-results",
            steps: &["test benchmark-plan", "test benchmark-sqllogic"],
            skipped: &[("tracked-file cleanliness", "not yet migrated to xtask")],
        },
        Job {
            name: "sqllogictest-postgres",
            steps: &["test postgres"],
            skipped: &[],
        },
        Job {
            name: "sqllogictest-substrait",
            steps: &[
                "test substrait",
                "test substrait-optimized",
                "test unparser",
            ],
            skipped: &[],
        },
        Job {
            name: "macos-aarch64",
            steps: &["test ffi"],
            skipped: &[],
        },
        Job {
            name: "vendor",
            steps: &[],
            skipped: &[(
                "protobuf regeneration and tracked-file cleanliness",
                "not yet migrated to xtask",
            )],
        },
        Job {
            name: "check-fmt",
            steps: &[],
            skipped: &[("Rust formatting", "not yet migrated to xtask")],
        },
        Job {
            name: "check-workflow-tool-installs",
            steps: &[],
            skipped: &[(
                "workflow tool installation policy",
                "not yet migrated to xtask",
            )],
        },
        Job {
            name: "clippy",
            steps: &[],
            skipped: &[("Clippy", "not yet migrated to xtask")],
        },
        Job {
            name: "cargo-toml-formatting-checks",
            steps: &[],
            skipped: &[("Cargo.toml formatting", "not yet migrated to xtask")],
        },
        Job {
            name: "config-docs-check",
            steps: &[],
            skipped: &[(
                "generated config and function documentation",
                "not yet migrated to xtask",
            )],
        },
        Job {
            name: "examples-docs-check",
            steps: &[],
            skipped: &[("generated examples README", "not yet migrated to xtask")],
        },
        Job {
            name: "examples-check-datafusion-crates",
            steps: &[],
            skipped: &[("examples crate dependencies", "not yet migrated to xtask")],
        },
        Job {
            name: "msrv",
            steps: &[],
            skipped: &[(
                "minimum supported Rust version",
                "not yet migrated to xtask",
            )],
        },
        Job {
            name: "depcheck",
            steps: &[],
            skipped: &[("circular dependencies", "not yet migrated to xtask")],
        },
    ],
}];

pub(crate) fn help() -> String {
    let mut help = String::from(
        "CI jobs and workflows:\n  cargo xtask ci job <name> [--explain] [--keep-going]\n  cargo xtask ci workflow <name> [--explain] [--keep-going]\n\n\
         --explain lists workflow jobs or a job's steps without running them.\n\
         --keep-going continues after failures; the final exit status still fails.\n\n\
         Missing declared prerequisites skip a step without failing the workflow.\n\
         Checks not yet migrated to xtask are always skipped.\n\n\
         Available workflows and jobs:\n",
    );
    for workflow in WORKFLOWS {
        writeln!(help, "  {}", workflow.name).ok();
        for job in workflow.jobs {
            let suffix = if job.steps.is_empty() {
                " (skipped)"
            } else {
                ""
            };
            writeln!(help, "    {}{suffix}", job.name).ok();
        }
    }
    help
}

pub(crate) fn run(root: &Path, scope: &str, args: &[String]) -> Result<()> {
    if args.is_empty() || args.iter().any(|arg| ci_steps::is_help_arg(arg)) {
        print!("{}", help());
        return Ok(());
    }
    let name = &args[0];
    let mut explain = false;
    let mut keep_going = false;
    for arg in &args[1..] {
        match arg.as_str() {
            "--explain" => explain = true,
            "--keep-going" => keep_going = true,
            _ => return Err(format!("unknown option `{arg}`\n\n{}", help())),
        }
    }
    let jobs = WORKFLOWS
        .iter()
        .find_map(|workflow| match scope {
            "workflow" if workflow.name == name => Some(workflow.jobs),
            "job" => workflow
                .jobs
                .iter()
                .find(|job| job.name == name)
                .map(std::slice::from_ref),
            _ => None,
        })
        .ok_or_else(|| format!("unknown CI {scope} `{name}`\n\n{}", help()))?;
    if scope == "workflow" && explain {
        print!("{}", workflow_explanation(name, jobs));
        return Ok(());
    }
    if explain {
        for job in jobs {
            print!("{}", job.explanation());
        }
        return Ok(());
    }
    Job::run(jobs, root, keep_going)
}

fn workflow_explanation(name: &str, jobs: &[Job]) -> String {
    let mut explanation = format!("Job list for {name}:\n");
    if let Some(job) = jobs.first() {
        writeln!(
            explanation,
            "Run a job with `cargo xtask ci job {} [--explain]`.\n",
            job.name
        )
        .ok();
    }
    for job in jobs {
        writeln!(explanation, "  {}", job.name).ok();
    }
    explanation
}

impl Job {
    fn explanation(&self) -> String {
        let mut explanation = format!("# Job: {}\n", self.name);
        if let Some(step) = self.steps.first() {
            writeln!(
                explanation,
                "# Explain a step with `cargo ci-step {step} --explain`.\n"
            )
            .ok();
        }
        for step in self.steps {
            writeln!(explanation, "  {step}").ok();
        }
        for (check, reason) in self.skipped {
            writeln!(explanation, "  [SKIP] {check} ({reason})").ok();
        }
        explanation
    }

    fn run(jobs: &[Self], root: &Path, keep_going: bool) -> Result<()> {
        let mut report = Vec::new();
        let (mut passed, mut failed, mut skipped) = (0, 0, 0);
        for job in jobs {
            println!("\n# Job: {}", job.name);
            let job_started = Instant::now();
            let mut steps = String::new();
            for step in job.steps {
                let label = format!("{}: {step}", job.name);
                if failed > 0 && !keep_going {
                    writeln!(steps, "  -- [SKIP] {step} (stopped after failure)").ok();
                    skipped += 1;
                    continue;
                }
                println!("# Step: {step}");
                let args = step
                    .split_ascii_whitespace()
                    .map(str::to_owned)
                    .collect::<Vec<_>>();
                let step_started = Instant::now();
                let result = ci_steps::run(root, &args);
                let elapsed = format_duration(step_started.elapsed());
                match result {
                    Ok(()) => {
                        passed += 1;
                        writeln!(steps, "  -- [PASS {elapsed}] {step}").ok();
                    }
                    Err(CommandError::MissingPrerequisite { reason, .. }) => {
                        skipped += 1;
                        println!("# [SKIP] {label}: {reason}");
                        writeln!(steps, "  -- [SKIP] {step} ({reason})").ok();
                    }
                    Err(error) => {
                        failed += 1;
                        eprintln!("[FAIL {elapsed}] {label}: {error}");
                        writeln!(steps, "  -- [FAIL {elapsed}] {step} ({error})").ok();
                    }
                }
            }
            for (check, reason) in job.skipped {
                println!("# [SKIP] {}: {check}: {reason}", job.name);
                writeln!(steps, "  -- [SKIP] {check} ({reason})").ok();
                skipped += 1;
            }
            report.push(format!(
                "{} {}:\n{}",
                job.name,
                format_duration(job_started.elapsed()),
                steps.trim_end(),
            ));
        }
        println!("\n{}", report.join("\n\n"));
        println!("Summary: {passed} passed, {failed} failed, {skipped} skipped");
        if failed == 0 {
            Ok(())
        } else {
            Err(format!("{failed} CI step(s) failed"))
        }
    }
}

fn format_duration(duration: Duration) -> String {
    let seconds = duration.as_secs();
    if seconds < 60 {
        format!("{seconds}s")
    } else {
        format!("{}min{}s", seconds / 60, seconds % 60)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn explain_workflow() {
        let workflow = &WORKFLOWS[0];
        let actual = workflow_explanation(workflow.name, workflow.jobs);

        insta::assert_snapshot!(actual, @r"
Job list for rust:
Run a job with `cargo xtask ci job linux-build-lib [--explain]`.

  linux-build-lib
  linux-datafusion-common-features
  linux-datafusion-substrait-features
  linux-datafusion-proto-features
  linux-datafusion-ffi-features
  linux-cargo-check-datafusion
  linux-cargo-check-datafusion-functions
  linux-test
  linux-test-datafusion-cli
  linux-test-example
  linux-test-doc
  linux-rustdoc
  linux-wasm-pack
  verify-benchmark-results
  sqllogictest-postgres
  sqllogictest-substrait
  macos-aarch64
  vendor
  check-fmt
  check-workflow-tool-installs
  clippy
  cargo-toml-formatting-checks
  config-docs-check
  examples-docs-check
  examples-check-datafusion-crates
  msrv
  depcheck
");
    }

    #[test]
    fn explain_job() {
        let job = WORKFLOWS[0]
            .jobs
            .iter()
            .find(|job| job.name == "linux-datafusion-common-features")
            .unwrap();
        let actual = job.explanation();

        insta::assert_snapshot!(actual, @r"
# Job: linux-datafusion-common-features
# Explain a step with `cargo ci-step check datafusion-common default --explain`.

  check datafusion-common default
  check datafusion-common no-default
");
    }
}
