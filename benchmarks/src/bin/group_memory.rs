// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::{num::NonZeroUsize, path::PathBuf, sync::Arc};

use clap::Parser;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use datafusion::error::Result;
use datafusion::execution::memory_pool::{
    GreedyMemoryPool, MemoryPool, PeakRecordingPool, UnboundedMemoryPool,
};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::display::DisplayableExecutionPlan;
use datafusion::physical_plan::{
    ExecutionPlan, ExecutionPlanProperties, collect, displayable,
};
use datafusion::prelude::{ParquetReadOptions, SessionConfig, SessionContext};
use datafusion_common::instant::Instant;

#[derive(Debug, Parser)]
#[command(about = "Run a ClickBench aggregate-memory query")]
struct Args {
    /// Hits Parquet file or directory
    hits: String,
    /// SQL file to execute against hits
    query: PathBuf,
    /// Target partitions and Tokio runtime concurrency
    #[arg(long, default_value = "1")]
    partitions: NonZeroUsize,
    /// Memory-pool limit in bytes (unbounded if omitted)
    #[arg(long)]
    memory_limit_bytes: Option<NonZeroUsize>,
    /// Execute once without warmup or timing and print detailed diagnostics
    #[arg(long)]
    verify: bool,
}

fn print_plan_details(plan: &dyn ExecutionPlan, path: &str, verify: bool) {
    if let Some(metrics) = plan.metrics() {
        let skipped = metrics
            .sum_by_name("skipped_aggregation_rows")
            .map(|value| value.as_usize());
        println!(
            "node path={path} name={} output_rows={:?} skipped_aggregation_rows={skipped:?} spill_count={:?} spilled_rows={:?} spilled_bytes={:?}",
            plan.name(),
            metrics.output_rows(),
            metrics.spill_count(),
            metrics.spilled_rows(),
            metrics.spilled_bytes()
        );
        if verify {
            for metric in metrics.iter() {
                println!("node_metric path={path} {metric}");
            }
        }
    } else {
        println!("node path={path} name={} metrics=unavailable", plan.name());
    }
    if verify && let Some(agg) = plan.downcast_ref::<AggregateExec>() {
        println!(
            "aggregate path={path} mode={:?} group_clustering_mode={:?}",
            agg.mode(),
            agg.group_clustering_mode()
        );
        for (index, expr) in agg.aggr_expr().iter().enumerate() {
            let arguments: Vec<_> = expr
                .expressions()
                .iter()
                .map(|arg| arg.to_string())
                .collect();
            let order_by: Vec<_> = expr
                .order_bys()
                .iter()
                .map(|sort| sort.to_string())
                .collect();
            let filter = agg
                .filter_expr()
                .get(index)
                .and_then(|filter| filter.as_ref())
                .map(|filter| filter.to_string());
            println!(
                "aggregate_expr path={path} index={index} name={:?} function={:?} arguments={arguments:?} order_by={order_by:?} filter={filter:?} distinct={} ignore_nulls={} groups_accumulator_supported={}",
                expr.name(),
                expr.fun().name(),
                expr.is_distinct(),
                expr.ignore_nulls(),
                expr.groups_accumulator_supported()
            );
        }
    }
    for (index, child) in plan.children().iter().enumerate() {
        print_plan_details(child.as_ref(), &format!("{path}.{index}"), verify);
    }
}

fn print_results(plan: &dyn ExecutionPlan, batches: &[RecordBatch]) -> Result<()> {
    const MAX_RESULT_ROWS: usize = 100;
    let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    println!("result_rows={rows}");
    if rows > MAX_RESULT_ROWS {
        println!("result=not_printed row_limit={MAX_RESULT_ROWS}");
        return Ok(());
    }
    for (index, field) in plan.schema().fields().iter().enumerate() {
        println!(
            "result_column index={index} name={:?} type={}",
            field.name(),
            field.data_type()
        );
    }
    let options = FormatOptions::default();
    let mut result_row = 0;
    for batch in batches {
        let formatters = batch
            .columns()
            .iter()
            .map(|array| ArrayFormatter::try_new(array.as_ref(), &options))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        for row in 0..batch.num_rows() {
            for (column, formatter) in formatters.iter().enumerate() {
                if batch.column(column).is_null(row) {
                    println!("result_value row={result_row} column={column} value=NULL");
                } else {
                    let value = formatter.value(row).try_to_string()?;
                    println!(
                        "result_value row={result_row} column={column} value={value:?}"
                    );
                }
            }
            result_row += 1;
        }
    }
    Ok(())
}

async fn run_query(
    ctx: &SessionContext,
    sql: &str,
    pool: &PeakRecordingPool,
    phase: &str,
    verify: bool,
) -> Result<()> {
    pool.reset_peak();
    let start = (phase == "measure").then(Instant::now);
    let frame = ctx.sql(sql).await?;
    let task_ctx = Arc::new(frame.task_ctx());
    let mut plan = frame.create_physical_plan().await?;
    if plan.output_partitioning().partition_count() > 1 {
        plan = Arc::new(CoalescePartitionsExec::new(plan));
    }
    let result = collect(Arc::clone(&plan), task_ctx).await;
    let elapsed_ns = start.map(|start| start.elapsed().as_nanos());
    let peak_reserved_bytes = pool.peak_reserved();
    let reserved_after_bytes = pool.reserved();

    if phase == "warmup" && result.is_ok() {
        println!("phase=warmup status=ok");
        return Ok(());
    }
    println!(
        "phase={phase} status={}",
        if result.is_ok() { "ok" } else { "error" }
    );
    if let Some(elapsed_ns) = elapsed_ns {
        println!("phase={phase} elapsed_ns={elapsed_ns}");
    }
    println!(
        "phase={phase} pool_peak_reserved_bytes={peak_reserved_bytes} pool_reserved_after_bytes={reserved_after_bytes}"
    );
    println!(
        "physical_plan:\n{}",
        displayable(plan.as_ref()).indent(false)
    );
    if verify {
        println!(
            "physical_plan_with_full_metrics:\n{}",
            DisplayableExecutionPlan::with_full_metrics(plan.as_ref()).indent(false)
        );
    }
    print_plan_details(plan.as_ref(), "0", verify);
    print_results(plan.as_ref(), &result?)
}

async fn run(args: Args, pool: &Arc<PeakRecordingPool>) -> Result<()> {
    let sql = std::fs::read_to_string(&args.query)?;
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(pool) as Arc<dyn MemoryPool>)
        .build_arc()?;
    let config = SessionConfig::new()
        .with_target_partitions(args.partitions.get())
        .set_bool("datafusion.execution.parquet.binary_as_string", true);
    let ctx = SessionContext::new_with_config_rt(config, runtime);
    ctx.register_parquet("hits", &args.hits, ParquetReadOptions::default())
        .await?;
    println!(
        "hits={:?} query={:?} target_partitions={} memory_limit_bytes={:?} memory_pool={} parquet.binary_as_string=true",
        args.hits,
        args.query.to_string_lossy(),
        args.partitions,
        args.memory_limit_bytes.map(NonZeroUsize::get),
        if args.memory_limit_bytes.is_some() {
            "greedy"
        } else {
            "unbounded"
        }
    );
    println!("pool_metrics_scope=tracked_reservations_only peak_rss=unavailable");
    if args.verify {
        run_query(&ctx, &sql, pool, "verify", true).await?;
    } else {
        run_query(&ctx, &sql, pool, "warmup", false).await?;
        run_query(&ctx, &sql, pool, "measure", false).await?;
    }
    Ok(())
}

fn main() -> Result<()> {
    let args = Args::parse();
    let base_pool: Arc<dyn MemoryPool> = match args.memory_limit_bytes {
        Some(limit) => Arc::new(GreedyMemoryPool::new(limit.get())),
        None => Arc::new(UnboundedMemoryPool::default()),
    };
    let pool = Arc::new(PeakRecordingPool::new(base_pool));
    let runtime = if args.partitions.get() == 1 {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
    } else {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(args.partitions.get())
            .enable_all()
            .build()?
    };
    let result = runtime.block_on(run(args, &pool));
    drop(runtime);
    println!("pool_reserved_after_shutdown_bytes={}", pool.reserved());
    result
}
