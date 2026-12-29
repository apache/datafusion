// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Integration tests for the [`EliminateEmptyUnionChild`] physical optimizer rule.
//! Cases that SQL can express are in `eliminate_empty_union_child.slt`.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{AsArray, Int64Array, RecordBatch};
use arrow::compute::concat_batches;
use arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef};
use arrow::util::pretty::pretty_format_batches;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion_common::config::ConfigOptions;
use datafusion_common::{Result, ScalarValue};
use datafusion_expr::Operator;
use datafusion_functions_aggregate::count::count_udaf;
use datafusion_physical_expr::aggregate::AggregateExprBuilder;
use datafusion_physical_expr::expressions::{BinaryExpr, col, lit};
use datafusion_physical_optimizer::PhysicalOptimizerRule;
use datafusion_physical_optimizer::eliminate_empty_union_child::EliminateEmptyUnionChild;
use datafusion_physical_plan::aggregates::{
    AggregateExec, AggregateMode, PhysicalGroupBy,
};
use datafusion_physical_plan::analyze::AnalyzeExec;
use datafusion_physical_plan::empty::EmptyExec;
use datafusion_physical_plan::filter::FilterExec;
use datafusion_physical_plan::limit::LocalLimitExec;
use datafusion_physical_plan::union::UnionExec;
use datafusion_physical_plan::{ExecutionPlan, collect, displayable};
use insta::assert_snapshot;

/// The empty input can be a bare [`EmptyExec`], or sit under operators that
/// produce no rows without input. The nested union is visited first and is an
/// [`EmptyExec`] by the time the filter above it is checked.
#[tokio::test]
async fn removes_empty_inputs() -> Result<()> {
    let filtered = Arc::new(FilterExec::try_new(
        Arc::new(BinaryExpr::new(
            col("a", &schema())?,
            Operator::Gt,
            lit(0i64),
        )),
        UnionExec::try_new(vec![empty(), empty()])?,
    )?);
    let limited = Arc::new(LocalLimitExec::new(filtered, 10));
    let union = UnionExec::try_new(vec![empty(), data(&[1, 2])?, limited])?;

    let optimized = optimize(&union)?;
    assert_snapshot!(plan_string(&optimized), @"DataSourceExec: partitions=1, partition_sizes=[1]");
    assert_eq!(rows(optimized).await?, rows(union).await?);
    Ok(())
}

#[tokio::test]
async fn keeps_union_of_remaining_inputs() -> Result<()> {
    let union = UnionExec::try_new(vec![data(&[1, 2])?, empty(), data(&[3])?])?;

    let optimized = optimize(&union)?;
    assert_snapshot!(plan_string(&optimized), @r"
    UnionExec
      DataSourceExec: partitions=1, partition_sizes=[1]
      DataSourceExec: partitions=1, partition_sizes=[1]
    ");
    assert_eq!(rows(optimized).await?, rows(union).await?);
    Ok(())
}

/// A nested union with only empty inputs is itself an empty input.
#[tokio::test]
async fn replaces_union_of_empty_inputs() -> Result<()> {
    let nested = UnionExec::try_new(vec![empty(), empty()])?;
    let union = UnionExec::try_new(vec![nested, empty()])?;

    let optimized = optimize(&union)?;
    assert_snapshot!(plan_string(&optimized), @"EmptyExec");
    assert_eq!(optimized.schema(), union.schema());
    assert_eq!(rows(optimized).await?, rows(union).await?);
    Ok(())
}

/// An aggregate has one group when a grouping set has no expression, so it
/// returns a row for an empty input: `count(*)` without `GROUP BY` is 0.
#[tokio::test]
async fn keeps_aggregate_that_counts_an_empty_input() -> Result<()> {
    let no_group_by = PhysicalGroupBy::default();
    let with_empty_grouping_set = PhysicalGroupBy::new(
        vec![(col("a", &schema())?, "a".to_string())],
        vec![(lit(ScalarValue::Int64(None)), "a".to_string())],
        vec![vec![false], vec![true]],
        true,
    );
    let partial = |input| count(AggregateMode::Partial, no_group_by.clone(), input);
    for (empty_input, other_input, expected) in [
        (
            count(AggregateMode::Single, no_group_by.clone(), empty())?,
            count(AggregateMode::Single, no_group_by.clone(), data(&[1, 2])?)?,
            vec![0, 2],
        ),
        (partial(empty())?, partial(data(&[1, 2])?)?, vec![0, 2]),
        (
            count(AggregateMode::Final, no_group_by.clone(), partial(empty())?)?,
            count(
                AggregateMode::Final,
                no_group_by.clone(),
                partial(data(&[1, 2])?)?,
            )?,
            vec![0, 2],
        ),
        // One row per value of `a`, and one for the grouping set without it.
        (
            count(
                AggregateMode::Single,
                with_empty_grouping_set.clone(),
                empty(),
            )?,
            count(
                AggregateMode::Single,
                with_empty_grouping_set,
                data(&[1, 2])?,
            )?,
            vec![0, 1, 1, 2],
        ),
    ] {
        let union = UnionExec::try_new(vec![empty_input, other_input])?;

        let optimized = optimize(&union)?;
        assert_eq!(
            counts(optimized).await?,
            expected,
            "{}",
            plan_string(&union)
        );
    }
    Ok(())
}

#[tokio::test]
async fn removes_grouped_aggregate_over_empty_input() -> Result<()> {
    let group_by =
        PhysicalGroupBy::new_single(vec![(col("a", &schema())?, "a".to_string())]);
    let union = UnionExec::try_new(vec![
        count(AggregateMode::Single, group_by.clone(), empty())?,
        count(AggregateMode::Single, group_by, data(&[1, 1, 2])?)?,
    ])?;

    let optimized = optimize(&union)?;
    assert_snapshot!(plan_string(&optimized), @r"
    AggregateExec: mode=Single, gby=[a@0 as a], aggr=[count]
      DataSourceExec: partitions=1, partition_sizes=[1]
    ");
    assert_eq!(rows(optimized).await?, rows(union).await?);
    Ok(())
}

/// The union takes nullability and metadata from all of its inputs. They must
/// survive the removal of the input that they came from; otherwise the
/// optimizer's schema check fails the query.
#[tokio::test]
async fn keeps_schema_of_removed_input() -> Result<()> {
    let tagged = Arc::new(Schema::new_with_metadata(
        vec![
            Field::new("a", DataType::Int64, true)
                .with_metadata(HashMap::from([("unit".to_string(), "ms".to_string())])),
        ],
        HashMap::from([("source".to_string(), "tagged".to_string())]),
    ));
    let not_null = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&not_null),
        vec![Arc::new(Int64Array::from(vec![1, 2]))],
    )?;
    let union = UnionExec::try_new(vec![
        MemorySourceConfig::try_new_exec(&[vec![batch]], not_null, None)?,
        Arc::new(EmptyExec::new(Arc::clone(&tagged))),
    ])?;
    assert_eq!(union.schema(), tagged);

    let optimized = optimize(&union)?;
    assert_snapshot!(plan_string(&optimized), @r"
    ProjectionExec: expr=[CAST(a@0 AS Int64;N) as a]
      DataSourceExec: partitions=1, partition_sizes=[1]
    ");
    assert_eq!(optimized.schema(), tagged);
    assert_eq!(rows(optimized).await?, rows(union).await?);
    Ok(())
}

/// `EXPLAIN ANALYZE` returns one row with its report for an empty input, and
/// has an unknown effect on cardinality, like every operator by default.
#[tokio::test]
async fn keeps_input_with_unknown_cardinality_effect() -> Result<()> {
    let report = Arc::new(Schema::new(vec![
        Field::new("plan_type", DataType::Utf8, false),
        Field::new("plan", DataType::Utf8, false),
    ]));
    let analyze = || -> Arc<dyn ExecutionPlan> {
        Arc::new(AnalyzeExec::builder(false, false, empty(), Arc::clone(&report)).build())
    };
    let union = UnionExec::try_new(vec![analyze(), analyze()])?;

    let optimized = optimize(&union)?;
    let reports = collect(optimized, Arc::new(Default::default())).await?;
    assert_eq!(reports.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
    Ok(())
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]))
}

fn empty() -> Arc<dyn ExecutionPlan> {
    Arc::new(EmptyExec::new(schema()))
}

fn data(values: &[i64]) -> Result<Arc<dyn ExecutionPlan>> {
    let batch = RecordBatch::try_new(
        schema(),
        vec![Arc::new(Int64Array::from(values.to_vec()))],
    )?;
    Ok(MemorySourceConfig::try_new_exec(
        &[vec![batch]],
        schema(),
        None,
    )?)
}

/// `count(1)` over `input`, grouped by `group_by`.
fn count(
    mode: AggregateMode,
    group_by: PhysicalGroupBy,
    input: Arc<dyn ExecutionPlan>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let count = AggregateExprBuilder::new(count_udaf(), vec![lit(1i64)])
        .schema(schema())
        .alias("count")
        .build()?;
    Ok(Arc::new(AggregateExec::try_new(
        mode,
        group_by,
        vec![Arc::new(count)],
        vec![None],
        input,
        schema(),
    )?))
}

/// The last column of `plan`, which holds the counts, sorted.
async fn counts(plan: Arc<dyn ExecutionPlan>) -> Result<Vec<i64>> {
    let batches = collect(plan, Arc::new(Default::default())).await?;
    let mut counts = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(batch.num_columns() - 1)
                .as_primitive::<Int64Type>()
                .values()
                .to_vec()
        })
        .collect::<Vec<_>>();
    counts.sort_unstable();
    Ok(counts)
}

fn optimize(plan: &Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    EliminateEmptyUnionChild::new().optimize(Arc::clone(plan), &ConfigOptions::new())
}

fn plan_string(plan: &Arc<dyn ExecutionPlan>) -> String {
    displayable(plan.as_ref()).indent(true).to_string()
}

/// The rows of `plan` as sorted text, so that the order of the union's inputs
/// does not matter.
async fn rows(plan: Arc<dyn ExecutionPlan>) -> Result<Vec<String>> {
    let schema = plan.schema();
    let batches = collect(plan, Arc::new(Default::default())).await?;
    let mut rows = pretty_format_batches(&[concat_batches(&schema, &batches)?])?
        .to_string()
        .lines()
        .map(str::to_string)
        .collect::<Vec<_>>();
    rows.sort_unstable();
    Ok(rows)
}
