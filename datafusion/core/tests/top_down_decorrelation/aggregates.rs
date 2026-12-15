// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use super::*;
use arrow::array::{ArrayRef, RecordBatch};
use datafusion::functions_aggregate::expr_fn::count;
use datafusion::logical_expr::{Accumulator, LogicalPlanBuilder, Subquery, create_udaf};
use std::sync::atomic::{AtomicUsize, Ordering};

fn enabled() -> SessionContext {
    let mut config = SessionConfig::new().with_target_partitions(2);
    config.options_mut().optimizer.enable_top_down_decorrelation = true;
    SessionContext::new_with_config(config)
}

async fn run(ctx: &SessionContext, sql: &str) -> DFResult<Vec<RecordBatch>> {
    ctx.sql(sql).await?.collect().await
}

#[tokio::test]
async fn grouping_budget_ignores_two_captures_and_preserves_occurrences() -> DFResult<()>
{
    let ctx = enabled();
    let sql = |width, empties, correlated| {
        let keys = (0..width)
            .map(|n| format!("c{n}"))
            .collect::<Vec<_>>()
            .join(",");
        let values = (0..width)
            .map(|n| n.to_string())
            .collect::<Vec<_>>()
            .join(",");
        let sets = std::iter::repeat_n(", ()", empties).collect::<String>();
        let last = width - 1;
        let filter = if correlated {
            "WHERE i.c0 = o.a AND i.c1 = o.b"
        } else {
            ""
        };
        let aggregate = format!(
            "SELECT GROUPING(c0) AS g, GROUPING(c{last}) AS h, COUNT(*) AS n, c0, c{last}
             FROM (VALUES ({values})) i({keys}) {filter}
             GROUP BY GROUPING SETS (({keys}){sets})"
        );
        if correlated {
            format!(
                "SELECT o.id, s.* FROM (VALUES (1,0,1),(2,0,2),(3,0,1),(4,NULL,1)) o(id,a,b)
                 CROSS JOIN LATERAL ({aggregate}) s"
            )
        } else {
            aggregate
        }
    };
    let admitted = sql(63, 2, true);
    let state = ctx.state();
    let raw = state.create_logical_plan(&admitted).await?;
    let analyzed =
        state
            .analyzer()
            .execute_and_check(raw, state.config_options(), |_, _| {})?;
    assert!(
        analyzed.exists(|node| Ok(matches!(node, LogicalPlan::Aggregate(aggregate)
        if aggregate.group_expr.len() == 65)))?
    );
    let rows = run(&ctx, &admitted).await?;
    let mut actual = Vec::new();
    for batch in &rows {
        for row in 0..batch.num_rows() {
            actual.push(
                batch
                    .columns()
                    .iter()
                    .map(|column| {
                        ScalarValue::try_from_array(column, row)
                            .map(|value| value.to_string())
                    })
                    .collect::<DFResult<Vec<_>>>()?,
            );
        }
    }
    actual.sort();
    assert_eq!(
        actual,
        [
            ["1", "0", "0", "1", "0", "62"],
            ["1", "1", "1", "1", "NULL", "NULL"],
            ["1", "1", "1", "1", "NULL", "NULL"],
            ["2", "1", "1", "0", "NULL", "NULL"],
            ["2", "1", "1", "0", "NULL", "NULL"],
            ["3", "0", "0", "1", "0", "62"],
            ["3", "1", "1", "1", "NULL", "NULL"],
            ["3", "1", "1", "1", "NULL", "NULL"],
            ["4", "1", "1", "0", "NULL", "NULL"],
            ["4", "1", "1", "0", "NULL", "NULL"],
        ]
    );
    assert_eq!(
        run(&ctx, &sql(63, 2, false))
            .await?
            .iter()
            .map(RecordBatch::num_rows)
            .sum::<usize>(),
        3
    );
    for (width, empties) in [(64, 2), (63, 3)] {
        for correlated in [false, true] {
            let error = run(&ctx, &sql(width, empties, correlated))
                .await
                .unwrap_err();
            let expected = format!(
                "Grouping sets with {width} columns and a maximum duplicate ordinal of {} require 65 bits, which exceeds 64",
                empties - 1,
            );
            assert!(error.to_string().contains(&expected), "{error}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn raw_aggregate_stays_in_the_scope_where_it_was_constructed() -> DFResult<()> {
    let ctx = enabled();
    let outer = ctx
        .sql("SELECT * FROM (VALUES (1), (NULL), (2)) o(k)")
        .await?
        .into_unoptimized_plan();
    let field = Arc::clone(outer.schema().qualified_field(0).1);
    let capture = LogicalExpr::OuterReferenceColumn(field, Column::new(Some("o"), "k"));
    let inner = LogicalPlanBuilder::empty(true)
        .aggregate(Vec::<LogicalExpr>::new(), vec![count(capture.clone())])?
        .build()?;
    let inner = LogicalExpr::ScalarSubquery(Subquery {
        subquery: Arc::new(inner),
        outer_ref_columns: vec![capture],
        spans: Default::default(),
    });
    let plan = LogicalPlanBuilder::from(outer)
        .project(vec![inner.alias("n")])?
        .build()?;
    let rows = ctx.execute_logical_plan(plan).await?.collect().await?;
    datafusion::assert_batches_sorted_eq!(
        [
            "+---+", "| n |", "+---+", "| 0 |", "| 1 |", "| 1 |", "+---+"
        ],
        &rows
    );
    Ok(())
}

#[derive(Debug, Default)]
struct EmptyAware {
    rows: i64,
}

impl Accumulator for EmptyAware {
    fn update_batch(&mut self, values: &[ArrayRef]) -> DFResult<()> {
        self.rows += values[0].len() as i64;
        Ok(())
    }
    fn evaluate(&mut self) -> DFResult<ScalarValue> {
        Ok(ScalarValue::from(if self.rows == 0 {
            42
        } else {
            self.rows
        }))
    }
    fn size(&self) -> usize {
        size_of::<Self>()
    }
    fn state(&mut self) -> DFResult<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::from(self.rows)])
    }
    fn merge_batch(&mut self, states: &[ArrayRef]) -> DFResult<()> {
        let counts = states[0].as_any().downcast_ref::<Int64Array>().unwrap();
        self.rows += counts.iter().flatten().sum::<i64>();
        Ok(())
    }
}

#[tokio::test]
async fn empty_accumulator_differs_from_one_real_null_row() -> DFResult<()> {
    let ctx = enabled();
    ctx.register_udaf(create_udaf(
        "empty_aware",
        vec![DataType::Int64],
        Arc::new(DataType::Int64),
        Volatility::Immutable,
        Arc::new(|_| Ok(Box::<EmptyAware>::default())),
        Arc::new(vec![DataType::Int64]),
    ));
    let rows = run(
        &ctx,
        "SELECT o.k, s.n FROM (VALUES (1), (2)) o(k)
         CROSS JOIN LATERAL (
             SELECT empty_aware(i.v) AS n
             FROM (VALUES (1, CAST(NULL AS BIGINT))) i(k, v)
             WHERE i.k = o.k GROUP BY GROUPING SETS ((), ())
         ) s",
    )
    .await?;
    datafusion::assert_batches_sorted_eq!(
        [
            "+---+----+",
            "| k | n  |",
            "+---+----+",
            "| 1 | 1  |",
            "| 1 | 1  |",
            "| 2 | 42 |",
            "| 2 | 42 |",
            "+---+----+",
        ],
        &rows
    );
    Ok(())
}

#[tokio::test]
async fn volatile_aggregate_arguments_run_once_per_matched_row_and_occurrence()
-> DFResult<()> {
    let ctx = enabled();
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&calls);
    ctx.register_udf(create_udf(
        "record_argument",
        vec![DataType::Int64],
        DataType::Int64,
        Volatility::Volatile,
        Arc::new(move |args| {
            let n = match &args[0] {
                ColumnarValue::Array(array) => array.len(),
                ColumnarValue::Scalar(_) => 1,
            };
            observed.fetch_add(n, Ordering::Relaxed);
            Ok(args[0].clone())
        }),
    ));
    let rows = run(
        &ctx,
        "SELECT o.k, (SELECT SUM(subtotal) FROM (
                        SELECT SUM(record_argument(i.v)) AS subtotal
                        FROM (VALUES (1, 5), (1, 7)) i(k,v)
                        WHERE i.k = o.k GROUP BY ROLLUP(i.k)
                     ) sums) AS s
         FROM (VALUES (1), (1), (2)) o(k)",
    )
    .await?;
    datafusion::assert_batches_sorted_eq!(
        [
            "+---+----+",
            "| k | s  |",
            "+---+----+",
            "| 1 | 24 |",
            "| 1 | 24 |",
            "| 2 |    |",
            "+---+----+"
        ],
        &rows
    );
    assert_eq!(calls.load(Ordering::Relaxed), 4);
    Ok(())
}
