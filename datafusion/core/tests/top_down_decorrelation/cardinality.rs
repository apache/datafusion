// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use super::*;
use arrow::array::{ArrayRef, Int32Array, RecordBatch};
use datafusion::common::{Constraint, Constraints};
use datafusion::datasource::MemTable;

#[tokio::test]
async fn scalar_lookup_fixes_the_entire_key_per_binding() -> DFResult<()> {
    for enabled in [false, true] {
        let mut config = SessionConfig::new().with_target_partitions(2);
        config.options_mut().optimizer.enable_top_down_decorrelation = enabled;
        let ctx = SessionContext::new_with_config(config);
        let batch = RecordBatch::try_from_iter([(
            "value",
            Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef,
        )])?;
        let table = MemTable::try_new(batch.schema(), vec![vec![batch]])?
            .with_constraints(Constraints::new_unverified(vec![Constraint::Unique(
                vec![0],
            )]));
        ctx.register_table("constrained", Arc::new(table))?;
        let query = |predicate: &str| {
            format!(
                "SELECT (SELECT value FROM constrained WHERE {predicate}) AS v
                 FROM (VALUES (5)) o(x)"
            )
        };
        let error = ctx
            .sql(&query("value = value % o.x"))
            .await?
            .collect()
            .await
            .unwrap_err();
        let expected = if enabled {
            "Scalar subquery returned more than one row"
        } else {
            "return at most one row"
        };
        datafusion::common::assert_contains!(error.to_string(), expected);
        for predicate in ["value = o.x - 3", "o.x - 3 = value", "value = abs(o.x - 3)"] {
            let result = ctx.sql(&query(predicate)).await?.collect().await?;
            datafusion::assert_batches_eq!(
                ["+---+", "| v |", "+---+", "| 2 |", "+---+"],
                &result
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn bounds_contain_the_executed_row_count() -> DFResult<()> {
    let ctx =
        SessionContext::new_with_config(SessionConfig::new().with_target_partitions(2));
    let inputs = [
        "SELECT 1 AS x LIMIT 0",
        "SELECT 1 AS x",
        "VALUES (1), (1), (2), (NULL)",
    ];
    let mut queries = vec![];
    for left in inputs {
        for right in inputs {
            queries.push(format!(
                "SELECT * FROM ({left}) l(x) UNION ALL SELECT * FROM ({right}) r(x)"
            ));
            for kind in ["INNER", "FULL", "LEFT", "RIGHT", "LEFT SEMI", "RIGHT ANTI"] {
                for condition in ["false", "l.x = r.x", "true"] {
                    let side = if kind == "RIGHT ANTI" { "r" } else { "l" };
                    queries.push(format!(
                        "SELECT {side}.* FROM ({left}) l(x) {kind} JOIN ({right}) r(x) ON {condition}"
                    ));
                }
            }
        }
        queries.push(format!("SELECT COUNT(*) FROM ({left}) l(x)"));
        queries.push(format!("SELECT row_number() OVER () FROM ({left}) l(x)"));
        for group in ["x", "GROUPING SETS ((x), (), ())", "ROLLUP(x)", "CUBE(x)"] {
            queries.push(format!(
                "SELECT COUNT(*) FROM ({left}) l(x) GROUP BY {group}"
            ));
        }
        for suffix in ["", "LIMIT 0", "LIMIT 2 OFFSET 1", "OFFSET 1"] {
            queries.push(format!(
                "SELECT DISTINCT x FROM ({left}) l(x) ORDER BY x {suffix}"
            ));
        }
    }
    let mut violations = vec![];
    for sql in queries {
        let frame = ctx.sql(&sql).await?;
        let raw = frame.logical_plan();
        let optimized = frame.clone().into_optimized_plan()?;
        let rows: usize = frame
            .clone()
            .collect()
            .await?
            .iter()
            .map(RecordBatch::num_rows)
            .sum();
        for plan in [raw, &optimized] {
            let (min, max) = (plan.min_rows(), plan.max_rows());
            if rows < min || max.is_some_and(|n| n < rows) {
                violations.push(format!(
                    "{sql} yielded {rows}, bounds {min}..{max:?}\n{}",
                    plan.display_indent()
                ));
            }
        }
    }
    assert!(violations.is_empty(), "{}", violations.join("\n"));
    Ok(())
}

#[tokio::test]
async fn key_comparisons_before_coercion() -> DFResult<()> {
    let ctx = SessionContext::new();
    let high = 1_i64 << 53;
    let batch = RecordBatch::try_from_iter([
        (
            "a",
            Arc::new(Int64Array::from(vec![high, high + 1, high, high])) as ArrayRef,
        ),
        (
            "b",
            Arc::new(Int32Array::from(vec![Some(1), Some(1), None, None])) as ArrayRef,
        ),
    ])?;
    let table = MemTable::try_new(batch.schema(), vec![vec![batch]])?.with_constraints(
        Constraints::new_unverified(vec![Constraint::Unique(vec![0, 1])]),
    );
    ctx.register_table("keys", Arc::new(table))?;
    for (predicate, max, count) in [
        ("a = 9007199254740992 AND b = 1", Some(1), Some(1)),
        (
            "a = 9007199254740992 AND b IS NOT DISTINCT FROM NULL",
            None,
            Some(2),
        ),
        ("a = 9007199254740992::DOUBLE AND b = 1", None, Some(2)),
        ("a = 9007199254740992", None, Some(3)),
        ("a = 9007199254740992 AND b = abs(b)", None, Some(1)),
        ("a = 9007199254740992 AND b = (SELECT b)", None, None),
        (
            "a = 9007199254740992 AND b = CAST(random() AS BIGINT)",
            None,
            None,
        ),
    ] {
        let sql = format!("SELECT * FROM keys WHERE {predicate}");
        let frame = ctx.sql(&sql).await?;
        assert_eq!(frame.logical_plan().max_rows(), max, "{sql}");
        if let Some(count) = count {
            let optimized = frame.clone().into_optimized_plan()?;
            assert_eq!(
                optimized.max_rows(),
                max,
                "{sql}\n{}",
                optimized.display_indent()
            );
            let result = frame.collect().await?;
            assert_eq!(
                result.iter().map(RecordBatch::num_rows).sum::<usize>(),
                count,
                "{sql}"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn scan_fetch_alone_can_return_more_rows() -> DFResult<()> {
    let ctx = SessionContext::new();
    let batch = RecordBatch::try_from_iter([(
        "k",
        Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef,
    )])?;
    let mut plan = ctx.read_batch(batch)?.into_unoptimized_plan();
    let LogicalPlan::TableScan(scan) = &mut plan else {
        panic!("expected a scan")
    };
    scan.fetch = Some(1);
    let upper = plan.max_rows();
    let result = ctx.execute_logical_plan(plan).await?.collect().await?;
    let rows: usize = result.iter().map(RecordBatch::num_rows).sum();
    assert!(
        upper.is_none_or(|max| rows <= max),
        "scan returned {rows} rows, upper bound {upper:?}"
    );
    Ok(())
}
