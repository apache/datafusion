// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use super::*;
use arrow::array::{ArrayRef, Float64Array, RecordBatch, StringArray};

#[tokio::test]
async fn dependent_count_matches_null_keys_and_duplicate_rows() -> DFResult<()> {
    use arrow::array::AsArray;
    use arrow::datatypes::Int64Type;

    let mut config = SessionConfig::new().with_target_partitions(3);
    config.options_mut().optimizer.enable_top_down_decorrelation = true;
    let ctx = SessionContext::new_with_config(config);
    for source in [
        "generate_series(-1, 1) t(v)",
        "(SELECT coalesce(a,b) FROM (VALUES (-1), (0)) l(a)
          FULL JOIN (VALUES (1)) r(b) ON a = b) t(v)",
    ] {
        for (operation, expected) in [
            ("", [1, 2, 2, 0]),
            ("INTERSECT ALL VALUES (NULL), (1)", [1, 1, 1, 0]),
            ("EXCEPT ALL VALUES (NULL), (1)", [0, 1, 1, 0]),
        ] {
            let sql = format!(
                "SELECT (SELECT count(*) FROM (
                    SELECT nullif(abs(v), 0) AS k FROM {source} {operation}
                ) i WHERE i.k IS NOT DISTINCT FROM o.x) AS n
                FROM (VALUES (NULL), (1), (1), (2)) o(x) ORDER BY x NULLS FIRST"
            );
            let rows = ctx.sql(&sql).await?.collect().await?;
            let counts = rows
                .iter()
                .flat_map(|batch| batch.column(0).as_primitive::<Int64Type>().iter())
                .collect::<Vec<_>>();
            assert_eq!(counts, expected.map(Some), "{sql}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn dataframe_set_all_uses_float_equality_and_keeps_left_payload() -> DFResult<()> {
    let a = f64::from_bits(0x7ff8_0000_0000_0001);
    let b = f64::from_bits(0x7ff8_0000_0000_0002);
    let batch = |name: &str, values: Vec<Option<f64>>, groups: Vec<&str>| {
        RecordBatch::try_from_iter([
            (name, Arc::new(Float64Array::from(values)) as ArrayRef),
            ("g", Arc::new(StringArray::from(groups)) as ArrayRef),
        ])
    };

    for enabled in [false, true] {
        let mut config = SessionConfig::new().with_target_partitions(4);
        config.options_mut().optimizer.enable_top_down_decorrelation = enabled;
        let ctx = SessionContext::new_with_config(config);
        let left = ctx.read_batch(batch(
            "v",
            vec![
                Some(-0.0),
                Some(-0.0),
                Some(0.0),
                Some(a),
                Some(a),
                Some(b),
                None,
                None,
                Some(0.0),
            ],
            vec!["x", "x", "y", "x", "x", "x", "x", "x", "z"],
        )?)?;
        let right = ctx.read_batch(batch(
            "w",
            vec![Some(0.0), Some(a), Some(b), None, Some(-0.0), Some(-0.0)],
            vec!["x", "x", "y", "x", "y", "y"],
        )?)?;
        for (df, mut expected) in [
            (
                left.clone().intersect(right.clone())?,
                vec![
                    (Some((-0.0_f64).to_bits()), "x"),
                    (Some(0), "y"),
                    (Some(a.to_bits()), "x"),
                    (None, "x"),
                ],
            ),
            (
                left.except(right)?,
                vec![
                    (Some((-0.0_f64).to_bits()), "x"),
                    (Some(a.to_bits()), "x"),
                    (Some(b.to_bits()), "x"),
                    (None, "x"),
                    (Some(0), "z"),
                ],
            ),
        ] {
            assert_eq!(df.schema().field(0).name(), "v");
            let mut actual = Vec::new();
            for batch in df.collect().await? {
                let floats = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();
                let groups = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                actual.extend(floats.iter().zip(groups.iter()).map(|(value, group)| {
                    (value.map(f64::to_bits), group.unwrap().to_owned())
                }));
            }
            actual.sort();
            expected.sort();
            assert_eq!(
                actual,
                expected
                    .into_iter()
                    .map(|(v, g)| (v, g.to_owned()))
                    .collect::<Vec<_>>()
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn lateral_distinct_keeps_one_row_per_binding_from_bounded_tables() -> DFResult<()>
{
    let mut config = SessionConfig::new();
    config.options_mut().optimizer.enable_top_down_decorrelation = true;
    let ctx = SessionContext::new_with_config(config);
    for ddl in [
        "CREATE TABLE po (k INT)",
        "INSERT INTO po VALUES (0), (5)",
        "CREATE TABLE pb (x INT, y INT)",
        "INSERT INTO pb VALUES (1, 1), (1, 2), (2, 3)",
    ] {
        ctx.sql(ddl).await?.collect().await?;
    }
    let frame = ctx
        .sql(
            "SELECT po.k, s.x FROM po, LATERAL
         (SELECT DISTINCT pb.x FROM pb WHERE pb.y > po.k) AS s
         ORDER BY po.k, s.x",
        )
        .await?;
    let raw = frame.logical_plan();
    let state = ctx.state();
    let analyzed = state.analyzer().execute_and_check(
        raw.clone(),
        state.config_options(),
        |_, _| {},
    )?;
    assert!(analyzed.exists(|plan| Ok(matches!(plan, LogicalPlan::MaterializedCte(_))))?);
    datafusion::assert_batches_eq!(
        &[
            "+---+---+",
            "| k | x |",
            "+---+---+",
            "| 0 | 1 |",
            "| 0 | 2 |",
            "+---+---+",
        ],
        &frame.collect().await?
    );
    Ok(())
}

#[tokio::test]
async fn set_all_requires_a_unique_left_key() -> DFResult<()> {
    let full_join = "(VALUES (1)) a(x) FULL OUTER JOIN (VALUES (2)) b(y) ON x = y";
    for enabled in [false, true] {
        let mut config = SessionConfig::new();
        config.options_mut().optimizer.enable_top_down_decorrelation = enabled;
        let ctx = SessionContext::new_with_config(config);
        for source in [
            full_join,
            "(VALUES (1)) v(x) GROUP BY GROUPING SETS ((x), ())",
            "(VALUES (1), (2)) v(x)",
        ] {
            let mut counts = Vec::new();
            for op in ["INTERSECT ALL", "EXCEPT ALL"] {
                let sql = format!("SELECT 7 AS k FROM {source} {op} SELECT 7 AS k");
                counts.push(ctx.sql(&sql).await?.count().await?);
            }
            assert_eq!(counts, [1, 1], "{source}, enabled={enabled}");
        }
        let singleton = ctx
            .sql(
                "(SELECT -0.0 FROM (VALUES (1), (2)) v(x) LIMIT 1)
                 INTERSECT ALL SELECT 0.0",
            )
            .await?;
        let plan = singleton.clone().into_optimized_plan()?;
        assert!(!plan.exists(|node| Ok(matches!(node, LogicalPlan::Window(_))))?);
        assert_eq!(singleton.count().await?, 1);

        for op in ["INTERSECT ALL", "EXCEPT ALL"] {
            let sql = format!(
                "SELECT o.i, (SELECT count(*) FROM (
                    SELECT 7 AS k FROM {full_join} {op} SELECT 7 AS k
                ) s WHERE s.k = o.i) AS n
                FROM (VALUES (7), (8)) o(i) ORDER BY o.i"
            );
            datafusion::assert_batches_eq!(
                &[
                    "+---+---+",
                    "| i | n |",
                    "+---+---+",
                    "| 7 | 1 |",
                    "| 8 | 0 |",
                    "+---+---+"
                ],
                &ctx.sql(&sql).await?.collect().await?
            );

            let sql = format!(
                "SELECT o.i, (SELECT count(*) FROM (
                    SELECT 7 AS k FROM {full_join} WHERE o.i = 1 {op} SELECT 7 AS k
                ) s) AS n
                FROM (VALUES (1), (2)) o(i) ORDER BY o.i"
            );
            let result = ctx.sql(&sql).await?.collect().await;
            if enabled {
                datafusion::assert_batches_eq!(
                    &[
                        "+---+---+",
                        "| i | n |",
                        "+---+---+",
                        "| 1 | 1 |",
                        "| 2 | 0 |",
                        "+---+---+"
                    ],
                    &result?
                );
            } else {
                let error = result.unwrap_err();
                assert!(
                    matches!(error.find_root(), DataFusionError::NotImplemented(message)
                    if message.contains("requires per-binding set planning")),
                    "{error}"
                );
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn set_all_keeps_correlated_membership_consumers_in_both_modes() -> DFResult<()> {
    for enabled in [false, true] {
        let mut config = SessionConfig::new();
        config.options_mut().optimizer.enable_top_down_decorrelation = enabled;
        let ctx = SessionContext::new_with_config(config);
        let subquery = |op| {
            let left = if op == "INTERSECT" {
                "(1), (1), (2)"
            } else {
                "(1), (2)"
            };
            format!(
                "SELECT i.k FROM (VALUES {left}) i(k) WHERE i.k = o.k {op} ALL SELECT 1"
            )
        };
        let outer = "(VALUES (1), (2)) o(k)";
        for (query, expected) in [
            (
                format!(
                    "SELECT k FROM {outer} WHERE EXISTS ({})",
                    subquery("INTERSECT")
                ),
                "1",
            ),
            (
                format!(
                    "SELECT k FROM {outer} WHERE EXISTS ({} LIMIT 1)",
                    subquery("INTERSECT")
                ),
                "1",
            ),
            (
                format!(
                    "SELECT k FROM {outer} WHERE EXISTS (
                        SELECT 1 FROM ({} ORDER BY k LIMIT 1) s
                    )",
                    subquery("INTERSECT")
                ),
                "1",
            ),
            (
                format!(
                    "SELECT k FROM {outer} WHERE EXISTS ({})",
                    subquery("EXCEPT")
                ),
                "2",
            ),
            (
                format!(
                    "SELECT k FROM {outer} WHERE k IN ({})",
                    subquery("INTERSECT")
                ),
                "1",
            ),
            (
                format!(
                    "SELECT k FROM {outer} WHERE k IN (
                        SELECT s.k FROM ({}) s
                    )",
                    subquery("INTERSECT")
                ),
                "1",
            ),
        ] {
            let batches = ctx.sql(&query).await?.collect().await?;
            datafusion::assert_batches_eq!(
                &[
                    "+---+",
                    "| k |",
                    "+---+",
                    &format!("| {expected} |"),
                    "+---+"
                ],
                &batches
            );
        }
        let query = format!(
            "SELECT k FROM {outer} WHERE EXISTS ({} LIMIT 1 OFFSET 1)",
            subquery("INTERSECT")
        );
        let result = ctx.sql(&query).await?.collect().await;
        if enabled {
            assert_eq!(result?.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
        } else {
            datafusion::common::assert_contains!(
                result.unwrap_err().to_string(),
                "requires per-binding set planning"
            );
        }
        let batches = ctx.sql(&format!(
            "SELECT k, (SELECT 1 WHERE o.k = 1 INTERSECT ALL SELECT 1) AS x FROM {outer} ORDER BY k"
        )).await?.collect().await?;
        datafusion::assert_batches_eq!(
            &[
                "+---+---+",
                "| k | x |",
                "+---+---+",
                "| 1 | 1 |",
                "| 2 |   |",
                "+---+---+"
            ],
            &batches
        );
    }
    Ok(())
}

#[tokio::test]
async fn set_membership_does_not_lower_through_top_n() -> DFResult<()> {
    let query = "SELECT o.k FROM (VALUES (1), (2)) o(k) WHERE 20 IN (
        SELECT l.v FROM (VALUES (1, 10), (1, 10), (1, 20)) l(k, v)
        WHERE l.k = o.k
        INTERSECT ALL SELECT r.v FROM (VALUES (10), (20)) r(v)
        ORDER BY v LIMIT 2
    )";
    for enabled in [false, true] {
        let mut config = SessionConfig::new();
        config.options_mut().optimizer.enable_top_down_decorrelation = enabled;
        let ctx = SessionContext::new_with_config(config);
        let result = ctx.sql(query).await?.collect().await;
        if enabled {
            datafusion::assert_batches_eq!(
                &["+---+", "| k |", "+---+", "| 1 |", "+---+"],
                &result?
            );
        } else {
            datafusion::common::assert_contains!(
                result.unwrap_err().to_string(),
                "requires per-binding set planning"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn series_keys_do_not_change_scalar_cardinality() -> DFResult<()> {
    for enabled in [false, true] {
        let mut config = SessionConfig::new();
        config.options_mut().optimizer.enable_top_down_decorrelation = enabled;
        let ctx = SessionContext::new_with_config(config);
        for source in ["(VALUES (1), (2), (3)) t(value)", "generate_series(1, 3)"] {
            let sql = format!(
                "SELECT (SELECT value FROM {source} WHERE value = value % o.x)
                 FROM (VALUES (5)) o(x)"
            );
            let error = ctx.sql(&sql).await?.collect().await.unwrap_err();
            let expected = if enabled {
                "Scalar subquery returned more than one row"
            } else {
                "Correlated scalar subquery must be aggregated to return at most one row"
            };
            datafusion::common::assert_contains!(error.to_string(), expected);
        }
    }
    Ok(())
}

#[tokio::test]
async fn series_computed_key_evaluation() -> DFResult<()> {
    let ctx = SessionContext::new();
    for source in ["(VALUES (1), (2), (3)) t(value)", "generate_series(1, 3)"] {
        let keys = format!("SELECT value AS k, 10 / (value - 2) AS p FROM {source}");
        let grouped = ctx.sql(&keys).await?.aggregate(vec![col("k")], vec![])?;
        assert_eq!(grouped.schema().field_names(), ["k"]);
        assert_eq!(grouped.count().await?, 3);

        for clause in ["GROUP BY k, p", "ORDER BY k, p"] {
            let sql = format!("SELECT k FROM ({keys}) t {clause}");
            let error = ctx.sql(&sql).await?.collect().await.unwrap_err();
            datafusion::common::assert_contains!(error.to_string(), "Divide by zero");
        }
    }
    Ok(())
}

#[tokio::test]
async fn set_all_uses_provider_uniqueness_only_for_compared_keys() -> DFResult<()> {
    use datafusion::common::{Constraint, Constraints};
    use datafusion::datasource::MemTable;

    let mut config = SessionConfig::new();
    config.options_mut().optimizer.enable_top_down_decorrelation = true;
    let ctx = SessionContext::new_with_config(config);
    let batch = RecordBatch::try_from_iter([(
        "k",
        Arc::new(Int64Array::from(vec![None, None, Some(1)])) as ArrayRef,
    )])?;
    let table = MemTable::try_new(batch.schema(), vec![vec![batch]])?.with_constraints(
        Constraints::new_unverified(vec![Constraint::Unique(vec![0])]),
    );
    ctx.register_table("nullable_keys", Arc::new(table))?;
    for (sql, expected, needs_occurrences) in [
        (
            "SELECT k FROM (
                SELECT value AS k FROM generate_series(1, 3)
                INTERSECT ALL SELECT * FROM (VALUES (2), (2), (3)) r(k)
            ) s ORDER BY k",
            vec![Some(2), Some(3)],
            false,
        ),
        (
            "SELECT k FROM (
                SELECT g.x AS k FROM (SELECT value AS x FROM generate_series(3, 1, -1)) g
                EXCEPT ALL SELECT 2
            ) s ORDER BY k",
            vec![Some(1), Some(3)],
            false,
        ),
        (
            "SELECT k FROM (
                SELECT value % 2 AS k FROM generate_series(1, 4) EXCEPT ALL SELECT 0
            ) s ORDER BY k",
            vec![Some(0), Some(1), Some(1)],
            true,
        ),
        (
            "SELECT k FROM (SELECT k FROM nullable_keys
                EXCEPT ALL SELECT CAST(NULL AS BIGINT)
            ) s ORDER BY k NULLS FIRST",
            vec![None, Some(1)],
            true,
        ),
    ] {
        let frame = ctx.sql(sql).await?;
        let plan = frame.clone().into_optimized_plan()?;
        assert_eq!(
            plan.exists(|node| Ok(matches!(node, LogicalPlan::Window(_))))?,
            needs_occurrences,
            "{}",
            plan.display_indent(),
        );
        let batches = frame.collect().await?;
        let actual = batches
            .iter()
            .flat_map(|batch| {
                (0..batch.num_rows())
                    .map(|row| ScalarValue::try_from_array(batch.column(0), row))
            })
            .collect::<DFResult<Vec<_>>>()?;
        assert_eq!(
            actual,
            expected
                .into_iter()
                .map(ScalarValue::Int64)
                .collect::<Vec<_>>()
        );
    }
    Ok(())
}

#[tokio::test]
async fn set_all_uniqueness_follows_only_the_compared_output_slots() -> DFResult<()> {
    for enabled in [false, true] {
        let mut config = SessionConfig::new();
        config.options_mut().optimizer.enable_top_down_decorrelation = enabled;
        let ctx = SessionContext::new_with_config(config);
        for (keys, exclude) in [("i.k", "1"), ("i.p, i.k", "10, 1")] {
            let batches = ctx
                .sql(&format!(
                    "SELECT o.k FROM (VALUES (1), (2)) o(k) WHERE EXISTS (
                    SELECT {keys} FROM (VALUES (1, 10), (2, 20)) i(k, p) WHERE i.k = o.k
                    EXCEPT ALL SELECT {exclude}
                )"
                ))
                .await?
                .collect()
                .await?;
            datafusion::assert_batches_eq!(
                &["+---+", "| k |", "+---+", "| 2 |", "+---+"],
                &batches
            );
        }
        let result = ctx
            .sql(
                "SELECT o.k FROM (VALUES (1), (2)) o(k) WHERE EXISTS (
                SELECT i.k FROM (VALUES (1, 10), (1, 20), (2, 30)) i(k, p) WHERE i.k = o.k
                EXCEPT ALL SELECT 1
            ) ORDER BY o.k",
            )
            .await?
            .collect()
            .await;
        if enabled {
            datafusion::assert_batches_eq!(
                &["+---+", "| k |", "+---+", "| 1 |", "| 2 |", "+---+"],
                &result?
            );
        } else {
            let error = result.unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("requires per-binding set planning"),
                "{error}"
            );
        }
    }
    Ok(())
}
